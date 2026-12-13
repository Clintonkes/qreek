"""
@file instant_payout.py
@description Instant recipient payouts for payment links, funded from Qreek's
pre-funded Flutterwave balance ("float").

Why this exists
---------------
The default link flow uses a Flutterwave subaccount split: Flutterwave pays the
recipient's share to their bank on its own settlement cycle (next business day).
To pay recipients within minutes instead, Qreek can collect the whole payment
into its own Flutterwave balance and immediately send the recipient's share as
a transfer. Transfers are paid from the *available* balance, and collected money
only becomes available after settlement, so instant payouts are fronted from a
float that Qreek tops up; the collected funds refill it when they settle.

Rule (decided once, when the payer asks for bank-transfer details):
  - every bank-transfer payment to a personal link (not pool/family) is paid out
    by transfer when the float can cover it on top of everything already
    reserved                                                  -> INSTANT
  - float too low, or instant payouts switched off            -> SPLIT
  - card and USSD payments                                    -> SPLIT always
Bank transfers cannot be charged back like cards, so fronting the money is safe.

Pricing on the instant path (the float always comes back whole):
  payer pays = recipient amount + Qreek fee + transfer fee + Flutterwave collection fee
  Flutterwave keeps its collection fee and settles the rest next business day:
    settled = recipient amount + Qreek fee + transfer fee
  Float before: F.  Instant transfer: F - recipient amount - transfer fee.
  After settlement: F + Qreek fee.

payout_status lifecycle on the instant path
-------------------------------------------
  instant_reserved   float reserved; payer has the account details, not paid yet
  transfer_submitted Flutterwave accepted the transfer; waiting for the bank
  transferred        Flutterwave confirmed the recipient's bank was credited
  transfer_queued    an attempt did not go through; the retry loop will resend
  transfer_failed    gave up after MAX_ATTEMPTS failed transfers; needs a human

Double-payment safety
---------------------
Each attempt uses a fixed reference ({tx_ref}_PO{n}). A resend after an unclear
error (timeout, 5xx) reuses the SAME reference, so if the first attempt actually
went through, Flutterwave rejects the duplicate instead of paying twice. The
attempt number only goes up after Flutterwave confirms the transfer FAILED.
"""
import asyncio
import logging
import os
import re
from datetime import datetime, timedelta

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from database.models import PaymentEvent, Transaction
from services.flutterwave_service import create_transfer, get_available_balance, get_transfer
from services.payment_event_logger import log_payment_event

logger = logging.getLogger(__name__)


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, default))
    except (TypeError, ValueError):
        return default


# Instant payouts: a bank-transfer link payment is paid out by transfer when the float
# covers it. Off by default (split only); set INSTANT_PAYOUTS_ENABLED=true on Render to turn it on.
INSTANT_PAYOUTS_ENABLED = os.getenv("INSTANT_PAYOUTS_ENABLED", "false").strip().lower() in ("1", "true", "yes", "on")
# Balance that must always stay untouched in the Flutterwave account.
MIN_FLOAT = _env_float("INSTANT_PAYOUT_MIN_FLOAT", 0)

# Flutterwave's NGN transfer fee bands, VAT (7.5%) included — flutterwave.com/ng/pricing:
#   ≤ ₦5,000 → ₦10 + VAT;  ₦5,001–₦50,000 → ₦25 + VAT;  > ₦50,000 → ₦50 + VAT.
# Overridable from the environment if Flutterwave changes its pricing.
TRANSFER_FEE_SMALL = _env_float("FLW_TRANSFER_FEE_UPTO_5K", 10.75)
TRANSFER_FEE_MEDIUM = _env_float("FLW_TRANSFER_FEE_UPTO_50K", 26.88)
TRANSFER_FEE_LARGE = _env_float("FLW_TRANSFER_FEE_ABOVE_50K", 53.75)


def transfer_fee(amount: float) -> float:
    """What Flutterwave deducts from Qreek's balance to send `amount` to a Nigerian bank."""
    if amount <= 5000:
        return TRANSFER_FEE_SMALL
    if amount <= 50000:
        return TRANSFER_FEE_MEDIUM
    return TRANSFER_FEE_LARGE
# A reservation whose payer never paid stops holding float after this long.
# Flutterwave's temporary bank-transfer accounts expire well before this.
RESERVATION_TTL = timedelta(hours=2)
MAX_ATTEMPTS = 3
RETRY_INTERVAL_SECONDS = 120
# Ask Flutterwave directly about submitted transfers whose webhook never came.
RECONCILE_AFTER = timedelta(minutes=10)
_FLOAT_LOCK_ID = 774412

INSTANT_STATUSES = ("instant_reserved", "transfer_submitted", "transferred", "transfer_queued", "transfer_failed")
# The payer has paid and Qreek has taken responsibility for the payout.
INSTANT_FINALIZED_STATUSES = ("transfer_submitted", "transferred", "transfer_queued", "transfer_failed")

_ATTEMPT_RE = re.compile(r"_PO(\d+)$")


def log_settings() -> None:
    """Startup line so the log shows which settlement mode the server is running in."""
    logger.info(
        "instant_payout.settings: enabled=%s min_float=%.2f transfer_fees=%.2f/%.2f/%.2f max_attempts=%s retry_every=%ss",
        INSTANT_PAYOUTS_ENABLED, MIN_FLOAT, TRANSFER_FEE_SMALL, TRANSFER_FEE_MEDIUM, TRANSFER_FEE_LARGE,
        MAX_ATTEMPTS, RETRY_INTERVAL_SECONDS,
    )


def is_instant(tx: Transaction) -> bool:
    return (tx.payout_status or "") in INSTANT_STATUSES


def _attempt_number(payout_reference: str | None) -> int:
    match = _ATTEMPT_RE.search(payout_reference or "")
    return int(match.group(1)) if match else 1


async def _reserved_amount(db: AsyncSession) -> float:
    """Float already promised to other payouts that have not left the balance yet."""
    cutoff = datetime.utcnow() - RESERVATION_TTL
    owed = Transaction.net_amount + func.coalesce(Transaction.payout_fee, TRANSFER_FEE_LARGE)
    unpaid_reservations = await db.execute(
        select(func.coalesce(func.sum(owed), 0)).where(
            Transaction.payout_status == "instant_reserved",
            Transaction.created_at >= cutoff,
        )
    )
    queued = await db.execute(
        select(func.coalesce(func.sum(owed), 0)).where(Transaction.payout_status == "transfer_queued")
    )
    return float(unpaid_reservations.scalar_one() or 0) + float(queued.scalar_one() or 0)


async def reserve_instant_payout(db: AsyncSession, tx: Transaction, link) -> bool:
    """
    Decides whether this payment gets an instant payout, and if so reserves float
    for it. Must be called before the payer receives bank-transfer details, because
    the answer decides whether the charge carries a subaccount split. The caller
    commits; the advisory lock is held until then so two payers cannot both claim
    the last of the float.
    """
    if not INSTANT_PAYOUTS_ENABLED or link.pool_id or link.family_id:
        logger.info(
            "instant_payout.decision: ref=%s mode=split reason=%s",
            tx.reference, "instant payouts disabled" if not INSTANT_PAYOUTS_ENABLED else "pool/family link",
        )
        return False
    amount = float(tx.net_amount or tx.ngn_amount or 0)
    if amount <= 0 or not tx.bank_account or not tx.bank_code:
        return False

    await db.execute(text(f"SELECT pg_advisory_xact_lock({_FLOAT_LOCK_ID})"))
    try:
        available = await get_available_balance("NGN")
    except Exception as exc:
        logger.warning("instant_payout.balance_check_failed: ref=%s error=%s", tx.reference, str(exc)[:200])
        await log_payment_event(db, event_type="instant_payout.balance_check_failed", reference=tx.reference, status="split", message=str(exc)[:500])
        return False

    reserved = await _reserved_amount(db)
    spare = available - MIN_FLOAT - reserved
    fee = transfer_fee(amount)
    needed = amount + fee
    chosen = spare >= needed
    await log_payment_event(
        db,
        event_type="instant_payout.decision",
        reference=tx.reference,
        status="instant" if chosen else "split",
        payload={"available": available, "reserved": reserved, "min_float": MIN_FLOAT, "needed": needed},
    )
    logger.info(
        "instant_payout.decision: ref=%s mode=%s available=%.2f reserved=%.2f min_float=%.2f needed=%.2f",
        tx.reference, "instant" if chosen else "split (float too low)", available, reserved, MIN_FLOAT, needed,
    )
    if chosen:
        tx.payout_status = "instant_reserved"
        tx.payout_reference = f"{tx.reference}_PO1"
        # The payer is charged this on top, so it comes back to the float at settlement.
        tx.payout_fee = fee
    return chosen


async def send_payout(db: AsyncSession, tx_reference: str) -> str | None:
    """
    Sends (or resends) the recipient's transfer for a paid instant-payout
    transaction. Safe to call repeatedly and from several workers: the row lock
    and the fixed per-attempt reference stop a second payment. Returns the new
    payout_status, or None if there was nothing to send.
    """
    result = await db.execute(
        select(Transaction).where(Transaction.reference == tx_reference).with_for_update(skip_locked=True)
    )
    tx = result.scalar_one_or_none()
    if not tx or tx.status != "completed" or tx.payout_status not in ("instant_reserved", "transfer_queued"):
        await db.rollback()
        return None

    amount = round(float(tx.net_amount or tx.ngn_amount or 0), 2)
    payout_ref = tx.payout_reference or f"{tx.reference}_PO1"
    narration = f"Qreek: {tx.payment_description or 'payment'}"[:80]
    try:
        response = await create_transfer(
            amount=amount,
            bank_code=tx.bank_code,
            account_number=tx.bank_account,
            reference=payout_ref,
            narration=narration,
        )
        transfer = response.get("data") or {}
        tx.payout_status = "transfer_submitted"
        tx.payout_reference = payout_ref
        tx.payout_error = None
        await log_payment_event(
            db,
            event_type="instant_payout.submitted",
            reference=tx.reference,
            transaction_id=str(transfer.get("id") or ""),
            status="submitted",
            payload={"payout_reference": payout_ref, "transfer_id": transfer.get("id"), "amount": amount, "flutterwave_status": transfer.get("status")},
        )
        logger.info("instant_payout.submitted: ref=%s payout_ref=%s amount=%.2f", tx.reference, payout_ref, amount)
    except Exception as exc:
        message = str(exc)
        if "duplicate" in message.lower() or "already exist" in message.lower():
            # An earlier attempt with this reference did reach Flutterwave.
            # Treat it as in flight and let the webhook / reconcile settle it.
            tx.payout_status = "transfer_submitted"
            tx.payout_error = None
            await log_payment_event(db, event_type="instant_payout.duplicate_reference", reference=tx.reference, status="submitted", payload={"payout_reference": payout_ref})
        else:
            tx.payout_status = "transfer_queued"
            tx.payout_reference = payout_ref
            tx.payout_error = message[:500]
            await log_payment_event(db, event_type="instant_payout.attempt_failed", reference=tx.reference, status="queued", message=message[:1000], payload={"payout_reference": payout_ref})
            logger.warning("instant_payout.attempt_failed: ref=%s payout_ref=%s error=%s", tx.reference, payout_ref, message[:200])
    await db.commit()
    return tx.payout_status


async def apply_transfer_result(db: AsyncSession, payout_reference: str, transfer_id: str | int | None) -> dict:
    """
    Records the final outcome of a payout transfer. Called from the Flutterwave
    transfer webhook and from the reconcile loop. The status is always re-read
    from Flutterwave's API rather than trusted from the webhook body.
    """
    result = await db.execute(
        select(Transaction).where(Transaction.payout_reference == payout_reference).with_for_update()
    )
    tx = result.scalar_one_or_none()
    if not tx or not is_instant(tx):
        return {"status": "ignored"}
    if tx.payout_status in ("transferred", "transfer_failed"):
        return {"status": "already_final"}
    if not transfer_id:
        return {"status": "missing_transfer_id"}

    fetched = (await get_transfer(transfer_id)).get("data") or {}
    if fetched.get("reference") != payout_reference:
        await log_payment_event(db, event_type="instant_payout.reference_mismatch", reference=tx.reference, transaction_id=str(transfer_id), status="failed", payload={"expected": payout_reference, "got": fetched.get("reference")})
        await db.commit()
        return {"status": "reference_mismatch"}

    status = str(fetched.get("status") or "").upper()
    if status == "SUCCESSFUL":
        tx.payout_status = "transferred"
        tx.payout_error = None
        tx.recipient_settled_amount = round(float(fetched.get("amount") or tx.net_amount or 0), 2)
        await log_payment_event(db, event_type="instant_payout.transferred", reference=tx.reference, transaction_id=str(transfer_id), status="transferred", payload={"payout_reference": payout_reference, "amount": fetched.get("amount"), "fee": fetched.get("fee")})
        logger.info("instant_payout.transferred: ref=%s payout_ref=%s", tx.reference, payout_reference)
    elif status == "FAILED":
        reason = str(fetched.get("complete_message") or "Transfer failed")[:500]
        attempt = _attempt_number(payout_reference)
        if attempt >= MAX_ATTEMPTS:
            tx.payout_status = "transfer_failed"
        else:
            tx.payout_status = "transfer_queued"
            tx.payout_reference = f"{tx.reference}_PO{attempt + 1}"
        tx.payout_error = reason
        await log_payment_event(db, event_type="instant_payout.transfer_failed", reference=tx.reference, transaction_id=str(transfer_id), status=tx.payout_status, message=reason, payload={"payout_reference": payout_reference, "attempt": attempt})
        logger.warning("instant_payout.transfer_failed: ref=%s attempt=%s reason=%s", tx.reference, attempt, reason[:200])
    else:
        return {"status": "in_progress"}
    await db.commit()
    return {"status": tx.payout_status}


async def _reconcile_submitted(db: AsyncSession) -> None:
    """Checks submitted transfers whose webhook never arrived."""
    cutoff = datetime.utcnow() - RECONCILE_AFTER
    result = await db.execute(
        select(Transaction.reference, Transaction.payout_reference).where(
            Transaction.payout_status == "transfer_submitted",
            Transaction.created_at <= cutoff,
        ).limit(20)
    )
    for tx_ref, payout_ref in result.all():
        event_result = await db.execute(
            select(PaymentEvent.transaction_id).where(
                PaymentEvent.reference == tx_ref,
                PaymentEvent.event_type == "instant_payout.submitted",
                PaymentEvent.transaction_id.isnot(None),
                PaymentEvent.transaction_id != "",
            ).order_by(PaymentEvent.created_at.desc()).limit(1)
        )
        transfer_id = event_result.scalar_one_or_none()
        if not transfer_id:
            continue
        try:
            await apply_transfer_result(db, payout_ref, transfer_id)
        except Exception as exc:
            await db.rollback()
            logger.warning("instant_payout.reconcile_failed: ref=%s error=%s", tx_ref, str(exc)[:200])


async def run_retry_loop() -> None:
    """Background task: resend queued payouts and reconcile silent ones."""
    from database.session import AsyncSessionLocal

    while True:
        await asyncio.sleep(RETRY_INTERVAL_SECONDS)
        if not INSTANT_PAYOUTS_ENABLED:
            continue
        try:
            async with AsyncSessionLocal() as db:
                queued = await db.execute(
                    select(Transaction.reference).where(
                        Transaction.status == "completed",
                        Transaction.payout_status == "transfer_queued",
                    ).limit(20)
                )
                references = [r for (r,) in queued.all()]
                if references:
                    logger.info("instant_payout.retry_loop: resending %s queued payout(s): %s", len(references), ", ".join(references))
                for reference in references:
                    outcome = await send_payout(db, reference)
                    logger.info("instant_payout.retry_loop: ref=%s → %s", reference, outcome or "skipped")
                await _reconcile_submitted(db)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("instant_payout.retry_loop_error: %s", str(exc)[:300])
