import asyncio
import base64
import hashlib
import hmac
import json
import logging
import math
import os
import time
from typing import Optional
from urllib.parse import urlencode

import httpx

logger = logging.getLogger(__name__)

FLW_SECRET_KEY = (os.getenv("FLW_SECRET_KEY") or "").strip()
FLW_ENCRYPTION_KEY = (os.getenv("FLW_ENCRYPTION_KEY") or "").strip()
FLW_SECRET_HASH = os.getenv("FLW_SECRET_HASH")
FLW_BASE_URL = os.getenv("FLW_BASE_URL", "https://api.flutterwave.com/v3")
FRONTEND_URL = os.getenv("FRONTEND_URL", "https://qreekfinance.org")


class FlutterwaveConfigError(Exception):
    pass


class FlutterwaveAPIError(RuntimeError):
    def __init__(self, message: str, *, status_code: int | None = None, response_text: str | None = None, payload: dict | None = None):
        super().__init__(message)
        self.status_code = status_code
        self.response_text = response_text
        self.payload = payload or {}

    def as_payload(self) -> dict:
        return {
            "status_code": self.status_code,
            "response_text": self.response_text,
            "request_payload": self.payload,
        }


# Shown on Flutterwave's checkout pages. A square PNG of the Qreek drop.
CHECKOUT_LOGO_URL = os.getenv("CHECKOUT_LOGO_URL", "https://qreekfinance.org/icons/icon-512.png")


def _headers() -> dict:
    if not FLW_SECRET_KEY:
        raise FlutterwaveConfigError("FLW_SECRET_KEY is not configured")
    return {
        "Authorization": f"Bearer {FLW_SECRET_KEY}",
        "Content-Type": "application/json",
    }


async def _log_request(request: httpx.Request) -> None:
    request.extensions["qreek_started"] = time.perf_counter()


async def _log_response(response: httpx.Response) -> None:
    """One line per Flutterwave call: method, path, status, duration. No bodies or keys."""
    request = response.request
    started = request.extensions.get("qreek_started")
    elapsed_ms = round((time.perf_counter() - started) * 1000) if started else -1
    level = logging.WARNING if response.status_code >= 400 else logging.INFO
    logger.log(level, "flutterwave.http %s %s → %s (%sms)", request.method, request.url.path, response.status_code, elapsed_ms)


# Flutterwave only accepts payout calls (transfers, balances) from whitelisted
# single IPv4 addresses. Render's outbound traffic comes from shared ranges, so
# those calls go through a static-IP proxy (Fixie) when FLW_STATIC_IP_PROXY is set
# to its URL, e.g. http://fixie:password@xxxx.usefixie.com:80
FLW_STATIC_IP_PROXY = os.getenv("FLW_STATIC_IP_PROXY", "").strip() or None


def static_ip_proxy_host() -> str | None:
    """Proxy host for startup logs, without credentials."""
    if not FLW_STATIC_IP_PROXY:
        return None
    return httpx.URL(FLW_STATIC_IP_PROXY).host


def log_proxy_settings() -> None:
    host = static_ip_proxy_host()
    if host:
        logger.info("flutterwave.settings: transfer calls go through static-IP proxy %s", host)
    else:
        logger.warning("flutterwave.settings: FLW_STATIC_IP_PROXY not set; transfers use Render's shared IPs and may be refused by IP whitelisting")


def _client(*, static_ip: bool = False):
    return httpx.AsyncClient(
        timeout=20.0,
        proxy=FLW_STATIC_IP_PROXY if static_ip else None,
        event_hooks={"request": [_log_request], "response": [_log_response]},
    )


async def _post_with_retry(
    client: httpx.AsyncClient,
    url: str,
    *,
    headers: dict,
    json_body: dict,
    retries: int = 3,
    backoff: float = 1.0,
) -> httpx.Response:
    """
    POST with exponential backoff for transient 5xx errors (e.g. Flutterwave
    returning a 502 Cloudflare Bad Gateway during brief upstream outages).
    Only 5xx responses are retried; 4xx errors are returned immediately since
    they represent caller/config problems, not transient infrastructure issues.
    """
    last_response = None
    for attempt in range(retries):
        response = await client.post(url, headers=headers, json=json_body)
        if response.status_code < 500:          # 2xx, 3xx, 4xx — do not retry
            return response
        last_response = response
        if attempt < retries - 1:
            wait = backoff * (2 ** attempt)     # 1s, 2s, ...
            logger.warning(
                "Flutterwave returned %s on attempt %d/%d — retrying in %.1fs",
                response.status_code, attempt + 1, retries, wait,
            )
            await asyncio.sleep(wait)
    return last_response  # all retries exhausted, return last 5xx response


async def initialize_checkout(
    *,
    tx_ref: str,
    amount: float,
    customer_name: str,
    customer_phone: Optional[str],
    redirect_url: Optional[str],
    title: str,
    description: Optional[str] = None,
    metadata: Optional[dict] = None,
    subaccounts: Optional[list[dict]] = None,
) -> dict:
    fallback_redirect = FRONTEND_URL
    if metadata and metadata.get("code"):
        fallback_redirect = f"{FRONTEND_URL}/p/{metadata['code']}"

    payload = {
        "tx_ref": tx_ref,
        "amount": amount,
        "currency": "NGN",
        "redirect_url": redirect_url or fallback_redirect,
        "customer": {
            "email": f"{customer_phone or tx_ref}@qreekfinance.org",
            "phonenumber": customer_phone,
            "name": customer_name,
        },
        "customizations": {
            "title": "Qreek",
            "description": description or title,
            "logo": CHECKOUT_LOGO_URL,
        },
        "meta": metadata or {},
    }
    if subaccounts:
        payload["subaccounts"] = subaccounts

    logger.info(
        "FW checkout init: tx_ref=%s amount=%.2f subaccounts=%s",
        tx_ref, amount, subaccounts,
    )
    async with _client() as client:
        response = await client.post(f"{FLW_BASE_URL}/payments", headers=_headers(), json=payload)
        logger.info(
            "FW checkout response: status=%s body=%s",
            response.status_code, response.text[:500],
        )
        response.raise_for_status()
        data = response.json()

    link = data.get("data", {}).get("link")
    if not link:
        raise RuntimeError(f"Flutterwave checkout link missing: {data}")
    return data


async def query_transaction_fee(amount: float, currency: str = "NGN") -> float:
    """
    Returns the total fee Flutterwave will deduct from settlement for a given checkout amount.
    Logs the full FW response at INFO level to assist with fee-field diagnosis.
    """
    query = urlencode({"amount": round(float(amount or 0), 2), "currency": currency})
    async with _client() as client:
        response = await client.get(f"{FLW_BASE_URL}/transactions/fee?{query}", headers=_headers())
        if response.is_error:
            logger.warning("Flutterwave fee lookup failed: %s %s", response.status_code, response.text[:300])
            return 0.0
        data = response.json().get("data", {})
    logger.info("FW fee API for amount=%.2f: %s", amount, data)
    # Live NGN response fields (confirmed): fee, flutterwave_fee, merchant_fee, stamp_duty_fee.
    # charge_amount equals the queried amount — NOT the total customer pays — so it is unused here.
    # IMPORTANT: the `fee` field is the BASE processing fee only.
    # At settlement FW also deducts 7.5% Nigerian VAT on the base fee, ceiling-rounded.
    # Confirmed from receipt: fee=2.05 → VAT billed as ₦0.16 (ceil(2.05×7.5)/100=0.16, not 0.15).
    # stamp_duty_fee is ₦50 flat for NGN transfers ≥ ₦10,000 (0 for smaller amounts).
    # This function returns base_fee + vat + stamp_duty so callers get the true total FW deduction.
    for key in ("fee", "flutterwave_fee", "app_fee", "merchant_fee"):
        value = data.get(key)
        if value is not None:
            base_fee = round(float(value or 0), 2)
            vat = math.ceil(base_fee * 7.5) / 100
            stamp_duty = round(float(data.get("stamp_duty_fee") or 0), 2)
            total = round(base_fee + vat + stamp_duty, 2)
            logger.info("FW fee breakdown: base=%.2f vat=%.2f stamp_duty=%.2f total=%.2f", base_fee, vat, stamp_duty, total)
            return total
    return 0.0


async def create_collection_subaccount(
    *,
    account_bank: str,
    account_number: str,
    business_name: str,
    business_mobile: Optional[str] = None,
    business_email: Optional[str] = None,
    country: str = "NG",
    split_type: str = "flat",
    split_value: float = 0.0,
) -> dict:
    """
    Creates a Flutterwave collection subaccount for split payments.
    The checkout can then send the recipient's share directly to this account.
    """
    payload = {
        "account_bank": account_bank,
        "account_number": account_number,
        "business_name": business_name[:100],
        "business_mobile": business_mobile or "00000000000",
        "business_email": business_email or "noreply@qreek.app",
        "country": country,
        "split_type": split_type,
        "split_value": split_value,
    }
    async with _client() as client:
        response = await _post_with_retry(
            client,
            f"{FLW_BASE_URL}/subaccounts",
            headers=_headers(),
            json_body=payload,
        )
        if response.is_error:
            existing = await find_collection_subaccount(account_bank, account_number)
            if existing:
                logger.info(
                    "Reusing existing Flutterwave subaccount for bank %s account ****%s",
                    account_bank,
                    account_number[-4:],
                )
                return {
                    "data": existing,
                    "meta": {
                        "reused": True,
                        "reason": "existing_subaccount",
                    },
                }
            safe_payload = {**payload, "account_number": f"******{account_number[-4:]}"}
            # Raise with full context — the caller is responsible for structured
            # logging so we avoid double-logging the same failure event.
            raise FlutterwaveAPIError(
                f"Flutterwave subaccount creation failed ({response.status_code})",
                status_code=response.status_code,
                response_text=response.text[:1000],
                payload=safe_payload,
            )
        response.raise_for_status()
        return response.json()


async def find_collection_subaccount(account_bank: str, account_number: str) -> dict | None:
    """
    Finds an existing collection subaccount for the provided bank account.
    This is used to recover links where Flutterwave already has a subaccount
    for the bank/account pair, so we can reuse it instead of failing on create.
    """
    if not account_bank or not account_number:
        return None

    async with _client() as client:
        response = await client.get(f"{FLW_BASE_URL}/subaccounts", headers=_headers())
        if response.is_error:
            logger.warning("List subaccounts failed while searching for an existing collection subaccount: %s", response.text[:200])
            return None

        for item in (response.json().get("data") or []):
            if str(item.get("account_bank")) == str(account_bank) and str(item.get("account_number")) == str(account_number):
                return item
    return None


async def get_subaccount(subaccount_id: str) -> dict:
    """
    Fetch a subaccount. If given an RS_... subaccount_id (the code used for splits),
    we list all and match by subaccount_id (because single-fetch GET /subaccounts/{id}
    expects the *numeric* data.id per FW docs). Returns the item dict which includes
    both "id" (numeric, for update path) and "subaccount_id".
    This fixes "Merchant not found" on update when we only had the RS_ code stored.
    """
    sid = str(subaccount_id or "")
    async with _client() as client:
        if sid.startswith("RS_"):
            # List and match — single GET /subaccounts/RS_... fails (expects numeric)
            resp = await client.get(f"{FLW_BASE_URL}/subaccounts", headers=_headers())
            if resp.is_error:
                logger.warning("List subaccounts failed for RS lookup: %s", resp.text[:200])
                return None
            for item in (resp.json().get("data") or []):
                if item.get("subaccount_id") == sid:
                    return item
            return None
        # numeric id path
        response = await client.get(f"{FLW_BASE_URL}/subaccounts/{sid}", headers=_headers())
        if response.is_error:
            return None
        return response.json().get("data")


async def update_subaccount(
    subaccount_id: str,
    split_type: Optional[str] = "percentage",
    split_value: Optional[float] = 0.0025,
    business_name: Optional[str] = None,
) -> dict:
    """
    General updater for a collection subaccount (split config + business_name etc).
    - Resolves RS_ code -> numeric id via list (prevents "Merchant not found" on PUT path).
    - Carries over core fields from the fetched sub record (required by some FW update validations).
    - Used both for split correction (0.0025) and for propagating link.title -> sub business_name
      so that "edit name" on link actually updates what shows in the Flutterwave dashboard.
    The per-tx subaccounts[] override in checkout still wins for the actual payment split.
    """
    update_id = subaccount_id
    sub = None
    sid = str(subaccount_id or "")
    if sid.startswith("RS_"):
        sub = await get_subaccount(subaccount_id)
        if sub and sub.get("id"):
            update_id = sub["id"]
    payload: dict = {}
    if split_type is not None:
        payload["split_type"] = split_type
    if split_value is not None:
        payload["split_value"] = split_value
    if business_name:
        payload["business_name"] = business_name[:100]
    if sub:
        # carry over fields that update may require/validate to avoid merchant/validation errors
        for k in ("business_name", "business_email", "business_mobile", "account_bank", "account_number", "country"):
            if k in sub and k not in payload:
                payload[k] = sub[k]
    # If we are only updating name, still make sure we send a split (FW may expect it on some accounts)
    if "split_type" not in payload and sub:
        payload["split_type"] = sub.get("split_type", "percentage")
        payload["split_value"] = sub.get("split_value", 0.0025)
    async with _client() as client:
        response = await client.put(
            f"{FLW_BASE_URL}/subaccounts/{update_id}",
            headers=_headers(),
            json=payload,
        )
        if response.is_error:
            # Don't fail the payment if update fails; override at tx time is what matters.
            # (See pay_link subaccounts override + finalize always-split path.)
            logger.warning("Failed to update subaccount %s: %s", subaccount_id, response.text[:300])
            return {"status": "error", "message": response.text[:500]}
        response.raise_for_status()
        return response.json()


async def resolve_account(account_number: str, bank_code: str) -> dict:
    """
    Uses Flutterwave's accounts/resolve to verify bank account number + code before
    saving for a pool payment link. Returns the resolved account details (incl. account_name)
    or raises FlutterwaveAPIError on failure. This ensures the bank details for pool
    collection links are verified before being saved into our system (per user request).
    
    Flutterwave v3 expects a POST request with account_bank (not bank_code) in the body.
    """
    if not account_number or not bank_code:
        raise ValueError("account_number and bank_code required")
    body = {"account_number": account_number, "account_bank": bank_code}
    async with _client() as client:
        response = await client.post(
            f"{FLW_BASE_URL}/accounts/resolve",
            headers=_headers(),
            json=body,
        )
        if response.is_error:
            raise FlutterwaveAPIError(
                f"Account verification failed ({response.status_code})",
                status_code=response.status_code,
                response_text=response.text[:1000],
                payload={"account_number": account_number[-4:], "bank_code": bank_code},
            )
        return response.json()


async def update_subaccount_split(
    subaccount_id: str,
    split_type: str = "percentage",
    split_value: float = 0.0025,
) -> dict:
    """Backward-compat wrapper (used by existing call sites in web_payment_links)."""
    return await update_subaccount(subaccount_id, split_type=split_type, split_value=split_value)


async def verify_transaction(transaction_id: str | int) -> dict:
    async with _client() as client:
        response = await client.get(f"{FLW_BASE_URL}/transactions/{transaction_id}/verify", headers=_headers())
        response.raise_for_status()
        return response.json()


async def verify_transaction_by_reference(tx_ref: str) -> dict:
    """
    Looks up a transaction by tx_ref instead of Flutterwave's numeric id.
    Used to self-heal transactions that never received a webhook or a
    frontend redirect confirmation (e.g. the payer's browser lost the hosted
    checkout page while backgrounded) — we only ever hold the tx_ref we
    generated ourselves in that case, not Flutterwave's transaction id.
    """
    async with _client() as client:
        response = await client.get(
            f"{FLW_BASE_URL}/transactions/verify_by_reference",
            headers=_headers(),
            params={"tx_ref": tx_ref},
        )
        response.raise_for_status()
        return response.json()


async def create_transfer(
    *,
    amount: float,
    bank_code: str,
    account_number: str,
    reference: str,
    narration: str = "Qreek Finance Payout",
    beneficiary_name: Optional[str] = None,
) -> dict:
    payload = {
        "account_bank": bank_code,
        "account_number": account_number,
        "amount": amount,
        "currency": "NGN",
        "reference": reference,
        "narration": narration,
    }
    if beneficiary_name:
        payload["beneficiary_name"] = beneficiary_name

    async with _client(static_ip=True) as client:
        response = await client.post(f"{FLW_BASE_URL}/transfers", headers=_headers(), json=payload)
        if response.is_error:
            raise RuntimeError(f"Flutterwave transfer failed ({response.status_code}): {response.text[:500]}")
        response.raise_for_status()
        data = response.json()
    return {"provider": "flutterwave", **data}


async def get_available_balance(currency: str = "NGN") -> float:
    """
    Returns the merchant's *available* balance for a currency: money that can be
    paid out right now. Collections that have not settled yet sit in the ledger
    balance and are not included.
    """
    async with _client(static_ip=True) as client:
        response = await client.get(f"{FLW_BASE_URL}/balances/{currency}", headers=_headers())
        if response.is_error:
            raise FlutterwaveAPIError(
                f"Balance lookup failed ({response.status_code})",
                status_code=response.status_code,
                response_text=response.text[:500],
            )
        data = response.json().get("data") or {}
    return float(data.get("available_balance") or 0)


async def get_transfer(transfer_id: str | int) -> dict:
    """GET /transfers/{id} — the authoritative status of a payout transfer."""
    async with _client(static_ip=True) as client:
        response = await client.get(f"{FLW_BASE_URL}/transfers/{transfer_id}", headers=_headers())
        response.raise_for_status()
        return response.json()


async def charge_with_token(
    *,
    token: str,
    tx_ref: str,
    amount: float,
    email: str,
    currency: str = "NGN",
    subaccounts: Optional[list[dict]] = None,
) -> dict:
    """
    Charges a previously tokenized card via Flutterwave's tokenized-charges
    endpoint — no hosted checkout redirect. Nigerian cards typically still
    require an OTP step-up even on a saved card (a CBN/card-network rule, not
    a Flutterwave quirk), so the caller must handle a "pending" response by
    routing the customer through validate_charge with the OTP they receive.
    """
    payload = {"token": token, "currency": currency, "amount": amount, "email": email, "tx_ref": tx_ref}
    if subaccounts:
        payload["subaccounts"] = subaccounts
    async with _client() as client:
        response = await client.post(f"{FLW_BASE_URL}/tokenized-charges", headers=_headers(), json=payload)
        logger.info("FW tokenized charge: tx_ref=%s status=%s body=%s", tx_ref, response.status_code, response.text[:500])
        if response.is_error:
            raise FlutterwaveAPIError(
                f"Tokenized charge failed ({response.status_code})",
                status_code=response.status_code,
                response_text=response.text[:1000],
            )
        return response.json()


async def validate_charge(*, otp: str, flw_ref: str) -> dict:
    """Completes a tokenized charge that came back pending an OTP step-up."""
    async with _client() as client:
        response = await client.post(
            f"{FLW_BASE_URL}/validate-charge",
            headers=_headers(),
            json={"otp": otp, "flw_ref": flw_ref},
        )
        logger.info("FW validate charge: flw_ref=%s status=%s body=%s", flw_ref, response.status_code, response.text[:500])
        if response.is_error:
            raise FlutterwaveAPIError(
                f"OTP validation failed ({response.status_code})",
                status_code=response.status_code,
                response_text=response.text[:1000],
            )
        return response.json()


def encrypt_flutterwave_payload(data: str) -> str:
    """
    Encrypts a JSON string with 3DES ECB for Flutterwave's Direct Charge API.
    Uses FLW_ENCRYPTION_KEY from the Flutterwave dashboard (Settings → API) if set;
    falls back to deriving the key: MD5(secret)[:12] + secret[-12:].
    """
    from cryptography.hazmat.primitives.ciphers import Cipher, modes
    from cryptography.hazmat.primitives import padding as sym_padding
    from cryptography.hazmat.backends import default_backend
    try:
        from cryptography.hazmat.decrepit.ciphers.algorithms import TripleDES
    except ImportError:
        from cryptography.hazmat.primitives.ciphers.algorithms import TripleDES

    if FLW_ENCRYPTION_KEY:
        key = FLW_ENCRYPTION_KEY.encode()
    elif FLW_SECRET_KEY:
        key = (hashlib.md5(FLW_SECRET_KEY.encode()).hexdigest()[:12] + FLW_SECRET_KEY[-12:]).encode()
    else:
        raise FlutterwaveConfigError("Neither FLW_ENCRYPTION_KEY nor FLW_SECRET_KEY is configured.")

    padder = sym_padding.PKCS7(64).padder()
    padded = padder.update(data.encode()) + padder.finalize()
    cipher = Cipher(TripleDES(key), modes.ECB(), backend=default_backend())
    enc = cipher.encryptor()
    encrypted = enc.update(padded) + enc.finalize()
    return base64.b64encode(encrypted).decode()


async def direct_card_charge(*, encrypted_payload: str) -> dict:
    """POST /charges?type=card with a pre-encrypted client payload."""
    async with _client() as client:
        response = await client.post(
            f"{FLW_BASE_URL}/charges?type=card",
            headers=_headers(),
            json={"client": encrypted_payload},
        )
        logger.info("FW direct card charge: status=%s body=%s", response.status_code, response.text[:600])
        if response.is_error:
            raise FlutterwaveAPIError(
                f"Card charge failed ({response.status_code})",
                status_code=response.status_code,
                response_text=response.text[:1000],
            )
        return response.json()


async def bank_transfer_charge(*, payload: dict) -> dict:
    """POST /charges?type=bank_transfer — returns a virtual account the payer transfers to."""
    async with _client() as client:
        response = await client.post(
            f"{FLW_BASE_URL}/charges?type=bank_transfer",
            headers=_headers(),
            json=payload,
        )
        if response.is_error:
            logger.warning("FW bank transfer charge failed: status=%s", response.status_code)
            raise FlutterwaveAPIError(
                f"Bank transfer charge failed ({response.status_code})",
                status_code=response.status_code,
                response_text="Flutterwave rejected the bank transfer charge request.",
            )
        result = response.json()
        authorization = (result.get("meta") or {}).get("authorization") or {}
        account_number = authorization.get("transfer_account") or ""
        logger.info(
            "FW bank transfer charge created: status=%s ref=%s bank=%s account_last4=%s",
            response.status_code,
            payload.get("tx_ref"),
            authorization.get("transfer_bank"),
            account_number[-4:],
        )
        return result


async def ussd_charge(*, payload: dict) -> dict:
    """POST /charges?type=ussd — returns a USSD code the payer dials."""
    async with _client() as client:
        response = await client.post(
            f"{FLW_BASE_URL}/charges?type=ussd",
            headers=_headers(),
            json=payload,
        )
        logger.info("FW ussd charge: status=%s body=%s", response.status_code, response.text[:600])
        if response.is_error:
            raise FlutterwaveAPIError(
                f"USSD charge failed ({response.status_code})",
                status_code=response.status_code,
                response_text=response.text[:1000],
            )
        return response.json()


async def ng_account_charge(*, payload: dict) -> dict:
    """POST /charges?type=debit_ng_account — directly debits a Nigerian bank account.
    Payer provides their account number; Flutterwave sends them an OTP (or redirects
    to internet banking for some banks). Finalize with validate_ng_account_charge.
    """
    async with _client() as client:
        response = await client.post(
            f"{FLW_BASE_URL}/charges?type=debit_ng_account",
            headers=_headers(),
            json=payload,
        )
        logger.info("FW ng_account charge: status=%s body=%s", response.status_code, response.text[:800])
        if response.is_error:
            raise FlutterwaveAPIError(
                f"Account charge failed ({response.status_code})",
                status_code=response.status_code,
                response_text=response.text[:1000],
            )
        return response.json()


async def validate_ng_account_charge(*, otp: str, flw_ref: str) -> dict:
    """POST /validate-charge with type=account — completes the OTP step-up for a Nigerian account debit."""
    async with _client() as client:
        response = await client.post(
            f"{FLW_BASE_URL}/validate-charge",
            headers=_headers(),
            json={"otp": otp, "flw_ref": flw_ref, "type": "account"},
        )
        logger.info("FW validate ng_account: flw_ref=%s status=%s body=%s", flw_ref, response.status_code, response.text[:500])
        if response.is_error:
            raise FlutterwaveAPIError(
                f"Account OTP validation failed ({response.status_code})",
                status_code=response.status_code,
                response_text=response.text[:1000],
            )
        return response.json()


def verify_webhook_hash(verif_hash: Optional[str]) -> bool:
    if not FLW_SECRET_HASH:
        logger.error("FLW_SECRET_HASH missing, cannot verify Flutterwave webhook.")
        return False
    if not verif_hash:
        return False
    return hmac.compare_digest(verif_hash, FLW_SECRET_HASH)


def verify_webhook_signature(raw_body: bytes, signature: Optional[str], legacy_hash: Optional[str] = None) -> bool:
    """
    Verifies Flutterwave webhooks.

    Current Flutterwave webhooks sign the raw request body with HMAC-SHA256
    and send it in the flutterwave-signature header. Older integrations send
    the dashboard secret directly as verif-hash, so we accept both during the
    migration window.
    """
    if not FLW_SECRET_HASH:
        logger.error("FLW_SECRET_HASH missing, cannot verify Flutterwave webhook.")
        return False

    if signature:
        digest = hmac.new(FLW_SECRET_HASH.encode(), raw_body, hashlib.sha256).digest()
        expected = base64.b64encode(digest).decode()
        if hmac.compare_digest(signature, expected):
            return True

    return verify_webhook_hash(legacy_hash)
