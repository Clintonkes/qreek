"""
Browser / installed-app notifications (Web Push).

How it fits together:
  1. The web app asks the browser for permission and subscribes with our public
     VAPID key (GET /api/v1/push/public-key).
  2. The browser hands back a subscription (endpoint + keys), which the web app
     saves with POST /api/v1/push/subscriptions. One row per device.
  3. When something happens (money received, salary sent), the backend calls
     notify_user_later(phone, ...). Each of the user's devices gets the message
     through its browser's push service, even when Qreek is closed.

Settings (Render environment):
  VAPID_PUBLIC_KEY   - base64url public key, also given to browsers
  VAPID_PRIVATE_KEY  - base64url private key, never leaves the server
  VAPID_SUBJECT      - contact for push services, e.g. mailto:support@qreekfinance.org

Without the keys, everything here is a quiet no-op, so payments never depend on it.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime
from typing import Optional

from sqlalchemy import delete, select

from database.models import PushSubscription

logger = logging.getLogger(__name__)

VAPID_PUBLIC_KEY = os.getenv("VAPID_PUBLIC_KEY", "").strip()
VAPID_PRIVATE_KEY = os.getenv("VAPID_PRIVATE_KEY", "").strip()
VAPID_SUBJECT = os.getenv("VAPID_SUBJECT", "mailto:support@qreekfinance.org").strip()

# Push services drop messages older than this if the device stays offline.
PUSH_TTL_SECONDS = 24 * 60 * 60

# Keeps fire-and-forget tasks alive until they finish (asyncio only holds weak refs).
_background_tasks: set[asyncio.Task] = set()


def is_configured() -> bool:
    return bool(VAPID_PUBLIC_KEY and VAPID_PRIVATE_KEY)


def log_settings() -> None:
    if is_configured():
        logger.info("push.settings: web push enabled subject=%s", VAPID_SUBJECT)
    else:
        logger.warning("push.settings: VAPID keys not set; browser notifications are off")


def normalize_phone(phone: Optional[str]) -> Optional[str]:
    """Same +234 format users are stored with, so employee phones match accounts."""
    if not phone:
        return None
    p = "".join(str(phone).split())
    if p.startswith("0") and len(p) == 11:
        return "+234" + p[1:]
    if p.startswith("234"):
        return "+" + p
    if not p.startswith("+"):
        return "+" + p
    return p


def _send_one(subscription_info: dict, payload: str) -> None:
    # Imported here so the app still boots if the package is missing.
    from pywebpush import webpush

    webpush(
        subscription_info=subscription_info,
        data=payload,
        vapid_private_key=VAPID_PRIVATE_KEY,
        vapid_claims={"sub": VAPID_SUBJECT},
        ttl=PUSH_TTL_SECONDS,
        timeout=10,
    )


async def notify_user(
    phone: Optional[str],
    *,
    title: str,
    body: str,
    url: str = "/dashboard",
    tag: Optional[str] = None,
) -> int:
    """
    Sends a notification to every device the user has subscribed.
    Returns how many devices accepted it. Never raises.
    """
    phone = normalize_phone(phone)
    if not phone or not is_configured():
        return 0

    from database.session import AsyncSessionLocal

    try:
        from pywebpush import WebPushException
    except ImportError:
        logger.error("push.unavailable: pywebpush is not installed")
        return 0

    payload = json.dumps({"title": title, "body": body, "url": url, "tag": tag})
    delivered = 0
    try:
        async with AsyncSessionLocal() as db:
            result = await db.execute(select(PushSubscription).where(PushSubscription.user_phone == phone))
            subscriptions = result.scalars().all()
            if not subscriptions:
                logger.info("push.skipped: user=%s reason=no_devices tag=%s", phone[-4:], tag)
                return 0

            gone: list[str] = []
            for sub in subscriptions:
                info = {"endpoint": sub.endpoint, "keys": {"p256dh": sub.p256dh, "auth": sub.auth}}
                try:
                    await asyncio.to_thread(_send_one, info, payload)
                    sub.last_success_at = datetime.utcnow()
                    delivered += 1
                except WebPushException as exc:
                    status = getattr(getattr(exc, "response", None), "status_code", None)
                    if status in (404, 410):
                        gone.append(sub.id)  # device unsubscribed or app uninstalled
                    else:
                        logger.warning("push.failed: user=%s device=%s status=%s error=%s", phone[-4:], sub.id, status, str(exc)[:200])
                except Exception as exc:
                    logger.warning("push.failed: user=%s device=%s error=%s", phone[-4:], sub.id, str(exc)[:200])

            if gone:
                await db.execute(delete(PushSubscription).where(PushSubscription.id.in_(gone)))
            await db.commit()
            logger.info(
                "push.sent: user=%s tag=%s delivered=%s/%s removed_expired=%s",
                phone[-4:], tag, delivered, len(subscriptions), len(gone),
            )
    except Exception as exc:
        logger.warning("push.error: user=%s error=%s", phone[-4:], str(exc)[:200])
    return delivered


def notify_user_later(phone: Optional[str], *, title: str, body: str, url: str = "/dashboard", tag: Optional[str] = None) -> None:
    """
    Fire-and-forget version for payment and payroll paths: returns immediately so a
    slow push service can never delay a webhook or a checkout response.
    """
    if not phone or not is_configured():
        return
    try:
        task = asyncio.get_running_loop().create_task(notify_user(phone, title=title, body=body, url=url, tag=tag))
    except RuntimeError:
        return
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)
