"""
Web Push subscription endpoints, used by the installed app / browser to sign up
a device for Qreek notifications. See services/push_service.py for the flow.
"""
import logging
from datetime import datetime
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from core.web_jwt import decode_token
from database.models import PushSubscription
from database.session import get_db
from services import push_service

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/push", tags=["push"])


class SubscriptionBody(BaseModel):
    endpoint: str
    keys: dict[str, str] = {}
    userAgent: Optional[str] = None


@router.get("/public-key")
async def public_key():
    """The VAPID public key browsers need to subscribe. 503 when push is not set up."""
    if not push_service.is_configured():
        raise HTTPException(status_code=503, detail="Notifications are not configured yet.")
    return {"publicKey": push_service.VAPID_PUBLIC_KEY}


@router.post("/subscriptions")
async def save_subscription(
    body: SubscriptionBody,
    claims: dict = Depends(decode_token),
    db: AsyncSession = Depends(get_db),
):
    """Saves (or refreshes) this device's subscription for the logged-in user."""
    p256dh = body.keys.get("p256dh")
    auth = body.keys.get("auth")
    if not body.endpoint.startswith("https://") or not p256dh or not auth:
        raise HTTPException(status_code=400, detail="Invalid push subscription.")

    phone = claims["phone"]
    result = await db.execute(select(PushSubscription).where(PushSubscription.endpoint == body.endpoint))
    sub = result.scalar_one_or_none()
    created = sub is None
    if created:
        sub = PushSubscription(endpoint=body.endpoint)
        db.add(sub)
    # A shared device that changes hands follows whoever logged in last.
    sub.user_phone = phone
    sub.p256dh = p256dh
    sub.auth = auth
    sub.user_agent = (body.userAgent or "")[:300] or None
    sub.updated_at = datetime.utcnow()
    await db.commit()
    logger.info("push.subscribed: device=%s new=%s", sub.id, created)
    return {"success": True}


@router.delete("/subscriptions")
async def remove_subscription(
    body: SubscriptionBody,
    claims: dict = Depends(decode_token),
    db: AsyncSession = Depends(get_db),
):
    """Removes this device (used when the user turns notifications off or logs out)."""
    await db.execute(
        delete(PushSubscription).where(
            PushSubscription.endpoint == body.endpoint,
            PushSubscription.user_phone == claims["phone"],
        )
    )
    await db.commit()
    logger.info("push.unsubscribed")
    return {"success": True}


@router.post("/test")
async def send_test(claims: dict = Depends(decode_token)):
    """Sends a test notification to all of the user's devices."""
    if not push_service.is_configured():
        raise HTTPException(status_code=503, detail="Notifications are not configured yet.")
    delivered = await push_service.notify_user(
        claims["phone"],
        title="Notifications are on",
        body="You'll get an alert here whenever money comes in on Qreek.",
        url="/dashboard",
        tag="test",
    )
    if delivered == 0:
        raise HTTPException(status_code=404, detail="No device is set up for notifications yet.")
    return {"delivered": delivered}
