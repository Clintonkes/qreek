"""
@file logging_setup.py
@description Application-wide logging. Every log line carries the request id
and the (masked) user it belongs to, so one request can be followed across the
API log, payment events and outbound Flutterwave calls in Render's log search.

Line format:
  2026-12-07 10:31:11 INFO [req=3f9a1c2b7d10 user=+234****537] qreek.api POST /api/v1/... → 200 (41ms)

Search tips (Render → Logs):
  req=3f9a1c2b7d10      everything that happened during one request
  user=+234****537      everything one user did
  flutterwave.http      every call Qreek made to Flutterwave
  payment_event         every durable payment event (also stored in payment_events)
  instant_payout        the instant settlement flow end to end
"""
import contextvars
import logging
import os

# One mutable dict per request. FastAPI runs the endpoint in a child task that gets
# a *copy* of the context, so plain values set there would not reach the request
# logger; mutating this shared dict does.
_request_ctx: contextvars.ContextVar[dict | None] = contextvars.ContextVar("request_ctx", default=None)


def mask_phone(phone: str | None) -> str:
    if not phone:
        return "-"
    phone = str(phone)
    return phone[:4] + "****" + phone[-3:] if len(phone) > 7 else "****"


def start_request(request_id: str) -> contextvars.Token:
    return _request_ctx.set({"req": request_id, "user": "-"})


def end_request(token: contextvars.Token) -> None:
    _request_ctx.reset(token)


def set_user(phone: str | None) -> None:
    ctx = _request_ctx.get()
    if ctx is not None:
        ctx["user"] = mask_phone(phone)


def current_user() -> str:
    ctx = _request_ctx.get()
    return ctx["user"] if ctx else "-"


class _ContextFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        ctx = _request_ctx.get() or {}
        record.request_id = ctx.get("req", "-")
        record.user = ctx.get("user", "-")
        return True


def configure_logging() -> None:
    handler = logging.StreamHandler()
    handler.addFilter(_ContextFilter())
    handler.setFormatter(logging.Formatter(
        "%(asctime)s %(levelname)s [req=%(request_id)s user=%(user)s] %(name)s %(message)s"
    ))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(os.getenv("LOG_LEVEL", "INFO").upper())
    # httpx logs every request at INFO with full URLs; our own hook logs Flutterwave calls instead.
    logging.getLogger("httpx").setLevel(logging.WARNING)
