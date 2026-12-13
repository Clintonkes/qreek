"""
@file main.py
@description Entry point for the Qreek Web API.
This file initializes the FastAPI application, configures CORS for secure frontend communication, 
mounts all functional API routers, and manages the application lifespan.

Flow:
1. Startup: Triggers the `lifespan` event to initialize the database connection (via init_db).
2. Middleware: Injects CORSMiddleware to allow requests from authorized frontend origins.
3. Routing: Mounts specialized routers for auth, payments, pools, payroll, and more.
4. Health: Provides monitoring endpoints (root and /health) for deployment status.
"""

from contextlib import asynccontextmanager
import asyncio
import json
import logging
import time
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from starlette.requests import Request
from database.session import init_db
from core.instant_payout import log_settings as log_instant_payout_settings, run_retry_loop as run_instant_payout_retry_loop
from core.logging_setup import configure_logging, end_request, start_request
import uuid
from routers import web_auth, web_rates, web_wallet, web_pools, web_family, web_alerts, web_ws, web_payroll, web_payment_links, web_flutterwave, web_admin, web_saved_cards, web_push
from services.push_service import log_settings as log_push_settings
from services.flutterwave_service import log_proxy_settings
import os

configure_logging()
logger = logging.getLogger("qreek.api")

_EXTRA_ORIGINS = [o.strip() for o in os.getenv("FRONTEND_URL", "").split(",") if o.strip()]
ALLOWED_ORIGINS = [
    "https://qreekfinance.org",
    "https://www.qreekfinance.org",
    "http://localhost:5173",
    "http://localhost:5174",
    "http://localhost:3000",
] + _EXTRA_ORIGINS


def _cors_headers(origin: str | None) -> dict[str, str]:
    if not origin or origin not in ALLOWED_ORIGINS:
        return {}
    return {
        "Access-Control-Allow-Origin": origin,
        "Access-Control-Allow-Credentials": "true",
        "Vary": "Origin",
    }


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Asynchronous context manager for the FastAPI application lifespan.
    Handles the initialization of the database on startup.
    """
    await init_db()
    logger.info("startup: database ready")
    log_instant_payout_settings()
    log_push_settings()
    log_proxy_settings()
    # Resends queued instant link payouts and reconciles ones whose webhook never came.
    retry_task = asyncio.create_task(run_instant_payout_retry_loop())
    yield
    logger.info("shutdown: stopping background tasks")
    retry_task.cancel()


app = FastAPI(title="Qreek Web API", version="1.0.0", lifespan=lifespan)


_SECURITY_HEADERS = {
    "X-Frame-Options": "DENY",
    "X-Content-Type-Options": "nosniff",
    "X-XSS-Protection": "1; mode=block",
    "Referrer-Policy": "strict-origin-when-cross-origin",
    "Permissions-Policy": "camera=(), microphone=(), geolocation=(), payment=()",
    "Strict-Transport-Security": "max-age=63072000; includeSubDomains; preload",
}


@app.middleware("http")
async def request_logger(request: Request, call_next):
    started = time.perf_counter()
    method = request.method
    path = request.url.path
    query = str(request.url.query)
    target = f"{path}?{query}" if query else path
    ip_header = request.headers.get("x-forwarded-for", "")
    client_ip = ip_header.split(",")[0].strip() if ip_header else (request.client.host if request.client else "-")
    # Reuse an incoming id (e.g. from a proxy) so logs can be matched end to end.
    incoming_id = (request.headers.get("x-request-id") or "").strip()[:64]
    request_id = incoming_id or uuid.uuid4().hex[:12]
    ctx_token = start_request(request_id)

    try:
        try:
            response = await call_next(request)
        except Exception:
            elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
            logger.exception("%s %s → 500 (%sms) ip=%s", method, target, elapsed_ms, client_ip)
            return JSONResponse(
                status_code=500,
                content={"detail": "Internal server error. Please try again or contact support."},
                headers={**_cors_headers(request.headers.get("origin")), "X-Request-ID": request_id},
            )

        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        status = response.status_code
        log_line = "%s %s → %s (%sms) ip=%s"
        args = (method, target, status, elapsed_ms, client_ip)
        if status >= 500:
            logger.error(log_line, *args)
        elif status >= 400:
            logger.warning(log_line, *args)
        else:
            logger.info(log_line, *args)

        for header, value in _SECURITY_HEADERS.items():
            response.headers[header] = value
        # Lets support ask a user for the id shown in their browser's network tab.
        response.headers["X-Request-ID"] = request_id
        return response
    finally:
        end_request(ctx_token)

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Ensure CORS headers are present even on error responses (e.g. 500s from unhandled
# exceptions like DB errors). The CORSMiddleware should handle most cases, but an
# explicit handler guarantees the ACAO header for origins like https://qreekfinance.org
# so the browser doesn't block the response with "No 'Access-Control-Allow-Origin'".
@app.exception_handler(Exception)
async def unhandled_exception_handler(request: Request, exc: Exception):
    logger.exception(
        "Unhandled API exception path=%s method=%s",
        request.url.path,
        request.method,
        exc_info=exc,
    )
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error. Please try again or contact support."},
        headers=_cors_headers(request.headers.get("origin")),
    )

app.include_router(web_auth.router)
app.include_router(web_rates.router)
app.include_router(web_wallet.router)
app.include_router(web_pools.router)
app.include_router(web_family.router)
app.include_router(web_alerts.router)
app.include_router(web_payroll.router)
app.include_router(web_payment_links.router)
app.include_router(web_saved_cards.router)
app.include_router(web_flutterwave.router)
app.include_router(web_admin.router)
app.include_router(web_ws.router)
app.include_router(web_push.router)


@app.get("/")
async def root():
    """
    Root endpoint for the API.
    Returns a welcome message, version, and link to documentation.
    """
    return {"message": "Qreek Web API", "version": "1.0.0", "docs": "/docs"}


@app.api_route("/health", methods=["GET", "HEAD"])
async def health():
    return {"status": "live", "service": "qreek-web"}
