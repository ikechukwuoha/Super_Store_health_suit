from contextlib import asynccontextmanager
import logging
import time

from fastapi import Depends, FastAPI, HTTPException
from sqlalchemy import select, text
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.middleware.trustedhost import TrustedHostMiddleware
from fastapi.middleware.cors import CORSMiddleware

from app.api.sync import router as sync_router
from app.api.catalog import router as catalog_router
from app.api.auth import router as auth_router
from app.api.inventory import router as inventory_router
from app.api.purchasing import router as purchasing_router
from app.api.pos import router as pos_router
from app.api.promotions import router as promotions_router
from app.api.quotes import router as quotes_router
from app.api.gift_cards import router as gift_cards_router
from app.api.tills import router as tills_router
from app.api.employees import router as employees_router
from app.api.accounting import router as accounting_router
from app.api.store import router as store_router
from app.api.reports import router as reports_router
from app.api.platform import router as platform_router
from app.api.billing import router as billing_router
from app.api.payroll import router as payroll_router
from app.api.edge import router as edge_router
from app.core.config import settings
from app.db.session import engine, get_db
from app.models.base import Base
from app import models as _models  # noqa: F401 - imports all model modules and registers tables
from app.core.authorization import create_default_roles, seed_global_roles
from app.core.errors import register_exception_handlers
from app.core.request_context import clear_audit_context, new_request_id
from app.core.rate_limit import RateLimitMiddleware
from app.core.metrics import MetricsMiddleware, metrics_response
from app.models.organization import Tenant

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger("superstore.api")


@asynccontextmanager
async def lifespan(_: FastAPI):
    if settings.auto_create_schema:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
    # Permissions and built-in role policies are safe to seed idempotently at startup.
    from app.db.session import SessionLocal
    async with SessionLocal() as session:
        if not settings.edge_mode:
            await seed_global_roles(session)
        tenant_ids = (await session.scalars(select(Tenant.id))).all()
        for tenant_id in tenant_ids:
            await create_default_roles(session, tenant_id)
    yield
    await engine.dispose()


app = FastAPI(title=settings.app_name, version="0.1.0", lifespan=lifespan)


class RequestContextMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        clear_audit_context()
        request_id = new_request_id(request.headers.get("X-Request-ID"))
        started = time.perf_counter()
        response = await call_next(request)
        response.headers["X-Request-ID"] = request_id
        logger.info("%s %s %s %.3fms request_id=%s", request.method, request.url.path,
                    response.status_code, (time.perf_counter() - started) * 1000, request_id)
        return response


class SecurityHeadersMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        response = await call_next(request)
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        response.headers.setdefault("Permissions-Policy", "camera=(), microphone=(), geolocation=()")
        if settings.environment == "production":
            response.headers.setdefault("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
        return response


class StoreNodeBoundaryMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        path = request.url.path.rstrip("/")
        if settings.edge_mode and request.method in {"POST", "PUT", "PATCH", "DELETE"} and (
            path in {"/api/v1/auth/signup", "/api/v1/auth/companies", "/api/v1/catalog/tenants"}
            or path.startswith(("/api/v1/platform/", "/api/v1/billing/"))
        ):
            from fastapi.responses import JSONResponse
            return JSONResponse(status_code=409, content={"detail": "Company provisioning and subscription payments are managed on the server. Store work remains available on this Hub."})
        return await call_next(request)


app.add_middleware(RequestContextMiddleware)
app.add_middleware(SecurityHeadersMiddleware)
app.add_middleware(StoreNodeBoundaryMiddleware)
app.add_middleware(MetricsMiddleware)
app.add_middleware(RateLimitMiddleware)
cors_origins = [item.strip() for item in settings.cors_origins.split(",") if item.strip()]
if not cors_origins and settings.environment != "production":
    cors_origins = ["http://localhost:3000", "http://127.0.0.1:3000"]
if cors_origins:
    app.add_middleware(CORSMiddleware, allow_origins=cors_origins, allow_credentials=True,
                       allow_methods=["*"], allow_headers=["*"])
if settings.allowed_hosts != "*":
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=[item.strip() for item in settings.allowed_hosts.split(",")])
register_exception_handlers(app)
app.include_router(sync_router, prefix="/api/v1")
app.include_router(catalog_router, prefix="/api/v1")
app.include_router(auth_router, prefix="/api/v1")
app.include_router(inventory_router, prefix="/api/v1")
app.include_router(purchasing_router, prefix="/api/v1")
app.include_router(pos_router, prefix="/api/v1")
app.include_router(promotions_router, prefix="/api/v1")
app.include_router(quotes_router, prefix="/api/v1")
app.include_router(gift_cards_router, prefix="/api/v1")
app.include_router(tills_router, prefix="/api/v1")
app.include_router(employees_router, prefix="/api/v1")
app.include_router(accounting_router, prefix="/api/v1")
app.include_router(payroll_router, prefix="/api/v1")
app.include_router(edge_router, prefix="/api/v1")
app.include_router(store_router, prefix="/api/v1")
app.include_router(reports_router, prefix="/api/v1")
app.include_router(platform_router, prefix="/api/v1")
app.include_router(billing_router, prefix="/api/v1")


@app.get("/health")
async def health():
    return {"status": "ok", "service": "superstore-health-suite"}


@app.get("/health/live")
async def liveness():
    return {"status": "ok", "service": "superstore-health-suite"}


@app.get("/health/ready")
async def readiness(db=Depends(get_db)):
    try:
        await db.execute(text("SELECT 1"))
    except Exception as error:
        raise HTTPException(status_code=503, detail="database unavailable") from error
    # Redis backs the shared rate limiter in a multi-instance cloud deployment.
    # A process-local fallback is useful for development, but it must not make
    # a production readiness probe look healthy when the shared dependency is
    # unreachable.
    if settings.environment.lower() == "production" and settings.redis_url and not settings.edge_mode:
        try:
            from redis.asyncio import Redis
            redis = Redis.from_url(settings.redis_url, decode_responses=True)
            try:
                await redis.ping()
            finally:
                await redis.aclose()
        except Exception as error:
            raise HTTPException(status_code=503, detail="redis unavailable") from error
    return {"status": "ready", "database": "ok", "redis": "ok" if settings.redis_url else "not_configured"}


@app.get("/metrics", include_in_schema=False)
async def metrics(request: Request):
    return metrics_response(request.headers.get("X-Metrics-Token"))
