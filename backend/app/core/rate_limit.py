import time
from collections import defaultdict, deque

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse

from app.core.config import settings
from app.core.request_context import current_request_id

try:
    from redis.asyncio import Redis
except ImportError:  # pragma: no cover - optional local development fallback
    Redis = None


# These endpoints accept unauthenticated, user-supplied credentials or security
# tokens. They need the tighter limit. Session reads such as ``/auth/me`` do
# not: every workspace tab calls them while it mounts, and treating the whole
# auth router as one 10-request bucket logs normal multi-tab users out.
SENSITIVE_AUTH_PATHS = {
    "/api/v1/auth/login",
    "/api/v1/auth/signup",
    "/api/v1/auth/password/forgot",
    "/api/v1/auth/password/reset",
    "/api/v1/auth/email/verification/request",
    "/api/v1/auth/email/verify",
}


def rate_limit_bucket(path: str) -> tuple[str, bool]:
    """Return a stable bucket and whether it needs the strict auth limit."""
    if path in SENSITIVE_AUTH_PATHS:
        return path, True
    # Keep related read routes together without collapsing the complete auth
    # router into a single bucket (the previous four-part prefix did that).
    return "/".join(path.split("/")[:5]), False


class RateLimitMiddleware(BaseHTTPMiddleware):
    """Process-local safety limiter; deploy behind Redis for multi-instance limits."""

    def __init__(self, app):
        super().__init__(app)
        self.hits: dict[tuple[str, str], deque[float]] = defaultdict(deque)
        self.redis = Redis.from_url(settings.redis_url, decode_responses=True) if settings.redis_url and Redis and not settings.edge_mode else None

    async def dispatch(self, request: Request, call_next):
        bucket, strict_auth_limit = rate_limit_bucket(request.url.path)
        if strict_auth_limit:
            limit = settings.auth_rate_limit_per_minute
        else:
            limit = settings.rate_limit_per_minute
        client = request.client.host if request.client else "unknown"
        key = (client, bucket)
        if self.redis:
            try:
                redis_key = f"rate-limit:{client}:{key[1]}"
                count = await self.redis.incr(redis_key)
                if count == 1:
                    await self.redis.expire(redis_key, 60)
                if count > limit:
                    return JSONResponse(status_code=429, content={
                        "error": {"code": "rate_limited", "message": "Too many requests", "details": None},
                        "request_id": current_request_id(),
                    }, headers={"Retry-After": "60"})
                return await call_next(request)
            except Exception:
                # Keep the API available while falling back to the process-local limiter.
                pass
        now = time.monotonic()
        hits = self.hits[key]
        while hits and hits[0] <= now - 60:
            hits.popleft()
        if len(hits) >= limit:
            return JSONResponse(status_code=429, content={
                "error": {"code": "rate_limited", "message": "Too many requests", "details": None},
                "request_id": current_request_id(),
            }, headers={"Retry-After": "60"})
        hits.append(now)
        return await call_next(request)
