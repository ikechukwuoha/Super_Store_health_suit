from collections.abc import AsyncGenerator

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import settings
from app.db.edge_session import StoreSession
from fastapi import Request

engine = create_async_engine(
    settings.database_url,
    future=True,
    pool_pre_ping=True,
    pool_recycle=1800,
)
SessionLocal = async_sessionmaker(engine, expire_on_commit=False, class_=StoreSession)


async def get_db(request: Request) -> AsyncGenerator[AsyncSession, None]:
    async with SessionLocal() as session:
        from app.services.edge_operations import configure_capture
        try:
            await configure_capture(session, request)
            yield session
        finally:
            token = session.info.pop("edge_scope_token", None)
            if token is not None:
                from app.services.local_replication import local_branch_scope
                local_branch_scope.reset(token)
