"""Local transactional outbox helpers.

All functions are inert in the cloud deployment.  In ``EDGE_MODE`` they make
an operational write and its cloud command one local Postgres transaction.
"""

import uuid
from contextvars import ContextVar
from typing import Any

from app.core.config import settings
from app.models.edge import LocalReplicationOutbox, LocalReplicationState

local_branch_scope: ContextVar[set[str] | None] = ContextVar("local_branch_scope", default=None)


def edge_mode_enabled() -> bool:
    return settings.edge_mode


def allowed_local_branches() -> set[str]:
    configured = {value.strip() for value in settings.edge_branch_ids.split(",") if value.strip()}
    scoped = local_branch_scope.get()
    return configured if scoped is None else scoped


def assert_local_branch_scope(branch_ids: list[str]) -> None:
    if not edge_mode_enabled():
        return
    allowed = allowed_local_branches()
    if not allowed:
        raise ValueError("EDGE_BRANCH_IDS must be configured for a store-local node")
    if not set(branch_ids).issubset(allowed):
        raise ValueError("operation is outside this store node's assigned branches")


async def enqueue_local_command(db: Any, tenant_id: uuid.UUID, command_type: str,
                                actor_user_id: uuid.UUID, branch_ids: list[str],
                                payload: dict[str, Any]) -> LocalReplicationOutbox | None:
    if not edge_mode_enabled():
        return None
    if db.info.get("edge_request") and not db.info.get("edge_recording"):
        # The session journals the original API operation at commit. Do not
        # also replay a legacy semantic command for the same local write.
        return None
    state = await db.get(LocalReplicationState, "default", with_for_update=True, populate_existing=True)
    if state is None:
        from app.models.organization import Tenant
        from sqlalchemy import select
        await db.scalar(select(Tenant.id).where(Tenant.id == tenant_id).with_for_update())
        state = await db.get(LocalReplicationState, "default", with_for_update=True, populate_existing=True)
    allowed = set(state.assigned_branch_ids) if state and state.assigned_branch_ids else allowed_local_branches()
    if not allowed or not set(branch_ids).issubset(allowed):
        raise ValueError("operation is outside this store node's assigned branches")
    if not state:
        state = LocalReplicationState(key="default", next_origin_sequence=0, last_remote_sequence=0)
        db.add(state)
        await db.flush()
    state.next_origin_sequence += 1
    record = LocalReplicationOutbox(
        tenant_id=tenant_id, origin_sequence=state.next_origin_sequence,
        message_id=str(uuid.uuid4()), command_type=command_type, actor_user_id=actor_user_id,
        branch_ids=branch_ids, payload=payload,
    )
    db.add(record)
    await db.flush()
    return record
