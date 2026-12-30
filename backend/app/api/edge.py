"""Authenticated cloud endpoints used by store-local installations.

The exchange endpoint durably accepts ordered local messages.  Applying those
messages to business tables is intentionally introduced per bounded context in
later migrations; accepting an envelope must never be mistaken for a sale
being centrally posted.
"""

import json
import secrets
import subprocess
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request
from sqlalchemy import delete, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.licensing import filter_licensed_modules
from app.core.config import settings
from app.core.authorization import authorize
from app.core.security import CurrentActor, current_actor, require_platform_super_admin
from app.db.session import get_db
from app.models.catalog import Product
from app.models.edge import (
    EdgeReplicationCheckpoint,
    EdgeReplicationInbox,
    EdgeReplicationOutbox,
    LocalReplicationState,
    LocalReplicationOutbox,
    StoreNode,
    StoreNodeBackup,
    StoreNodeRelease,
)
from app.models.inventory import ProductBatch, StockBalance
from app.models.licensing import LicensePlan, TenantModuleLicense
from app.models.organization import Branch, Tenant, TenantSettings
from app.models.purchasing import Supplier
from app.models.sales import CashPoint
from app.models.user import TenantMembership, User
from app.schemas.edge import (
    EdgeBackupManifest,
    EdgeBackupUploadRequest,
    EdgeHealthReport,
    EdgeSyncExchangeRequest,
    StoreNodeCreate,
    StoreNodeReleaseAcknowledge,
    StoreNodeReleaseAssign,
    StoreNodeReleaseCreate,
)
from app.services.audit import audit
from app.services.edge import (
    apply_edge_command,
    current_store_node,
    hash_node_secret,
    new_node_secret,
    payload_hash,
    sign_release_payload,
)
from app.services.store_node_readiness import offline_node_readiness

router = APIRouter(prefix="/edge", tags=["store node synchronization"])


def backup_storage_configured() -> bool:
    return bool(settings.edge_backup_s3_bucket and settings.edge_backup_s3_access_key_id
                and settings.edge_backup_s3_secret_access_key)


def staged_release_status() -> dict | None:
    path = Path(settings.edge_update_directory) / "pending-release.json"
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return value if isinstance(value, dict) else None


def backup_s3_client():
    if not backup_storage_configured():
        raise HTTPException(503, "cloud backup object storage is not configured")
    try:
        import boto3
    except ImportError as error:  # pragma: no cover - deployment dependency
        raise HTTPException(503, "cloud backup object-storage client is unavailable") from error
    return boto3.client(
        "s3", region_name=settings.edge_backup_s3_region or None,
        endpoint_url=settings.edge_backup_s3_endpoint_url or None,
        aws_access_key_id=settings.edge_backup_s3_access_key_id,
        aws_secret_access_key=settings.edge_backup_s3_secret_access_key,
    )


def backup_object_key(node: StoreNode, sha256: str) -> str:
    prefix = settings.edge_backup_s3_prefix.strip("/") or "store-node-backups"
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{prefix}/{node.tenant_id}/{node.id}/{timestamp}-{sha256[:16]}.dump"


@router.get("/status")
async def local_sync_status(db: AsyncSession = Depends(get_db)):
    """Safe browser status: local API is available, and cloud is or is not reachable."""
    if not settings.edge_mode:
        return {"local_api": "online", "cloud": "online", "mode": "cloud", "protocol_version": 2,
                "capabilities": ["store.operation.v1", "local.backup.v1"]}
    state = await db.get(LocalReplicationState, "default")
    last_success = state.last_cloud_success_at if state else None
    if last_success and last_success.tzinfo is None:
        last_success = last_success.replace(tzinfo=timezone.utc)
    stale_after = settings.edge_agent_interval_seconds * 3
    cloud_online = bool(last_success and (datetime.now(timezone.utc) - last_success).total_seconds() <= stale_after)
    return {"local_api": "online", "cloud": "online" if cloud_online else "offline",
            "mode": "store_node", "last_cloud_success_at": last_success.isoformat() if last_success else None,
            "last_error": state.last_cloud_error if state else None,
            "last_backup_at": state.last_backup_at.isoformat() if state and state.last_backup_at else None,
            "last_backup_sequence": state.last_backup_sequence if state else 0,
            "last_backup_error": state.last_backup_error if state else None,
            "staged_release": staged_release_status()}


@router.get("/local-queue")
async def local_queue(actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "sync.commands.read")
    if not settings.edge_mode:
        return {"mode": "cloud", "counts": {}, "items": []}
    rows = (await db.execute(select(LocalReplicationOutbox.status, func.count()).where(
        LocalReplicationOutbox.tenant_id == actor.tenant_id).group_by(LocalReplicationOutbox.status))).all()
    state = await db.get(LocalReplicationState, "default")
    commands = (await db.scalars(select(LocalReplicationOutbox).where(
        LocalReplicationOutbox.tenant_id == actor.tenant_id,
        LocalReplicationOutbox.status != "acknowledged").order_by(
            LocalReplicationOutbox.origin_sequence).limit(100))).all()
    from app.workers.edge_sync_agent import local_backup_metadata
    try:
        local_backup = local_backup_metadata()
    except (OSError, ValueError, subprocess.SubprocessError):
        local_backup = {}
    return {"mode": "store_node", "counts": dict(rows),
            "last_cloud_success_at": state.last_cloud_success_at.isoformat() if state and state.last_cloud_success_at else None,
            "last_error": state.last_cloud_error if state else None,
            "last_backup_at": state.last_backup_at.isoformat() if state and state.last_backup_at else None,
            "last_backup_error": state.last_backup_error if state else None,
            "last_local_backup_at": local_backup.get("completed_at"),
            "last_local_backup_sequence": local_backup.get("sequence"),
            "items": [{"message_id": row.message_id, "sequence": row.origin_sequence,
                       "action": (row.payload or {}).get("action", row.command_type),
                       "status": row.status, "attempts": row.attempts, "error": row.last_error,
                       "created_at": row.created_at.isoformat()} for row in commands]}


@router.post("/local-queue/{message_id}/retry")
async def retry_local_operation(message_id: str, actor: CurrentActor = Depends(current_actor),
                                db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "sync.conflicts.resolve")
    if not settings.edge_mode:
        raise HTTPException(404, "local Hub queue is not available on the cloud API")
    row = await db.scalar(select(LocalReplicationOutbox).where(
        LocalReplicationOutbox.message_id == message_id,
        LocalReplicationOutbox.tenant_id == actor.tenant_id).with_for_update())
    if row is None:
        raise HTTPException(404, "local operation not found")
    if row.status not in {"failed", "conflict", "retrying", "pending"}:
        raise HTTPException(409, "acknowledged operations cannot be retried")
    row.status, row.attempts, row.last_error = "pending", 0, None
    await db.commit()
    return {"message_id": row.message_id, "status": row.status}


@router.post("/local-queue-run")
async def run_local_sync(background_tasks: BackgroundTasks, actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "sync.conflicts.resolve")
    if not settings.edge_mode:
        raise HTTPException(404, "local Hub queue is not available on the cloud API")
    from app.workers import edge_sync_agent
    async def synchronize():
        try:
            await edge_sync_agent.run_once()
        except (OSError, ValueError):
            await edge_sync_agent.record_cloud_status("Cloud synchronization is unavailable; local work remains queued.")
    background_tasks.add_task(synchronize)
    return {"status": "scheduled", "message": "Sync requested. The Hub keeps unsent work until the server accepts it."}


def node_response(node: StoreNode) -> dict:
    return {
        "id": str(node.id), "tenant_id": str(node.tenant_id), "node_key": node.node_key,
        "name": node.name, "branch_ids": node.branch_ids or [], "active": node.active,
        "protocol_version": node.protocol_version, "app_version": node.app_version,
        "last_seen_at": node.last_seen_at.isoformat() if node.last_seen_at else None,
        "last_sync_at": node.last_sync_at.isoformat() if node.last_sync_at else None,
        "last_backup_at": node.last_backup_at.isoformat() if node.last_backup_at else None,
        "bootstrap_completed_at": node.bootstrap_completed_at.isoformat() if node.bootstrap_completed_at else None,
        "backup_restore_verified_at": node.backup_restore_verified_at.isoformat() if node.backup_restore_verified_at else None,
        "offline_approved_at": node.offline_approved_at.isoformat() if node.offline_approved_at else None,
        "target_release_id": str(node.target_release_id) if node.target_release_id else None,
        "update_status": node.update_status,
        "update_status_at": node.update_status_at.isoformat() if node.update_status_at else None,
        "update_error": node.update_error,
        "health": node.health or {},
        "offline_readiness": offline_node_readiness(node),
    }


def release_response(release: StoreNodeRelease) -> dict:
    return {"id": str(release.id), "version": release.version, "image_ref": release.image_ref,
            "release_notes": release.release_notes, "status": release.status,
            "created_at": release.created_at.isoformat(),
            "published_at": release.published_at.isoformat() if release.published_at else None}


async def queue_node_message(db: AsyncSession, node: StoreNode, message_type: str,
                             payload: dict) -> None:
    checkpoint = await db.scalar(select(EdgeReplicationCheckpoint).where(
        EdgeReplicationCheckpoint.node_id == node.id).with_for_update())
    if not checkpoint:
        checkpoint = EdgeReplicationCheckpoint(node_id=node.id)
        db.add(checkpoint)
        await db.flush()
    latest = await db.scalar(select(func.max(EdgeReplicationOutbox.delivery_sequence)).where(
        EdgeReplicationOutbox.node_id == node.id))
    db.add(EdgeReplicationOutbox(
        tenant_id=node.tenant_id, node_id=node.id, delivery_sequence=int(latest or 0) + 1,
        message_type=message_type, payload=payload))


@router.post("/nodes", status_code=201)
async def enroll_store_node(data: StoreNodeCreate,
                            actor: Annotated[CurrentActor, Depends(require_platform_super_admin)],
                            db: Annotated[AsyncSession, Depends(get_db)]):
    tenant = await db.get(Tenant, data.tenant_id)
    if not tenant or not tenant.active:
        raise HTTPException(404, "active tenant not found")
    branch_ids = [str(branch_id) for branch_id in data.branch_ids]
    branches = (await db.scalars(select(Branch).where(
        Branch.tenant_id == tenant.id, Branch.id.in_(data.branch_ids), Branch.active.is_(True)))).all()
    if len(branches) != len(set(branch_ids)):
        raise HTTPException(422, "every assigned branch must belong to the active tenant")
    if await db.scalar(select(StoreNode).where(StoreNode.tenant_id == tenant.id, StoreNode.name == data.name)):
        raise HTTPException(409, "a store node with this name already exists for the tenant")
    active_nodes = (await db.scalars(select(StoreNode).where(
        StoreNode.tenant_id == tenant.id, StoreNode.active.is_(True)))).all()
    assigned_branches = {branch_id for item in active_nodes for branch_id in (item.branch_ids or [])}
    overlapping = sorted(set(branch_ids) & assigned_branches)
    if overlapping:
        raise HTTPException(409, "each branch can be assigned to only one active store node: " +
                            ", ".join(overlapping))
    secret = new_node_secret()
    node = StoreNode(tenant_id=tenant.id, node_key=f"node-{uuid.uuid4()}", name=data.name,
                     branch_ids=branch_ids, secret_hash=hash_node_secret(secret))
    db.add(node)
    await db.flush()
    db.add(EdgeReplicationCheckpoint(node_id=node.id))
    await audit(db, actor.tenant_id, "store_node.enrolled", "store_node", str(node.id), {
        "tenant_id": str(node.tenant_id), "name": node.name, "branch_ids": branch_ids,
    }, str(actor.user_id))
    await db.commit()
    return {**node_response(node), "node_secret": secret}


@router.get("/tenant/overview")
async def tenant_stores_overview(actor: CurrentActor = Depends(current_actor),
                                 db: AsyncSession = Depends(get_db)):
    """One owner-abroad page: per-branch today's numbers + per-node sync health."""
    from app.models.organization import Branch
    from app.models.sales import CashSession, Sale
    await authorize(db, actor, "reports.read")
    stale_after = 24 * 3600
    now = datetime.now(timezone.utc)
    nodes = (await db.scalars(select(StoreNode).where(
        StoreNode.tenant_id == actor.tenant_id).order_by(StoreNode.name))).all()
    conflicts_by_node = dict((await db.execute(
        select(EdgeReplicationInbox.node_id, func.count())
        .where(EdgeReplicationInbox.tenant_id == actor.tenant_id,
               EdgeReplicationInbox.status == "conflict")
        .group_by(EdgeReplicationInbox.node_id)
    )).all())
    node_payload = []
    for node in nodes:
        health = node.health or {}
        conflicts = conflicts_by_node.get(node.id, 0)
        last_seen = node.last_seen_at
        seen_seconds = int((now - last_seen).total_seconds()) if last_seen else None
        if last_seen is None:
            sync_status = "never_connected"
        elif seen_seconds > stale_after:
            sync_status = "offline"
        elif conflicts:
            sync_status = "conflict"
        elif int(health.get("pending_outbox_count") or 0) > 0 or int(health.get("failed_outbox_count") or 0) > 0:
            sync_status = "syncing"
        else:
            sync_status = "healthy"
        node_payload.append({
            "id": str(node.id), "name": node.name,
            "branch_ids": node.branch_ids or [],
            "active": node.active, "app_version": node.app_version,
            "sync_status": sync_status,
            "last_seen_seconds_ago": seen_seconds,
            "last_seen_at": last_seen.isoformat() if last_seen else None,
            "last_sync_at": node.last_sync_at.isoformat() if node.last_sync_at else None,
            "last_backup_at": node.last_backup_at.isoformat() if node.last_backup_at else None,
            "pending_commands": int(health.get("pending_outbox_count") or 0),
            "failed_commands": int(health.get("failed_outbox_count") or 0),
            "rejected_commands": conflicts,
            "oldest_pending_seconds": health.get("oldest_pending_seconds"),
            "database_ready": health.get("database_ready"),
            "bootstrap_complete": health.get("bootstrap_complete", False),
        })
    # Today's synced trading picture per branch, in the tenant's timezone.
    from app.services.dashboard import tenant_reporting_context
    from app.services.reports import _bounds
    _, zone = await tenant_reporting_context(db, actor.tenant_id)
    lower, upper = _bounds(now.date(), now.date(), zone)
    sale_filters = [Sale.tenant_id == actor.tenant_id, Sale.status.notin_(["voided"]),
                    Sale.created_at >= lower, Sale.created_at <= upper]
    rows = (await db.execute(
        select(Sale.branch_id,
               func.count(Sale.id),
               func.coalesce(func.sum(Sale.total), 0),
               func.coalesce(func.sum(Sale.discount + Sale.promotion_discount), 0))
        .where(*sale_filters).group_by(Sale.branch_id))).all()
    session_rows = (await db.execute(
        select(CashSession.branch_id, func.count(CashSession.id)).where(
            CashSession.tenant_id == actor.tenant_id, CashSession.status == "open")
        .group_by(CashSession.branch_id))).all()
    open_by_branch = {branch_id: int(count) for branch_id, count in session_rows}
    branches = (await db.scalars(select(Branch).where(
        Branch.tenant_id == actor.tenant_id, Branch.active.is_(True)).order_by(
        Branch.name))).all()
    sales_by_branch = {branch_id: (int(count), str(total), str(discount)) for branch_id, count, total, discount in rows}
    return {
        "date": now.date().isoformat(),
        "branches": [{"id": str(branch.id), "name": branch.name,
                      "net_sales": sales_by_branch.get(branch.id, (0, "0", "0"))[1],
                      "sale_count": sales_by_branch.get(branch.id, (0, "0", "0"))[0],
                      "open_terminals": open_by_branch.get(branch.id, 0)} for branch in branches],
        "nodes": node_payload,
    }


@router.get("/nodes")
async def list_store_nodes(actor: Annotated[CurrentActor, Depends(require_platform_super_admin)],
                           db: Annotated[AsyncSession, Depends(get_db)],
                           tenant_id: uuid.UUID | None = None):
    query = select(StoreNode).order_by(StoreNode.name)
    if tenant_id:
        query = query.where(StoreNode.tenant_id == tenant_id)
    nodes = (await db.scalars(query)).all()
    return [node_response(node) for node in nodes]


@router.post("/nodes/{node_id}/rotate-secret")
async def rotate_store_node_secret(
    node_id: uuid.UUID,
    actor: Annotated[CurrentActor, Depends(require_platform_super_admin)],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    node = await db.scalar(select(StoreNode).where(StoreNode.id == node_id).with_for_update())
    if not node:
        raise HTTPException(404, "store node not found")
    if not node.active:
        raise HTTPException(409, "a revoked node cannot regenerate installation values")
    secret = new_node_secret()
    node.secret_hash = hash_node_secret(secret)
    # Keep already queued releases verifiable after the Hub adopts the new secret.
    releases = (await db.scalars(select(EdgeReplicationOutbox).where(
        EdgeReplicationOutbox.node_id == node.id,
        EdgeReplicationOutbox.message_type == "release.available"))).all()
    for release in releases:
        unsigned = {key: value for key, value in release.payload.items() if key != "signature"}
        release.payload = {**unsigned, "signature": sign_release_payload(unsigned, node.secret_hash)}
    await audit(db, actor.tenant_id, "store_node.secret_rotated", "store_node", str(node.id), {
        "tenant_id": str(node.tenant_id), "name": node.name, "branch_ids": node.branch_ids,
    }, str(actor.user_id))
    await db.commit()
    return {**node_response(node), "node_secret": secret}


@router.post("/nodes/{node_id}/revoke")
async def revoke_store_node(
    node_id: uuid.UUID,
    actor: Annotated[CurrentActor, Depends(require_platform_super_admin)],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    node = await db.scalar(select(StoreNode).where(StoreNode.id == node_id).with_for_update())
    if not node:
        raise HTTPException(404, "store node not found")
    if node.active:
        node.active = False
        node.offline_approved_at = None
        node.offline_approved_by_user_id = None
        await audit(db, actor.tenant_id, "store_node.revoked", "store_node", str(node.id), {
            "tenant_id": str(node.tenant_id), "name": node.name, "branch_ids": node.branch_ids,
            "active": False,
        }, str(actor.user_id))
        await db.commit()
    return node_response(node)


@router.delete("/nodes/{node_id}", status_code=204)
async def clear_unused_store_node(
    node_id: uuid.UUID,
    actor: Annotated[CurrentActor, Depends(require_platform_super_admin)],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    node = await db.scalar(select(StoreNode).where(StoreNode.id == node_id).with_for_update())
    if not node:
        raise HTTPException(404, "store node not found")
    received = await db.scalar(select(EdgeReplicationInbox.id).where(
        EdgeReplicationInbox.node_id == node.id).limit(1))
    backup = await db.scalar(select(StoreNodeBackup.id).where(
        StoreNodeBackup.node_id == node.id).limit(1))
    if (node.last_seen_at or node.last_sync_at or node.last_backup_at
            or node.bootstrap_completed_at or received or backup):
        raise HTTPException(409, "this node has connected; revoke it to preserve its history")
    await audit(db, actor.tenant_id, "store_node.cleared", "store_node", str(node.id), {
        "tenant_id": str(node.tenant_id), "name": node.name, "branch_ids": node.branch_ids,
    }, str(actor.user_id))
    await db.execute(delete(EdgeReplicationOutbox).where(EdgeReplicationOutbox.node_id == node.id))
    await db.execute(delete(EdgeReplicationCheckpoint).where(EdgeReplicationCheckpoint.node_id == node.id))
    await db.delete(node)
    await db.commit()


@router.post("/nodes/{node_id}/verify-backup-restore")
async def verify_store_node_backup_restore(node_id: uuid.UUID,
                                           actor: Annotated[CurrentActor, Depends(require_platform_super_admin)],
                                           db: Annotated[AsyncSession, Depends(get_db)]):
    """Record an operator's successful restore of the node's latest backup."""
    node = await db.get(StoreNode, node_id)
    if not node:
        raise HTTPException(404, "store node not found")
    latest_backup = await db.scalar(select(StoreNodeBackup).where(
        StoreNodeBackup.node_id == node.id).order_by(StoreNodeBackup.completed_at.desc()))
    if not latest_backup:
        raise HTTPException(422, "record an acknowledged backup before verifying a restore")
    now = datetime.now(timezone.utc)
    node.backup_restore_verified_at = now
    node.backup_restore_verified_by_user_id = actor.user_id
    node.offline_approved_at = None
    node.offline_approved_by_user_id = None
    await audit(db, actor.tenant_id, "store_node.backup_restore_verified", "store_node", str(node.id), {
        "backup_id": str(latest_backup.id), "completed_at": latest_backup.completed_at.isoformat(),
    }, str(actor.user_id))
    await db.commit()
    return node_response(node)


@router.post("/nodes/{node_id}/approve-offline-go-live")
async def approve_store_node_offline_go_live(node_id: uuid.UUID,
                                             actor: Annotated[CurrentActor, Depends(require_platform_super_admin)],
                                             db: Annotated[AsyncSession, Depends(get_db)]):
    """Require every technical evidence item before platform approval."""
    node = await db.get(StoreNode, node_id)
    if not node:
        raise HTTPException(404, "store node not found")
    readiness = offline_node_readiness(node)
    if readiness["status"] != "approval_required":
        raise HTTPException(422, "offline go-live cannot be approved until heartbeat, bootstrap, outbox, backup, and restore evidence are complete")
    now = datetime.now(timezone.utc)
    node.offline_approved_at = now
    node.offline_approved_by_user_id = actor.user_id
    await audit(db, actor.tenant_id, "store_node.offline_go_live_approved", "store_node", str(node.id), {
        "requirements": readiness["requirements"],
    }, str(actor.user_id))
    await db.commit()
    return node_response(node)


@router.get("/tenants/{tenant_id}/branches")
async def list_store_node_tenant_branches(
    tenant_id: uuid.UUID,
    actor: Annotated[CurrentActor, Depends(require_platform_super_admin)],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    """Expose eligible branches to the platform-only node enrolment screen."""
    tenant = await db.get(Tenant, tenant_id)
    if not tenant or not tenant.active:
        raise HTTPException(404, "active tenant not found")
    branches = (await db.scalars(select(Branch).where(
        Branch.tenant_id == tenant_id, Branch.active.is_(True)).order_by(Branch.name))).all()
    return [{"id": str(branch.id), "name": branch.name, "code": branch.code}
            for branch in branches]


@router.get("/releases")
async def list_store_node_releases(
    actor: Annotated[CurrentActor, Depends(require_platform_super_admin)],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    releases = (await db.scalars(select(StoreNodeRelease).order_by(
        StoreNodeRelease.created_at.desc()))).all()
    return [release_response(release) for release in releases]


@router.post("/releases", status_code=201)
async def create_store_node_release(
    data: StoreNodeReleaseCreate,
    actor: Annotated[CurrentActor, Depends(require_platform_super_admin)],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    if "@sha256:" not in data.image_ref:
        raise HTTPException(422, "release image_ref must use an immutable @sha256 digest")
    if await db.scalar(select(StoreNodeRelease).where(StoreNodeRelease.version == data.version.strip())):
        raise HTTPException(409, "a release with this version already exists")
    release = StoreNodeRelease(version=data.version.strip(), image_ref=data.image_ref.strip(),
                               release_notes=data.release_notes, created_by_user_id=actor.user_id)
    db.add(release)
    await db.commit()
    return release_response(release)


@router.post("/releases/{release_id}/publish")
async def publish_store_node_release(
    release_id: uuid.UUID,
    actor: Annotated[CurrentActor, Depends(require_platform_super_admin)],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    release = await db.get(StoreNodeRelease, release_id)
    if not release:
        raise HTTPException(404, "store-node release not found")
    if release.status == "retired":
        raise HTTPException(409, "a retired release cannot be published")
    release.status = "published"
    release.published_at = release.published_at or datetime.now(timezone.utc)
    await db.commit()
    return release_response(release)


@router.post("/releases/{release_id}/assign")
async def assign_store_node_release(
    release_id: uuid.UUID,
    data: StoreNodeReleaseAssign,
    actor: Annotated[CurrentActor, Depends(require_platform_super_admin)],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    release = await db.get(StoreNodeRelease, release_id)
    if not release or release.status != "published":
        raise HTTPException(404, "published store-node release not found")
    node_ids = set(data.node_ids)
    nodes = (await db.scalars(select(StoreNode).where(
        StoreNode.id.in_(node_ids), StoreNode.active.is_(True)))).all()
    if len(nodes) != len(node_ids):
        raise HTTPException(422, "every selected node must be active")
    payload = {"release_id": str(release.id), "version": release.version,
               "image_ref": release.image_ref, "release_notes": release.release_notes}
    for node in nodes:
        node.target_release_id = release.id
        node.update_status = "offered"
        node.update_status_at = datetime.now(timezone.utc)
        node.update_error = None
        # Sign per node, keyed by the node's stored secret hash. The agent
        # derives the identical key from its plaintext enrollment secret
        # (hash_node_secret), so release injection/tampering dies on the node.
        signed_payload = {**payload, "signature": sign_release_payload(payload, node.secret_hash)}
        await queue_node_message(db, node, "release.available", signed_payload)
    await db.commit()
    return {"release": release_response(release), "assigned_node_ids": [str(node.id) for node in nodes]}


@router.post("/releases/acknowledge")
async def acknowledge_store_node_release(
    data: StoreNodeReleaseAcknowledge,
    node: Annotated[StoreNode, Depends(current_store_node)],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    if node.target_release_id != data.release_id:
        raise HTTPException(409, "release is not assigned to this store node")
    node.update_status = data.status
    node.update_status_at = datetime.now(timezone.utc)
    node.update_error = data.error if data.status == "failed" else None
    if data.status == "applied":
        release = await db.get(StoreNodeRelease, data.release_id)
        node.app_version = release.version if release else node.app_version
    await db.commit()
    return {"status": node.update_status}


@router.post("/heartbeat")
async def report_health(report: EdgeHealthReport,
                        node: Annotated[StoreNode, Depends(current_store_node)],
                        db: Annotated[AsyncSession, Depends(get_db)]):
    node.app_version = report.app_version
    node.health = report.model_dump(mode="json")
    node.last_seen_at = datetime.now(timezone.utc)
    if report.bootstrap_complete and not node.bootstrap_completed_at:
        node.bootstrap_completed_at = node.last_seen_at
    await db.commit()
    return {"status": "accepted", "server_time": datetime.now(timezone.utc).isoformat()}


@router.get("/bootstrap")
async def bootstrap_store_node(node: Annotated[StoreNode, Depends(current_store_node)],
                               db: Annotated[AsyncSession, Depends(get_db)]):
    """Return the safe operational reference snapshot for a newly enrolled node.

    Password hashes travel only over the already authenticated TLS node channel;
    MFA secrets and cloud refresh sessions are intentionally never copied.
    """
    from app.services.edge_operations import store_write_lease
    await store_write_lease(db, exclusive=True, tenant_id=node.tenant_id)
    tenant = await db.get(Tenant, node.tenant_id)
    plan = await db.get(LicensePlan, tenant.license_plan_id) if tenant.license_plan_id else None
    settings = await db.scalar(select(TenantSettings).where(TenantSettings.tenant_id == node.tenant_id))
    branch_ids = [uuid.UUID(value) for value in (node.branch_ids or [])]
    branches = (await db.scalars(select(Branch).where(Branch.id.in_(branch_ids)))).all()
    products = (await db.scalars(select(Product).where(Product.tenant_id == node.tenant_id))).all()
    suppliers = (await db.scalars(select(Supplier).where(Supplier.tenant_id == node.tenant_id))).all()
    users = (await db.execute(select(User, TenantMembership).join(
        TenantMembership, TenantMembership.user_id == User.id).where(
            TenantMembership.tenant_id == node.tenant_id,
            ~TenantMembership.role.startswith("platform_")))).all()
    points = (await db.scalars(select(CashPoint).where(
        CashPoint.tenant_id == node.tenant_id, CashPoint.branch_id.in_(branch_ids)))).all()
    balances = (await db.scalars(select(StockBalance).where(
        StockBalance.tenant_id == node.tenant_id, StockBalance.branch_id.in_(branch_ids)))).all()
    batches = (await db.scalars(select(ProductBatch).where(
        ProductBatch.tenant_id == node.tenant_id, ProductBatch.branch_id.in_(branch_ids)))).all()
    from app.services.edge_access import access_snapshot
    from app.services.edge_snapshot import operational_snapshot
    return {
        "schema_version": 2,
        "assigned_branch_ids": node.branch_ids or [],
        "license_plan": {column.key: getattr(plan, column.key) for column in LicensePlan.__table__.columns} if plan else None,
        "access": await access_snapshot(db, node.tenant_id),
        "operations": await operational_snapshot(db, node.tenant_id, node.branch_ids),
        "tenant": {"id": str(tenant.id), "name": tenant.name, "slug": tenant.slug,
                   "public_id": str(tenant.public_id),
                   "currency": tenant.currency, "active": tenant.active,
                   "licensed_modules": filter_licensed_modules(tenant.licensed_modules or []),
                   "cash_point_limit": tenant.cash_point_limit,
                   "license_plan_id": str(tenant.license_plan_id) if tenant.license_plan_id else None,
                   "license_plan_expires_at": tenant.license_plan_expires_at.isoformat() if tenant.license_plan_expires_at else None,
                   },
        "module_licenses": [{"module": row.module, "active": row.active,
                             "expires_at": row.expires_at.isoformat() if row.expires_at else None}
                            for row in (await db.scalars(select(TenantModuleLicense).where(
                                TenantModuleLicense.tenant_id == tenant.id)))],
        "settings": {"brand_name": settings.brand_name, "primary_color": settings.primary_color,
                     "secondary_color": settings.secondary_color, "timezone": settings.timezone,
                     "enabled_modules": settings.enabled_modules or [],
                     "feature_flags": settings.feature_flags or {}} if settings else {},
        "branches": [{"id": str(item.id), "name": item.name, "code": item.code, "active": item.active}
                     for item in branches],
        "users": [{"id": str(user.id), "email": user.email, "full_name": user.full_name,
                    "password_hash": user.password_hash, "active": user.active,
                    "password_must_change": user.password_must_change,
                    "role": membership.role, "branch_ids": membership.branch_ids or [],
                    "attributes": membership.attributes or {},
                    "user_attributes": user.attributes or {}} for user, membership in users],
        "products": [{"id": str(item.id), "sku": item.sku, "barcode": item.barcode,
                      "name": item.name, "manufacturer": item.manufacturer,
                      "category": item.category, "unit": item.unit,
                      "selling_price": str(item.selling_price), "cost_price": str(item.cost_price),
                      "reorder_level": item.reorder_level, "active": item.active,
                      "pos_enabled": item.pos_enabled} for item in products],
        "suppliers": [{"id": str(item.id), "name": item.name, "code": item.code,
                       "contact_name": item.contact_name, "phone": item.phone, "email": item.email,
                       "payment_terms_days": item.payment_terms_days, "active": item.active}
                      for item in suppliers],
        "cash_points": [{"id": str(item.id), "branch_id": str(item.branch_id), "number": item.number,
                         "active": item.active} for item in points],
        "stock_balances": [{"id": str(item.id), "branch_id": str(item.branch_id), "product_id": str(item.product_id),
                            "quantity": str(item.quantity)} for item in balances],
        "product_batches": [{"id": str(item.id), "branch_id": str(item.branch_id),
                             "product_id": str(item.product_id), "batch_number": item.batch_number,
                             "expiry_date": item.expiry_date.isoformat() if item.expiry_date else None,
                             "quantity": str(item.quantity), "unit_cost": str(item.unit_cost)} for item in batches],
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }


@router.post("/sync/exchange")
async def exchange(request: EdgeSyncExchangeRequest,
                   node: Annotated[StoreNode, Depends(current_store_node)],
                   db: Annotated[AsyncSession, Depends(get_db)]):
    from app.services.edge_operations import store_write_lease
    await store_write_lease(db, tenant_id=node.tenant_id)
    checkpoint = await db.scalar(select(EdgeReplicationCheckpoint).where(
        EdgeReplicationCheckpoint.node_id == node.id).with_for_update())
    if not checkpoint:
        checkpoint = EdgeReplicationCheckpoint(node_id=node.id)
        db.add(checkpoint)
        await db.flush()
    accepted = []
    for message in request.messages:
        unresolved = await db.scalar(select(EdgeReplicationInbox.origin_sequence).where(
            EdgeReplicationInbox.node_id == node.id,
            EdgeReplicationInbox.origin_sequence < message.origin_sequence,
            EdgeReplicationInbox.status != "accepted").order_by(EdgeReplicationInbox.origin_sequence).limit(1))
        if unresolved is not None:
            raise HTTPException(409, f"resolve origin sequence {unresolved} before delivering later operations")
        digest = payload_hash(message.payload)
        existing = await db.scalar(select(EdgeReplicationInbox).where(
            EdgeReplicationInbox.node_id == node.id,
            EdgeReplicationInbox.message_id == str(message.message_id)))
        if existing:
            if existing.origin_sequence != message.origin_sequence or not secrets.compare_digest(existing.payload_hash, digest):
                raise HTTPException(409, "message id was replayed with different content")
            if existing.status == "accepted":
                accepted.append({"message_id": str(message.message_id), "status": "duplicate"})
                continue
            # A rejected command has never been applied. An explicit retry must
            # revalidate it rather than acknowledging it as a successful duplicate.
            record = existing
        else:
            expected = checkpoint.last_received_sequence + 1
            if message.origin_sequence != expected:
                raise HTTPException(409, f"expected origin sequence {expected}, received {message.origin_sequence}")
            record = EdgeReplicationInbox(
                tenant_id=node.tenant_id, node_id=node.id, origin_sequence=message.origin_sequence,
                message_id=str(message.message_id), message_type=message.message_type,
                payload=message.payload, payload_hash=digest, occurred_at=message.occurred_at,
                status="received",
            )
            db.add(record)
            checkpoint.last_received_sequence = message.origin_sequence
        try:
            async with db.begin_nested():
                result = await apply_edge_command(db, node, message.message_type, message.payload)
            record.status, record.result, record.error = "accepted", result, None
            accepted.append({"message_id": str(message.message_id), "status": "accepted", "result": result})
        except (HTTPException, KeyError, TypeError, ValueError, IntegrityError) as error:
            detail = ("Server data conflicts with this operation; baseline review is required"
                      if isinstance(error, IntegrityError) else getattr(error, "detail", str(error))) or "edge command could not be applied"
            record.status, record.result, record.error = "conflict", {"error": str(detail)}, str(detail)
            accepted.append({"message_id": str(message.message_id), "status": "conflict", "error": str(detail)})
            break
    remote = (await db.scalars(select(EdgeReplicationOutbox).where(
        EdgeReplicationOutbox.node_id == node.id,
        EdgeReplicationOutbox.delivery_sequence > request.last_remote_sequence,
    ).order_by(EdgeReplicationOutbox.delivery_sequence).limit(100))).all()
    node.last_sync_at = datetime.now(timezone.utc)
    await db.commit()
    return {
        "accepted": accepted,
        "last_received_sequence": checkpoint.last_received_sequence,
        "remote_messages": [{
            "delivery_sequence": item.delivery_sequence, "message_type": item.message_type,
            "payload": item.payload, "created_at": item.created_at.isoformat(),
        } for item in remote],
        "server_time": datetime.now(timezone.utc).isoformat(),
    }


async def require_acknowledged_backup(db: AsyncSession, node: StoreNode, sequence: int):
    checkpoint = await db.scalar(select(EdgeReplicationCheckpoint).where(
        EdgeReplicationCheckpoint.node_id == node.id))
    if sequence > (checkpoint.last_received_sequence if checkpoint else 0):
        raise HTTPException(409, "backup covers local transactions not yet acknowledged by cloud")
    incomplete = await db.scalar(select(EdgeReplicationInbox.id).where(
        EdgeReplicationInbox.node_id == node.id,
        EdgeReplicationInbox.origin_sequence <= sequence,
        EdgeReplicationInbox.status != "accepted").limit(1))
    if incomplete:
        raise HTTPException(409, "backup includes an unresolved synchronization conflict")


@router.post("/backups", status_code=201)
async def record_backup(manifest: EdgeBackupManifest,
                        node: Annotated[StoreNode, Depends(current_store_node)],
                        db: Annotated[AsyncSession, Depends(get_db)]):
    await require_acknowledged_backup(db, node, manifest.outbox_through_sequence)
    if backup_storage_configured():
        prefix = f"{settings.edge_backup_s3_prefix.strip('/') or 'store-node-backups'}/{node.tenant_id}/{node.id}/"
        if not manifest.object_key.startswith(prefix):
            raise HTTPException(400, "backup object key is outside this store node's backup prefix")
        try:
            response = backup_s3_client().head_object(
                Bucket=settings.edge_backup_s3_bucket, Key=manifest.object_key)
        except Exception as error:
            raise HTTPException(409, "backup object is not available in object storage") from error
        metadata = response.get("Metadata", {})
        if response.get("ContentLength") != manifest.size_bytes or metadata.get("sha256") != manifest.sha256.lower():
            raise HTTPException(409, "backup object metadata does not match its manifest")
    else:
        from app.services.edge_backup import verify_stored_backup
        verify_stored_backup(node, manifest)
    existing = await db.scalar(select(StoreNodeBackup).where(
        StoreNodeBackup.node_id == node.id, StoreNodeBackup.object_key == manifest.object_key))
    if existing:
        if existing.sha256 != manifest.sha256.lower() or existing.size_bytes != manifest.size_bytes:
            raise HTTPException(409, "backup manifest conflicts with the stored record")
        return {"id": str(existing.id), "status": "recorded", "duplicate": True}
    record = StoreNodeBackup(tenant_id=node.tenant_id, node_id=node.id,
                             object_key=manifest.object_key, sha256=manifest.sha256.lower(),
                             size_bytes=manifest.size_bytes,
                             outbox_through_sequence=manifest.outbox_through_sequence,
                             completed_at=manifest.completed_at)
    db.add(record)
    node.last_backup_at = manifest.completed_at
    try:
        await db.commit()
    except IntegrityError as error:
        await db.rollback()
        raise HTTPException(409, "backup manifest already recorded") from error
    return {"id": str(record.id), "status": "recorded"}


@router.post("/backups/upload-url")
async def create_backup_upload_url(request: EdgeBackupUploadRequest,
                                   node: Annotated[StoreNode, Depends(current_store_node)],
                                   db: Annotated[AsyncSession, Depends(get_db)]):
    """Authorize a direct, short-lived upload of an acknowledged local backup."""
    await require_acknowledged_backup(db, node, request.outbox_through_sequence)
    object_key = backup_object_key(node, request.sha256.lower())
    if not backup_storage_configured():
        from app.services.edge_backup import upload_authorization
        return upload_authorization(node, object_key, request.sha256.lower(), request.size_bytes)
    url = backup_s3_client().generate_presigned_url(
        "put_object",
        Params={
            "Bucket": settings.edge_backup_s3_bucket,
            "Key": object_key,
            "ContentType": "application/octet-stream",
            "Metadata": {"sha256": request.sha256.lower()},
        },
        ExpiresIn=settings.edge_backup_upload_url_ttl_seconds,
        HttpMethod="PUT",
    )
    return {"object_key": object_key, "upload_url": url,
            "required_headers": {"Content-Type": "application/octet-stream",
                                 "x-amz-meta-sha256": request.sha256.lower()}}


@router.put("/backups/local-upload")
async def upload_local_backup(request: Request):
    from app.services.edge_backup import receive_backup
    return await receive_backup(request)
