"""Deterministic, auditable readiness rules for offline store nodes."""

from app.core.operation_time import business_now
from datetime import datetime, timedelta, timezone

from app.models.edge import StoreNode


HEARTBEAT_MAX_AGE = timedelta(minutes=5)
BACKUP_MAX_AGE = timedelta(hours=26)


def utc(value: datetime | None) -> datetime | None:
    if value and value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def offline_node_readiness(node: StoreNode, now: datetime | None = None) -> dict:
    """Return the first unmet release requirement and every evidence flag."""
    now = now or business_now()
    health = node.health or {}
    last_seen = utc(node.last_seen_at)
    last_backup = utc(node.last_backup_at)
    bootstrap_at = utc(node.bootstrap_completed_at)
    restore_at = utc(node.backup_restore_verified_at)
    approved_at = utc(node.offline_approved_at)
    heartbeat = bool(last_seen and last_seen >= now - HEARTBEAT_MAX_AGE and health.get("database_ready") is True)
    bootstrap = bool(bootstrap_at and health.get("bootstrap_complete") is True)
    outbox_reconciled = health.get("pending_outbox_count") == 0
    backup = bool(last_backup and last_backup >= now - BACKUP_MAX_AGE)
    restore_verified = bool(last_backup and restore_at and restore_at >= last_backup)
    approved = bool(restore_at and approved_at and approved_at >= restore_at)
    requirements = {
        "recent_healthy_heartbeat": heartbeat,
        "bootstrap_completed": bootstrap,
        "outbox_reconciled": outbox_reconciled,
        "fresh_acknowledged_backup": backup,
        "backup_restore_verified": restore_verified,
        "platform_go_live_approved": approved,
    }
    if not heartbeat:
        status = "awaiting_connection"
    elif not bootstrap:
        status = "bootstrap_required"
    elif not outbox_reconciled:
        status = "synchronizing"
    elif not backup:
        status = "backup_required"
    elif not restore_verified:
        status = "restore_verification_required"
    elif not approved:
        status = "approval_required"
    else:
        status = "ready"
    return {"status": status, "ready": status == "ready", "requirements": requirements}
