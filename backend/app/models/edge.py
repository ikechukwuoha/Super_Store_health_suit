"""Persistence for a store-local node's authenticated cloud boundary.

These records deliberately sit beside the legacy browser sync tables.  They
are a transport ledger for local installations, not a replacement for the
business/audit models and not database replication.
"""

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import JSON, Boolean, DateTime, ForeignKey, Integer, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, UUIDAuditMixin


class StoreNode(UUIDAuditMixin, Base):
    __tablename__ = "store_nodes"

    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"), index=True)
    node_key: Mapped[str] = mapped_column(String(80), unique=True, index=True)
    name: Mapped[str] = mapped_column(String(160))
    branch_ids: Mapped[list[str]] = mapped_column(JSON, default=list)
    secret_hash: Mapped[str] = mapped_column(String(128))
    active: Mapped[bool] = mapped_column(Boolean, default=True)
    protocol_version: Mapped[int] = mapped_column(Integer, default=1)
    app_version: Mapped[str | None] = mapped_column(String(80), nullable=True)
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_sync_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_backup_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    bootstrap_completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    backup_restore_verified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    backup_restore_verified_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("users.id"), nullable=True)
    offline_approved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    offline_approved_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("users.id"), nullable=True)
    target_release_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("store_node_releases.id"), nullable=True, index=True)
    update_status: Mapped[str] = mapped_column(String(30), default="unassigned")
    update_status_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    update_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    health: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)

    __table_args__ = (UniqueConstraint("tenant_id", "name", name="uq_store_nodes_tenant_name"),)


class StoreNodeRelease(UUIDAuditMixin, Base):
    """A globally published, immutable application image for selected nodes."""

    __tablename__ = "store_node_releases"

    version: Mapped[str] = mapped_column(String(80), unique=True, index=True)
    image_ref: Mapped[str] = mapped_column(String(500))
    release_notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(String(30), default="draft")
    created_by_user_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("users.id"), nullable=True)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class EdgeReplicationInbox(UUIDAuditMixin, Base):
    """Cloud receipt ledger for messages originating at a store node."""

    __tablename__ = "edge_replication_inbox"

    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"), index=True)
    node_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("store_nodes.id"), index=True)
    origin_sequence: Mapped[int] = mapped_column(Integer)
    message_id: Mapped[str] = mapped_column(String(80))
    message_type: Mapped[str] = mapped_column(String(100))
    payload: Mapped[dict[str, Any]] = mapped_column(JSON)
    payload_hash: Mapped[str] = mapped_column(String(64))
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    status: Mapped[str] = mapped_column(String(30), default="received")
    result: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        UniqueConstraint("node_id", "origin_sequence", name="uq_edge_inbox_node_sequence"),
        UniqueConstraint("node_id", "message_id", name="uq_edge_inbox_node_message"),
    )


class EdgeReplicationOutbox(UUIDAuditMixin, Base):
    """Cloud-to-node configuration or reconciliation messages."""

    __tablename__ = "edge_replication_outbox"

    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"), index=True)
    node_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("store_nodes.id"), index=True)
    delivery_sequence: Mapped[int] = mapped_column(Integer)
    message_type: Mapped[str] = mapped_column(String(100))
    payload: Mapped[dict[str, Any]] = mapped_column(JSON)

    __table_args__ = (UniqueConstraint("node_id", "delivery_sequence", name="uq_edge_outbox_node_sequence"),)


class EdgeReplicationCheckpoint(UUIDAuditMixin, Base):
    __tablename__ = "edge_replication_checkpoints"

    node_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("store_nodes.id"), unique=True, index=True)
    last_received_sequence: Mapped[int] = mapped_column(Integer, default=0)
    last_delivered_sequence: Mapped[int] = mapped_column(Integer, default=0)


class StoreNodeBackup(UUIDAuditMixin, Base):
    __tablename__ = "store_node_backups"

    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"), index=True)
    node_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("store_nodes.id"), index=True)
    object_key: Mapped[str] = mapped_column(String(500))
    sha256: Mapped[str] = mapped_column(String(64))
    size_bytes: Mapped[int] = mapped_column(Integer)
    outbox_through_sequence: Mapped[int] = mapped_column(Integer)
    completed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    __table_args__ = (UniqueConstraint("node_id", "object_key", name="uq_store_node_backup_object"),)


class LocalReplicationState(Base):
    """Single-row state used only inside a store-local database."""

    __tablename__ = "local_replication_state"

    key: Mapped[str] = mapped_column(String(40), primary_key=True, default="default")
    next_origin_sequence: Mapped[int] = mapped_column(Integer, default=0)
    last_remote_sequence: Mapped[int] = mapped_column(Integer, default=0)
    last_cloud_success_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_cloud_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_backup_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_backup_sequence: Mapped[int] = mapped_column(Integer, default=0)
    last_backup_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    assigned_branch_ids: Mapped[list[str]] = mapped_column(JSON, default=list, server_default="[]")


class LocalReplicationOutbox(UUIDAuditMixin, Base):
    """Durable business-command ledger written in the local DB transaction."""

    __tablename__ = "local_replication_outbox"

    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"), index=True)
    origin_sequence: Mapped[int] = mapped_column(Integer, unique=True, index=True)
    message_id: Mapped[str] = mapped_column(String(80), unique=True, index=True)
    command_type: Mapped[str] = mapped_column(String(100))
    actor_user_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("users.id"), index=True)
    branch_ids: Mapped[list[str]] = mapped_column(JSON, default=list)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON)
    status: Mapped[str] = mapped_column(String(30), default="pending")
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    acknowledged_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
