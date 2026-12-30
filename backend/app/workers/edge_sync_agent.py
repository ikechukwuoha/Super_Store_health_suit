"""Store-node process for cloud health and replication exchange.

The worker drains the local transactional outbox in ordered, bounded batches.
It does not use database replication.
"""

import argparse
import asyncio
import hashlib
import http.client
import json
import logging
import os
import shutil
import subprocess
import uuid
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urlsplit

from sqlalchemy import func, select, text

from app.core.config import settings
from app.db.session import SessionLocal
from app.models.edge import LocalReplicationOutbox, LocalReplicationState
from app.models.organization import Tenant
from app.services.store_bootstrap import apply_bootstrap, refresh_reference_data

MAX_SEND_ATTEMPTS = 12
logger = logging.getLogger(__name__)


def configured() -> bool:
    return bool(settings.edge_cloud_url and settings.edge_node_id and settings.edge_node_secret)


def require_secure_transport() -> None:
    """The node secret and all replicated business data cross the public
    internet to reach the cloud; plaintext HTTP is never acceptable there.

    A loopback or private (RFC1918) cloud address outside production is
    permitted — LAN pilots and hub-to-cloud-over-VPN setups — because such
    traffic never crosses an untrusted network."""
    target = urlsplit(settings.edge_cloud_url)
    if target.scheme == "https":
        return
    import ipaddress
    host = target.hostname or ""
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        address = None
    private_target = host == "localhost" or (address is not None and (address.is_private or address.is_loopback))
    if private_target and settings.environment != "production":
        return
    raise RuntimeError(
        "EDGE_CLOUD_URL must use https — the store node sends its enrollment "
        "secret and customer data over this connection")


def staged_release_path() -> Path:
    return Path(settings.edge_update_directory) / "pending-release.json"


def stage_release(payload: dict) -> None:
    unsigned = {key: value for key, value in payload.items() if key != "signature"}
    signature = str(payload.get("signature") or "")
    # The cloud signs the release descriptor keyed by this node's stored
    # secret hash; the agent derives the identical key from its plaintext
    # enrollment secret. A tampered or injected release cannot stage.
    from app.services.edge import hash_node_secret, verify_release_signature
    if not signature or not verify_release_signature(unsigned, signature,
                                                     hash_node_secret(settings.edge_node_secret)):
        raise ValueError("release signature is missing or invalid")
    if not {"release_id", "version", "image_ref"}.issubset(unsigned) or \
            "@sha256:" not in str(unsigned["image_ref"]):
        raise ValueError("cloud release payload is incomplete or not immutable")
    path = staged_release_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(payload, sort_keys=True, indent=2), encoding="utf-8")
    temporary.replace(path)


def load_staged_release() -> dict | None:
    path = staged_release_path()
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return payload if isinstance(payload, dict) else None


async def acknowledge_applied_release_if_running() -> None:
    release = await asyncio.to_thread(load_staged_release)
    if not release or release.get("version") != settings.store_app_version:
        return
    await asyncio.to_thread(post_json, "/api/v1/edge/releases/acknowledge", {
        "release_id": release["release_id"], "status": "applied",
    })
    await asyncio.to_thread(staged_release_path().unlink)
    logger.info("store-node release %s is running and marked applied", release["version"])


async def database_ready() -> bool:
    try:
        async with SessionLocal() as db:
            from sqlalchemy import text
            await db.execute(text("SELECT 1"))
        return True
    except Exception:
        logger.exception("local database health check failed")
        return False


async def next_local_message() -> tuple[LocalReplicationOutbox | None, int]:
    async with SessionLocal() as db:
        state = await db.get(LocalReplicationState, "default")
        message = await db.scalar(select(LocalReplicationOutbox).where(
            LocalReplicationOutbox.status != "acknowledged").order_by(
                LocalReplicationOutbox.origin_sequence).limit(1))
        if message and message.status not in {"pending", "retrying"}:
            # A failed dependency must be resolved before any later operation.
            message = None
        return message, state.last_remote_sequence if state else 0


async def next_local_batch(through_sequence: int | None = None) -> tuple[list, int]:
    async with SessionLocal() as db:
        state = await db.get(LocalReplicationState, "default")
        query = select(LocalReplicationOutbox).where(LocalReplicationOutbox.status != "acknowledged")
        if through_sequence is not None:
            query = query.where(LocalReplicationOutbox.origin_sequence <= through_sequence)
        rows = (await db.scalars(query.order_by(LocalReplicationOutbox.origin_sequence).limit(40))).all()
        batch, size = [], 0
        for row in rows:
            if row.status not in {"pending", "retrying"}:
                break
            encoded = len(json.dumps(row.payload).encode("utf-8"))
            if batch and size + encoded > 2 * 1024 * 1024:
                break
            batch.append(row)
            size += encoded
        return batch, state.last_remote_sequence if state else 0


async def drain_local_queue(through_sequence: int | None = None) -> bool:
    """Stop on the first unresolved operation; never skip its dependencies."""
    checked_protocol = False
    for _ in range(25):
        batch, cursor = await next_local_batch(through_sequence)
        if any(row.command_type == "store.operation" for row in batch) and not checked_protocol:
            capabilities = await asyncio.to_thread(get_json, "/api/v1/edge/status")
            if "store.operation.v1" not in capabilities.get("capabilities", []):
                raise ValueError("Update the server backend before synchronizing this Hub's new offline operations.")
            checked_protocol = True
        messages = [{
            "message_id": row.message_id, "origin_sequence": row.origin_sequence,
            "message_type": row.command_type,
            "payload": {"command": row.payload, "actor_user_id": str(row.actor_user_id),
                        "branch_ids": row.branch_ids},
            "occurred_at": row.created_at.isoformat(),
        } for row in batch]
        exchange = await asyncio.to_thread(post_json, "/api/v1/edge/sync/exchange", {
            "last_remote_sequence": cursor, "messages": messages,
        })
        outcomes = {item["message_id"]: item for item in exchange["accepted"]}
        progress = True
        for row in batch:
            result = outcomes.get(row.message_id)
            if not result:
                progress = False
                break
            await mark_exchange_result(row.message_id, result)
            if result.get("status") not in {"accepted", "duplicate"}:
                progress = False
                break
        await apply_remote_messages(exchange.get("remote_messages", []))
        if not batch or not progress:
            break
    async with SessionLocal() as db:
        query = select(LocalReplicationOutbox.id).where(LocalReplicationOutbox.status != "acknowledged")
        if through_sequence is not None:
            query = query.where(LocalReplicationOutbox.origin_sequence <= through_sequence)
        return await db.scalar(query.limit(1)) is None


async def pending_metrics() -> tuple[int, int | None]:
    async with SessionLocal() as db:
        count = await db.scalar(select(func.count(LocalReplicationOutbox.id)).where(
            LocalReplicationOutbox.status.in_(["pending", "retrying"])))
        oldest = await db.scalar(select(func.min(LocalReplicationOutbox.created_at)).where(
            LocalReplicationOutbox.status.in_(["pending", "retrying"])))
        if oldest and oldest.tzinfo is None:
            oldest = oldest.replace(tzinfo=timezone.utc)
        age = int((datetime.now(timezone.utc) - oldest).total_seconds()) if oldest else None
        return int(count or 0), age


async def failed_metrics() -> int:
    """Dead-lettered commands the shop manager must review on the node."""
    async with SessionLocal() as db:
        failed = await db.scalar(select(func.count(LocalReplicationOutbox.id)).where(
            LocalReplicationOutbox.status.in_(["failed", "conflict"])))
        return int(failed or 0)


async def backup_candidate() -> tuple[str, int] | None:
    """Return a backup boundary only when every local command is cloud-acknowledged."""
    async with SessionLocal() as db:
        state = await db.get(LocalReplicationState, "default")
        tenant = await db.scalar(select(Tenant).limit(1))
        if not tenant:
            return None
        if not state:
            state = LocalReplicationState(key="default")
            db.add(state)
            await db.commit()
        incomplete = await db.scalar(select(func.count(LocalReplicationOutbox.id)).where(
            LocalReplicationOutbox.status != "acknowledged"))
        if incomplete:
            return None
        now = datetime.now(timezone.utc)
        last_backup_at = state.last_backup_at
        if last_backup_at and last_backup_at.tzinfo is None:
            last_backup_at = last_backup_at.replace(tzinfo=timezone.utc)
        if last_backup_at and (now - last_backup_at).total_seconds() < settings.edge_backup_interval_seconds:
            return None
        return str(tenant.id), state.next_origin_sequence


async def record_backup_status(sequence: int | None, error: str | None = None) -> None:
    async with SessionLocal() as db:
        state = await db.get(LocalReplicationState, "default", with_for_update=True)
        if not state:
            state = LocalReplicationState(key="default")
            db.add(state)
        if error:
            state.last_backup_error = error[:1000]
        else:
            state.last_backup_at = datetime.now(timezone.utc)
            state.last_backup_sequence = sequence or 0
            state.last_backup_error = None
        await db.commit()


def backup_file_path(tenant_id: str, sequence: int) -> Path:
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    from app.services.backup_files import private_backup_directory
    directory = private_backup_directory(settings.edge_backup_directory)
    return directory / f"{tenant_id}_{settings.edge_node_id}_seq{sequence}_{timestamp}_{uuid.uuid4().hex[:8]}.dump"


def create_postgres_backup(destination: Path, snapshot: str | None = None) -> None:
    parsed = urlsplit(settings.database_url.replace("postgresql+asyncpg", "postgresql"))
    if not parsed.hostname or not parsed.path.strip("/"):
        raise ValueError("DATABASE_URL must identify the store-local PostgreSQL database")
    command = [
        settings.edge_backup_pg_dump_path, "--format=custom", "--no-owner", "--no-privileges",
        "--host", parsed.hostname, "--port", str(parsed.port or 5432),
        "--username", unquote(parsed.username or ""), "--file", str(destination),
        unquote(parsed.path.strip("/")),
    ]
    if snapshot:
        command.insert(1, "--snapshot=" + snapshot)
    environment = {**os.environ, "PGPASSWORD": unquote(parsed.password or "")}
    subprocess.run(command, env=environment, check=True, capture_output=True, text=True)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def local_backup_metadata() -> dict:
    from app.services.backup_files import private_backup_directory
    path = private_backup_directory(settings.edge_backup_directory) / "latest-local.json"
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


async def create_local_backup_if_due(force=False) -> dict:
    """Export a consistent checkpoint without requiring internet or cloud ACKs."""
    previous = await asyncio.to_thread(local_backup_metadata)
    completed = previous.get("completed_at")
    if not force and completed:
        age = (datetime.now(timezone.utc) - datetime.fromisoformat(completed)).total_seconds()
        if age < settings.edge_local_backup_interval_seconds:
            return previous
    async with SessionLocal() as db:
        if db.get_bind().dialect.name != "postgresql":
            return {}
        await db.connection(execution_options={"isolation_level": "REPEATABLE READ"})
        await db.execute(text("SET TRANSACTION READ ONLY"))
        tenant_id = await db.scalar(select(Tenant.id).limit(1))
        if tenant_id is None:
            return {}
        sequence = await db.scalar(select(LocalReplicationState.next_origin_sequence).where(LocalReplicationState.key == "default")) or 0
        exported = await db.scalar(text("SELECT pg_export_snapshot()"))
        path = backup_file_path(str(tenant_id), sequence)
        try:
            await asyncio.to_thread(create_postgres_backup, path, exported)
            checksum = await asyncio.to_thread(sha256_file, path)
        except BaseException:
            path.unlink(missing_ok=True)
            raise
    metadata = {"file": path.name, "sequence": sequence, "sha256": checksum,
                "size_bytes": path.stat().st_size, "completed_at": datetime.now(timezone.utc).isoformat()}
    pending = path.parent / "latest-local.tmp"
    pending.write_text(json.dumps(metadata), encoding="utf-8")
    pending.replace(path.parent / "latest-local.json")
    prefix = f"{tenant_id}_{settings.edge_node_id}_seq"
    archives = sorted(path.parent.glob(prefix + "*.dump"), key=lambda item: item.stat().st_mtime, reverse=True)
    for old in archives[max(2, settings.edge_local_backup_keep_count):]:
        if old.resolve().is_relative_to(path.parent.resolve()):
            old.unlink()
    return metadata


def put_file(upload_url: str, path: Path, headers: dict[str, str]) -> None:
    """Upload without loading a potentially large PostgreSQL dump into memory."""
    target = urlsplit(upload_url)
    if target.scheme != "https":
        # The dump contains the full local customer dataset. A compromised
        # exchange response must not be able to downgrade the upload to
        # plaintext by supplying an http:// URL.
        raise ValueError("backup upload URL must use https")
    connection_type = http.client.HTTPSConnection
    connection = connection_type(target.hostname, target.port, timeout=120)
    request_path = target.path + (f"?{target.query}" if target.query else "")
    try:
        connection.putrequest("PUT", request_path)
        connection.putheader("Content-Length", str(path.stat().st_size))
        for name, value in headers.items():
            connection.putheader(name, value)
        connection.endheaders()
        with path.open("rb") as source:
            while chunk := source.read(1024 * 1024):
                connection.send(chunk)
        response = connection.getresponse()
        response.read()
        if response.status < 200 or response.status >= 300:
            raise OSError(f"backup object upload returned HTTP {response.status}")
    finally:
        connection.close()


async def maybe_upload_backup() -> None:
    candidate = await backup_candidate()
    if not candidate:
        return
    tenant_id, sequence = candidate
    from app.services.backup_files import private_backup_directory
    directory = private_backup_directory(settings.edge_backup_directory)
    attempt_file = directory / "last-upload-attempt.json"
    try:
        attempted = datetime.fromisoformat(json.loads(attempt_file.read_text())["at"])
        if (datetime.now(timezone.utc) - attempted).total_seconds() < 300:
            return
    except (OSError, ValueError, KeyError):
        pass
    attempt_file.write_text(json.dumps({"at": datetime.now(timezone.utc).isoformat()}), encoding="utf-8")
    try:
        local = await create_local_backup_if_due(force=True)
        if not local:
            return
        path = directory / local["file"]
        sequence, sha256 = local["sequence"], local["sha256"]
        # Sales may commit while pg_dump is running. Upload only after every
        # operation visible in this particular snapshot has been acknowledged.
        if not await drain_local_queue(through_sequence=sequence):
            return
        upload = await asyncio.to_thread(post_json, "/api/v1/edge/backups/upload-url", {
            "sha256": sha256, "size_bytes": path.stat().st_size,
            "outbox_through_sequence": sequence,
        })
        if upload.get("provider") == "local":
            if upload.get("upload_path") != "/api/v1/edge/backups/local-upload":
                raise ValueError("unsupported local backup upload endpoint")
            upload_url = settings.edge_cloud_url.rstrip("/") + upload["upload_path"]
        else:
            upload_url = upload["upload_url"]
        await asyncio.to_thread(put_file, upload_url, path,
                                upload.get("required_headers") or {})
        await asyncio.to_thread(post_json, "/api/v1/edge/backups", {
            "object_key": upload["object_key"], "sha256": sha256,
            "size_bytes": path.stat().st_size, "outbox_through_sequence": sequence,
            "completed_at": datetime.now(timezone.utc).isoformat(),
        })
        await record_backup_status(sequence)
        logger.info("uploaded local backup through outbox sequence %s", sequence)
    except (OSError, ValueError, KeyError, subprocess.SubprocessError,
            urllib.error.URLError, urllib.error.HTTPError) as error:
        logger.exception("store-node backup upload failed")
        await record_backup_status(None, str(error))


async def mark_exchange_result(message_id: str, result: dict) -> None:
    async with SessionLocal() as db:
        record = await db.scalar(select(LocalReplicationOutbox).where(
            LocalReplicationOutbox.message_id == message_id).with_for_update())
        if not record:
            return
        record.attempts += 1
        status = result.get("status")
        if status in {"accepted", "duplicate"}:
            record.status, record.last_error = "acknowledged", None
            record.acknowledged_at = datetime.now(timezone.utc)
        elif status == "conflict":
            record.status, record.last_error = "conflict", str(result.get("error") or "cloud rejected command")
        elif record.attempts >= MAX_SEND_ATTEMPTS:
            # Stop here for an explicit retry; dependent operations stay queued.
            record.status, record.last_error = "failed", str(result.get("error") or "unexpected sync result")
        else:
            record.status, record.last_error = "retrying", str(result.get("error") or "unexpected sync result")
        await db.commit()


async def record_cloud_status(error: str | None = None) -> None:
    async with SessionLocal() as db:
        state = await db.get(LocalReplicationState, "default", with_for_update=True)
        if not state:
            state = LocalReplicationState(key="default")
            db.add(state)
        if error:
            state.last_cloud_error = error[:1000]
        else:
            state.last_cloud_success_at = datetime.now(timezone.utc)
            state.last_cloud_error = None
        await db.commit()


async def apply_remote_messages(messages: list[dict]) -> None:
    """Apply cloud-to-node messages in sequence after their data fetch succeeds."""
    for message in messages:
        if message.get("message_type") == "reference.refresh":
            async with SessionLocal() as db:
                incomplete = await db.scalar(select(LocalReplicationOutbox.id).where(
                    LocalReplicationOutbox.status != "acknowledged").limit(1))
                if incomplete:
                    # Do not advance the remote cursor past a deferred refresh.
                    return
            snapshot = await asyncio.to_thread(get_json, "/api/v1/edge/bootstrap")
            async with SessionLocal() as db:
                await refresh_reference_data(db, snapshot)
                state = await db.get(LocalReplicationState, "default", with_for_update=True)
                if not state:
                    state = LocalReplicationState(key="default")
                    db.add(state)
                state.last_remote_sequence = max(state.last_remote_sequence, int(message["delivery_sequence"]))
                await db.commit()
            continue
        if message.get("message_type") == "release.available":
            payload = message.get("payload")
            if not isinstance(payload, dict):
                raise ValueError("cloud release payload is malformed")
            await asyncio.to_thread(stage_release, payload)
            await asyncio.to_thread(post_json, "/api/v1/edge/releases/acknowledge", {
                "release_id": payload["release_id"], "status": "staged",
            })
            async with SessionLocal() as db:
                state = await db.get(LocalReplicationState, "default", with_for_update=True)
                if not state:
                    state = LocalReplicationState(key="default")
                    db.add(state)
                state.last_remote_sequence = max(state.last_remote_sequence, int(message["delivery_sequence"]))
                await db.commit()
            logger.info("staged release %s for local approval", payload["version"])
            continue
        else:
            raise ValueError(f"unsupported cloud message type: {message.get('message_type')}")


def post_json(path: str, payload: dict) -> dict:
    require_secure_transport()
    request = urllib.request.Request(
        f"{settings.edge_cloud_url.rstrip('/')}{path}",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "X-Store-Node-ID": settings.edge_node_id,
            "X-Store-Node-Secret": settings.edge_node_secret,
            # Free ngrok endpoints interject a browser-warning page unless
            # this header is present; harmless for every other target.
            "ngrok-skip-browser-warning": "1",
        },
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=20) as response:
        return json.loads(response.read().decode("utf-8"))


def get_json(path: str) -> dict:
    require_secure_transport()
    request = urllib.request.Request(
        f"{settings.edge_cloud_url.rstrip('/')}{path}",
        headers={"X-Store-Node-ID": settings.edge_node_id,
                 "X-Store-Node-Secret": settings.edge_node_secret,
                 "ngrok-skip-browser-warning": "1"},
        method="GET",
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.loads(response.read().decode("utf-8"))


async def bootstrap_if_needed() -> bool:
    async with SessionLocal() as db:
        if await db.scalar(select(Tenant.id).limit(1)):
            return False
    snapshot = await asyncio.to_thread(get_json, "/api/v1/edge/bootstrap")
    async with SessionLocal() as db:
        await apply_bootstrap(db, snapshot)
        await db.commit()
    logger.info("store-node bootstrap completed for tenant %s", snapshot["tenant"]["id"])
    return True


async def bootstrap_complete() -> bool:
    async with SessionLocal() as db:
        return bool(await db.scalar(select(Tenant.id).limit(1)))


async def run_local_maintenance() -> None:
    """Store jobs continue even when the following cloud request cannot run."""
    from app.services.pos import close_due_cash_sessions
    from app.services.store import expire_loyalty_points_once
    async with SessionLocal() as db:
        await close_due_cash_sessions(db)
        await db.commit()
    async with SessionLocal() as db:
        await expire_loyalty_points_once(db)


async def _run_once() -> None:
    if not configured():
        raise RuntimeError("EDGE_CLOUD_URL, EDGE_NODE_ID, and EDGE_NODE_SECRET must be configured")
    await bootstrap_if_needed()
    await run_local_maintenance()
    try:
        await create_local_backup_if_due()
    except (OSError, ValueError, subprocess.SubprocessError):
        logger.exception("local backup could not be created")
        await record_backup_status(None, "The local database backup could not be created. Check disk space, permissions and pg_dump.")
    await acknowledge_applied_release_if_running()
    disk = shutil.disk_usage("/")
    healthy = await database_ready()
    pending_count, oldest_pending_seconds = await pending_metrics()
    report = {
        "app_version": settings.store_app_version, "database_ready": healthy,
        "bootstrap_complete": await bootstrap_complete(),
        "disk_free_bytes": disk.free, "pending_outbox_count": pending_count,
        "failed_outbox_count": await failed_metrics(),
        "oldest_pending_seconds": oldest_pending_seconds,
    }
    await asyncio.to_thread(post_json, "/api/v1/edge/heartbeat", report)
    await drain_local_queue()
    await record_cloud_status()
    await maybe_upload_backup()


_process_lock = asyncio.Lock()


async def run_once() -> None:
    if _process_lock.locked():
        return
    async with _process_lock:
        async with SessionLocal() as lease:
            postgres = lease.get_bind().dialect.name == "postgresql"
            locked = not postgres or await lease.scalar(text("SELECT pg_try_advisory_lock(173024, 2)"))
            if not locked:
                return
            try:
                await _run_once()
            finally:
                if postgres:
                    await lease.execute(text("SELECT pg_advisory_unlock(173024, 2)"))


async def run_forever() -> None:
    if not configured():
        logger.error("edge agent is not configured; refusing to start")
        return
    try:
        require_secure_transport()
    except RuntimeError as error:
        logger.error("%s", error)
        return
    while True:
        try:
            await run_once()
        except (OSError, urllib.error.URLError, urllib.error.HTTPError, ValueError):
            logger.exception("edge sync heartbeat/exchange failed")
            await record_cloud_status("cloud heartbeat or synchronization request failed")
        await asyncio.sleep(settings.edge_agent_interval_seconds)


def main() -> None:
    parser = argparse.ArgumentParser(description="Store node cloud sync agent")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.once:
        asyncio.run(run_once())
    else:
        asyncio.run(run_forever())


if __name__ == "__main__":
    main()
