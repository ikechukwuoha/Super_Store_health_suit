"""Private backup storage for a self-hosted StoreHub server."""
import hashlib
import os
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi import HTTPException, Request
import jwt
from jwt import InvalidTokenError

from app.core.config import settings


def backup_path(object_key: str) -> Path:
    from app.services.backup_files import private_backup_directory
    root = private_backup_directory(settings.edge_backup_storage_path)
    target = (root / object_key).resolve()
    if target == root or not target.is_relative_to(root):
        raise HTTPException(400, "invalid backup object key")
    return target


def upload_authorization(node, object_key, sha256, size_bytes):
    if size_bytes > settings.edge_backup_max_bytes:
        raise HTTPException(413, "backup exceeds the server's configured storage limit")
    claims = {"iss": settings.jwt_issuer, "aud": "storehub-backup-upload", "sub": str(node.id),
              "tenant_id": str(node.tenant_id), "object_key": object_key,
              "sha256": sha256, "size_bytes": size_bytes,
              "exp": datetime.now(timezone.utc) + timedelta(seconds=settings.edge_backup_upload_url_ttl_seconds)}
    token = jwt.encode(claims, settings.jwt_secret, algorithm=settings.jwt_algorithm)
    return {"object_key": object_key, "provider": "local",
            "upload_path": "/api/v1/edge/backups/local-upload",
            "required_headers": {"Content-Type": "application/octet-stream", "Authorization": "Bearer " + token}}


async def receive_backup(request: Request):
    raw = request.headers.get("authorization", "")
    if not raw.startswith("Bearer "):
        raise HTTPException(401, "backup upload authorization required")
    try:
        claims = jwt.decode(raw[7:], settings.jwt_secret, algorithms=[settings.jwt_algorithm],
                            issuer=settings.jwt_issuer, audience="storehub-backup-upload")
        node_id, tenant_id = uuid.UUID(claims["sub"]), uuid.UUID(claims["tenant_id"])
        expected_size = int(claims["size_bytes"])
        object_key = claims["object_key"]
        prefix = f"{settings.edge_backup_s3_prefix.strip('/') or 'store-node-backups'}/{tenant_id}/{node_id}/"
        if not object_key.startswith(prefix) or expected_size <= 0 or expected_size > settings.edge_backup_max_bytes:
            raise ValueError("invalid backup upload scope")
    except (InvalidTokenError, KeyError, TypeError, ValueError) as error:
        raise HTTPException(401, "invalid or expired backup upload authorization") from error
    target = backup_path(object_key)
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.parent / (".upload-" + uuid.uuid4().hex)
    total, digest = 0, hashlib.sha256()
    try:
        with temporary.open("xb") as output:
            async for chunk in request.stream():
                total += len(chunk)
                if total > expected_size:
                    raise HTTPException(413, "backup exceeds its authorized size")
                digest.update(chunk)
                output.write(chunk)
            output.flush()
            os.fsync(output.fileno())
        if total != expected_size or digest.hexdigest() != claims["sha256"]:
            raise HTTPException(409, "backup checksum or size does not match")
        os.replace(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)
    return {"status": "uploaded", "object_key": object_key}


def verify_stored_backup(node, manifest):
    prefix = f"{settings.edge_backup_s3_prefix.strip('/') or 'store-node-backups'}/{node.tenant_id}/{node.id}/"
    if not manifest.object_key.startswith(prefix):
        raise HTTPException(400, "backup object key is outside this store node")
    path = backup_path(manifest.object_key)
    if not path.is_file() or path.stat().st_size != manifest.size_bytes:
        raise HTTPException(409, "backup file is missing or has an unexpected size")
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    if digest.hexdigest() != manifest.sha256.lower():
        raise HTTPException(409, "stored backup checksum does not match")

