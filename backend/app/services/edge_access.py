"""Complete tenant access policies in store reference snapshots."""
import uuid
from datetime import datetime

from sqlalchemy import delete, select

from app.models.rbac import MembershipPermission, Permission, Role, RolePermission
from app.models.user import TenantMembership


async def access_snapshot(db, tenant_id):
    roles = (await db.scalars(select(Role).where(
        (Role.tenant_id == tenant_id) | (Role.tenant_id.is_(None) & ~Role.name.startswith("platform_"))))).all()
    permissions = {row.id: row.code for row in (await db.scalars(select(Permission))).all()}
    result = []
    for role in roles:
        policies = (await db.scalars(select(RolePermission).where(RolePermission.role_id == role.id))).all()
        result.append({"id": str(role.id), "name": role.name, "description": role.description,
                       "is_system": role.is_system, "is_global": role.is_global, "attributes": role.attributes or {},
                       "permissions": [{"code": permissions[row.permission_id], "effect": row.effect,
                                        "conditions": row.conditions or {}} for row in policies
                                       if row.permission_id in permissions]})
    memberships = (await db.scalars(select(TenantMembership).where(TenantMembership.tenant_id == tenant_id))).all()
    overrides = []
    for member in memberships:
        policies = (await db.scalars(select(MembershipPermission).where(MembershipPermission.membership_id == member.id))).all()
        overrides.append({"user_id": str(member.user_id), "active": member.active,
                          "role_id": str(member.role_id) if member.role_id else None,
                          "permissions": [{"code": permissions[row.permission_id], "effect": row.effect,
                                           "conditions": row.conditions or {},
                                           "expires_at": row.expires_at.isoformat() if row.expires_at else None}
                                          for row in policies if row.permission_id in permissions]})
    return {"roles": result, "memberships": overrides}


async def apply_access_snapshot(db, tenant_id, snapshot):
    """Use server policy contents; never invent grants for custom role names."""
    permission_by_code = {row.code: row for row in (await db.scalars(select(Permission))).all()}
    roles = {(row.tenant_id is None, row.name): row for row in (await db.scalars(select(Role).where(
        (Role.tenant_id == tenant_id) | (Role.tenant_id.is_(None) & ~Role.name.startswith("platform_"))))).all()}
    cloud_roles = {}
    for item in snapshot.get("roles", []):
        if item["name"].startswith("platform_"):
            raise ValueError("platform roles cannot be installed as tenant roles")
        role_key = (bool(item.get("is_global")), item["name"])
        role = roles.get(role_key)
        if role is None:
            role = Role(id=uuid.UUID(item["id"]), tenant_id=None if item.get("is_global") else tenant_id, name=item["name"])
            db.add(role)
            await db.flush()
            roles[role_key] = role
        cloud_roles[item["id"]] = role
        role.description = item.get("description", "")
        role.attributes = item.get("attributes", {})
        role.is_system = item.get("is_system", False)
        role.is_global = item.get("is_global", False)
        await db.execute(delete(RolePermission).where(RolePermission.role_id == role.id))
        for policy in item.get("permissions", []):
            permission = permission_by_code.get(policy["code"])
            if permission is None:
                raise ValueError("Hub version lacks permission " + policy["code"])
            db.add(RolePermission(role_id=role.id, permission_id=permission.id,
                                  effect=policy["effect"], conditions=policy.get("conditions", {})))
    for item in snapshot.get("memberships", []):
        member = await db.scalar(select(TenantMembership).where(
            TenantMembership.tenant_id == tenant_id, TenantMembership.user_id == uuid.UUID(item["user_id"])))
        if not member:
            continue
        role = cloud_roles.get(item.get("role_id")) or roles.get((False, member.role)) or roles.get((True, member.role))
        if role:
            member.role_id = role.id
        member.active = item.get("active", True)
        await db.execute(delete(MembershipPermission).where(MembershipPermission.membership_id == member.id))
        for policy in item.get("permissions", []):
            permission = permission_by_code.get(policy["code"])
            if permission is None:
                raise ValueError("Hub version lacks permission " + policy["code"])
            expires = policy.get("expires_at")
            db.add(MembershipPermission(membership_id=member.id, permission_id=permission.id,
                                        effect=policy["effect"], conditions=policy.get("conditions", {}),
                                        expires_at=datetime.fromisoformat(expires) if expires else None))
    await db.flush()

