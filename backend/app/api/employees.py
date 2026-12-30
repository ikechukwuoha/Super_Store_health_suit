"""Employee records and tenant-scoped staff access lifecycle."""

import uuid
from app.core.operation_time import business_now
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.authorization import authorize
from app.core.platform_roles import is_trusted_platform_role
from app.core.security import (
    CurrentActor,
    assert_branch_access,
    assert_user_administration_access,
    current_actor,
    hash_password,
)
from app.db.session import get_db
from app.models.organization import Branch, Employee
from app.models.rbac import MembershipPermission, Permission, Role
from app.models.sales import CashPoint, CashSession
from app.models.security import AuthSession
from app.models.user import TenantMembership, User
from app.schemas.employee import (
    EmployeeAccessCreate,
    EmployeeAccessUpdate,
    EmployeeCreate,
    EmployeePasswordReset,
    EmployeePermissionOverride,
    EmployeeUpdate,
)
from app.services.audit import audit
from app.services.employee import create_employee, update_employee
from app.services.rbac import validate_condition_tree

router = APIRouter(prefix="/employees", tags=["employees"])


def _effective_branch_scope(employee: Employee) -> list[str]:
    """Use the employee's primary branch as the only branch restriction."""
    return [str(employee.branch_id)] if employee.branch_id else []


def serialize(employee: Employee) -> dict[str, Any]:
    """Compatibility representation for inventory and operational consumers."""
    return {
        "id": str(employee.id),
        "tenant_id": str(employee.tenant_id),
        "user_id": str(employee.user_id) if employee.user_id else None,
        "employee_number": employee.employee_number,
        "branch_id": str(employee.branch_id) if employee.branch_id else None,
        "supervisor_id": str(employee.supervisor_id) if employee.supervisor_id else None,
        "name": employee.name,
        "email": employee.email,
        "phone": employee.phone,
        "role": employee.role,
        "job_title": employee.job_title,
        "department": employee.department,
        "hire_date": employee.hire_date.isoformat() if employee.hire_date else None,
        "employment_status": employee.employment_status,
        "active": employee.active,
    }


async def _validate_branch_ids(
    db: AsyncSession, actor: CurrentActor, branch_ids: list[str]
) -> list[str]:
    normalized: list[uuid.UUID] = []
    for value in branch_ids:
        try:
            branch_id = uuid.UUID(str(value))
        except (TypeError, ValueError) as error:
            raise HTTPException(422, "invalid branch scope") from error
        if branch_id not in normalized:
            assert_branch_access(actor, branch_id)
            normalized.append(branch_id)
    if not normalized:
        return []
    available = (
        await db.scalars(
            select(Branch.id).where(
                Branch.tenant_id == actor.tenant_id,
                Branch.active.is_(True),
                Branch.id.in_(normalized),
            )
        )
    ).all()
    if set(available) != set(normalized):
        raise HTTPException(422, "one or more selected branches are not available")
    return [str(value) for value in normalized]


async def _resolve_role(
    db: AsyncSession, actor: CurrentActor, role_name: str | None, role_id: str | None
) -> Role:
    role: Role | None = None
    if role_id:
        try:
            role = await db.get(Role, uuid.UUID(role_id))
        except ValueError as error:
            raise HTTPException(422, "invalid role") from error
        if not role or role.tenant_id not in {None, actor.tenant_id}:
            raise HTTPException(404, "role not found")
    elif role_name:
        role = await db.scalar(
            select(Role).where(Role.tenant_id == actor.tenant_id, Role.name == role_name)
        )
        if not role:
            role = await db.scalar(
                select(Role).where(Role.tenant_id.is_(None), Role.name == role_name)
            )
    if not role:
        raise HTTPException(404, "role not found")
    if (
        role.name.startswith("platform_")
        and not (actor.is_platform_super_admin and is_trusted_platform_role(role))
    ):
        # Any platform-named role (global or a tenant-local look-alike) is
        # off-limits to non-platform grantors; granting the true global one
        # requires platform privilege.
        raise HTTPException(403, "platform roles cannot be assigned to company staff")
    if role.name == "owner" and actor.role != "owner" and not actor.is_platform_administrator:
        raise HTTPException(403, "only an owner can grant owner access")
    return role


async def _employee_or_404(
    db: AsyncSession, actor: CurrentActor, employee_id: uuid.UUID, *, lock: bool = False
) -> Employee:
    statement = select(Employee).where(
        Employee.id == employee_id, Employee.tenant_id == actor.tenant_id
    )
    if actor.branch_ids:
        statement = statement.where(Employee.branch_id.in_(actor.branch_ids))
    if lock:
        statement = statement.with_for_update()
    employee = await db.scalar(statement)
    if not employee:
        raise HTTPException(404, "employee not found")
    return employee


async def _membership_for_employee(db: AsyncSession, employee: Employee) -> TenantMembership | None:
    if not employee.user_id:
        return None
    return await db.scalar(
        select(TenantMembership).where(
            TenantMembership.tenant_id == employee.tenant_id,
            TenantMembership.user_id == employee.user_id,
        )
    )


def _serialize_permission_override(
    assignment: MembershipPermission, permission: Permission
) -> dict[str, Any]:
    return {
        "permission_code": permission.code,
        "description": permission.description,
        "effect": assignment.effect,
        "conditions": assignment.conditions or {},
        "expires_at": assignment.expires_at.isoformat() if assignment.expires_at else None,
        "granted_by_user_id": str(assignment.granted_by_user_id)
        if assignment.granted_by_user_id
        else None,
    }


async def _open_cash_session(db: AsyncSession, employee: Employee) -> CashSession | None:
    conditions = [CashSession.employee_id == employee.id]
    if employee.user_id:
        conditions.append(CashSession.operator_id == employee.user_id)
    return await db.scalar(
        select(CashSession)
        .where(
            CashSession.tenant_id == employee.tenant_id,
            CashSession.status == "open",
            or_(*conditions),
        )
        .order_by(CashSession.created_at.desc())
        .limit(1)
    )


async def _require_no_open_cash_session(db: AsyncSession, employee: Employee) -> None:
    session = await _open_cash_session(db, employee)
    if session:
        raise HTTPException(
            409,
            f"close cash session {session.session_number} before suspending or disabling "
            "this staff account",
        )


async def _ensure_active_owner_remains(
    db: AsyncSession, membership: TenantMembership, enabled: bool, role_name: str
) -> None:
    if membership.role != "owner" or (enabled and role_name == "owner"):
        return
    owners = await db.scalar(
        select(func.count(TenantMembership.id)).where(
            TenantMembership.tenant_id == membership.tenant_id,
            TenantMembership.role == "owner",
            TenantMembership.active.is_(True),
        )
    )
    if int(owners or 0) <= 1:
        raise HTTPException(409, "the company must retain at least one active owner")


async def _revoke_active_sessions(
    db: AsyncSession, user_id: uuid.UUID, tenant_id: uuid.UUID
) -> int:
    records = (
        await db.scalars(
            select(AuthSession).where(
                AuthSession.user_id == user_id,
                AuthSession.tenant_id == tenant_id,
                AuthSession.revoked_at.is_(None),
            )
        )
    ).all()
    now = datetime.now(timezone.utc)
    for record in records:
        record.revoked_at = now
    return len(records)


async def _grant_login(
    db: AsyncSession, actor: CurrentActor, employee: Employee, access: EmployeeAccessCreate
) -> tuple[User, TenantMembership]:
    if employee.user_id:
        raise HTTPException(409, "this employee already has a user account")
    if not employee.active:
        raise HTTPException(409, "reactivate this employee before granting system access")
    role = await _resolve_role(db, actor, access.role, access.role_id)
    # branch_ids remains accepted for compatibility, but cannot override the
    # employee profile's primary-branch visibility policy.
    branch_ids = _effective_branch_scope(employee)
    user = await db.scalar(select(User).where(User.email == employee.email.lower()))
    if user:
        existing = await db.scalar(
            select(TenantMembership).where(
                TenantMembership.tenant_id == actor.tenant_id, TenantMembership.user_id == user.id
            )
        )
        if existing:
            raise HTTPException(409, "this user already belongs to the company")
    else:
        if not access.temporary_password:
            raise HTTPException(422, "a temporary password is required for a new user account")
        user = User(
            email=employee.email.lower(),
            full_name=employee.name,
            password_hash=hash_password(access.temporary_password),
            password_must_change=True,
        )
        db.add(user)
        await db.flush()
    membership = TenantMembership(
        tenant_id=actor.tenant_id,
        user_id=user.id,
        role=role.name,
        role_id=role.id,
        branch_ids=branch_ids,
        active=True,
    )
    db.add(membership)
    employee.user_id = user.id
    await db.flush()
    await audit(
        db,
        actor.tenant_id,
        "membership.created",
        "tenant_membership",
        str(membership.id),
        {
            "employee_id": str(employee.id),
            "user_id": str(user.id),
            "role": role.name,
            "branch_ids": branch_ids,
        },
        str(actor.user_id),
    )
    return user, membership


async def _directory_records(db: AsyncSession, actor: CurrentActor) -> list[dict[str, Any]]:
    statement = select(Employee).where(Employee.tenant_id == actor.tenant_id)
    if actor.branch_ids:
        statement = statement.where(Employee.branch_id.in_(actor.branch_ids))
    employees = (await db.scalars(statement.order_by(Employee.name))).all()
    user_ids = [employee.user_id for employee in employees if employee.user_id]
    branch_ids = [employee.branch_id for employee in employees if employee.branch_id]
    branches = (
        (await db.scalars(select(Branch).where(Branch.id.in_(branch_ids)))).all()
        if branch_ids
        else []
    )
    users = (await db.scalars(select(User).where(User.id.in_(user_ids)))).all() if user_ids else []
    memberships = (
        (
            await db.scalars(
                select(TenantMembership).where(
                    TenantMembership.tenant_id == actor.tenant_id,
                    TenantMembership.user_id.in_(user_ids),
                )
            )
        ).all()
        if user_ids
        else []
    )
    users_by_id = {user.id: user for user in users}
    memberships_by_user = {membership.user_id: membership for membership in memberships}
    branches_by_id = {branch.id: branch for branch in branches}
    employees_by_id = {employee.id: employee for employee in employees}

    last_login: dict[uuid.UUID, datetime] = {}
    if user_ids:
        rows = await db.execute(
            select(AuthSession.user_id, func.max(AuthSession.created_at))
            .where(AuthSession.tenant_id == actor.tenant_id, AuthSession.user_id.in_(user_ids))
            .group_by(AuthSession.user_id)
        )
        last_login = {user_id: created_at for user_id, created_at in rows.all()}
    sessions_by_user: dict[uuid.UUID, tuple[CashSession, CashPoint | None]] = {}
    if user_ids:
        rows = (
            await db.execute(
                select(CashSession, CashPoint)
                .outerjoin(CashPoint, CashPoint.id == CashSession.cash_point_id)
                .where(
                    CashSession.tenant_id == actor.tenant_id,
                    CashSession.status == "open",
                    CashSession.operator_id.in_(user_ids),
                )
                .order_by(CashSession.created_at.desc())
            )
        ).all()
        for session, point in rows:
            if session.operator_id and session.operator_id not in sessions_by_user:
                sessions_by_user[session.operator_id] = (session, point)

    records: list[dict[str, Any]] = []
    for employee in employees:
        user = users_by_id.get(employee.user_id) if employee.user_id else None
        membership = memberships_by_user.get(employee.user_id) if employee.user_id else None
        branch = branches_by_id.get(employee.branch_id) if employee.branch_id else None
        supervisor = employees_by_id.get(employee.supervisor_id) if employee.supervisor_id else None
        session_data = sessions_by_user.get(employee.user_id) if employee.user_id else None
        session, point = session_data if session_data else (None, None)
        access_enabled = bool(membership and membership.active and employee.active)
        access_status = (
            "no_login"
            if not employee.user_id
            else (
                "suspended"
                if not access_enabled
                else (
                    "password_change_required" if user and user.password_must_change else "active"
                )
            )
        )
        records.append(
            {
                **serialize(employee),
                "branch_name": branch.name if branch else None,
                "supervisor_name": supervisor.name if supervisor else None,
                "access": {
                    "has_login": bool(employee.user_id and membership),
                    "enabled": access_enabled,
                    "status": access_status,
                    "role": membership.role if membership else None,
                    "role_id": str(membership.role_id)
                    if membership and membership.role_id
                    else None,
                    "branch_ids": _effective_branch_scope(employee) if membership else [],
                    "password_must_change": bool(user and user.password_must_change),
                    "mfa_enabled": bool(user and user.mfa_enabled),
                    "last_login_at": last_login.get(employee.user_id).isoformat()
                    if employee.user_id and last_login.get(employee.user_id)
                    else None,
                    "open_cash_session": {
                        "id": str(session.id),
                        "number": session.session_number,
                        "cash_point_number": point.number if point else None,
                        "branch_id": str(session.branch_id),
                    }
                    if session
                    else None,
                },
            }
        )
    return records


@router.get("")
async def list_employees(
    branch_id: uuid.UUID | None = Query(default=None),
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "employees.read")
    if branch_id:
        assert_branch_access(actor, branch_id)
    query = select(Employee).where(Employee.tenant_id == actor.tenant_id)
    if actor.branch_ids:
        query = query.where(Employee.branch_id.in_(actor.branch_ids))
    if branch_id:
        query = query.where(Employee.branch_id == branch_id)
    return [serialize(item) for item in (await db.scalars(query.order_by(Employee.name))).all()]


@router.get("/directory")
async def staff_directory(
    actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)
):
    """Unified employment and account view used by People & Access."""
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "employees.read")
    await authorize(db, actor, "users.read")
    return await _directory_records(db, actor)


@router.get("/access-roles")
async def list_access_roles(
    actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)
):
    """Roles that may be selected while granting or changing staff access."""
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "users.manage")
    roles = (
        await db.scalars(
            select(Role)
            .where((Role.tenant_id == actor.tenant_id) | (Role.tenant_id.is_(None)))
            .order_by(Role.name)
        )
    ).all()
    return [
        {
            "id": str(role.id),
            "name": role.name,
            "description": role.description,
            "is_system": role.is_system,
            "is_global": role.is_global,
        }
        for role in roles
        if actor.is_platform_super_admin or not role.name.startswith("platform_")
    ]


@router.get("/access-permissions")
async def list_access_permissions(
    actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)
):
    """Permission catalogue for administrator-managed roles and user overrides."""
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "users.manage")
    permissions = (await db.scalars(select(Permission).order_by(Permission.code))).all()
    return [
        {
            "code": permission.code,
            "description": permission.description,
            "module": permission.module,
        }
        for permission in permissions
    ]


@router.post("")
async def add_employee(
    data: EmployeeCreate,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "employees.manage", request=data.model_dump(mode="json"))
    if data.create_login:
        await authorize(db, actor, "users.manage")
    if data.branch_id:
        assert_branch_access(actor, data.branch_id)
    try:
        employee = await create_employee(
            db,
            actor.tenant_id,
            data.model_dump(
                exclude={
                    "create_login",
                    "temporary_password",
                    "access_role",
                    "access_role_id",
                    "branch_ids",
                }
            ),
            str(actor.user_id),
        )
    except ValueError as error:
        raise HTTPException(409, str(error)) from error
    if data.create_login:
        await _grant_login(
            db,
            actor,
            employee,
            EmployeeAccessCreate(
                role=data.access_role,
                role_id=data.access_role_id,
                branch_ids=data.branch_ids,
                temporary_password=data.temporary_password,
            ),
        )
    await db.commit()
    await db.refresh(employee)
    return serialize(employee)


@router.get("/{employee_id}")
async def get_employee(
    employee_id: uuid.UUID,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "employees.read")
    await authorize(db, actor, "users.read")
    records = await _directory_records(db, actor)
    record = next((item for item in records if item["id"] == str(employee_id)), None)
    if not record:
        raise HTTPException(404, "employee not found")
    return record


@router.put("/{employee_id}")
async def edit_employee(
    employee_id: uuid.UUID,
    data: EmployeeUpdate,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "employees.manage")
    employee = await _employee_or_404(db, actor, employee_id, lock=True)
    payload = data.model_dump(exclude_unset=True)
    if not payload:
        raise HTTPException(422, "provide at least one employee field to update")
    if payload.get("branch_id"):
        assert_branch_access(actor, payload["branch_id"])
    requested_status = payload.get("employment_status")
    if requested_status is None and payload.get("active") is False:
        requested_status = "suspended"
    if employee.user_id and requested_status in {"suspended", "terminated"}:
        await authorize(db, actor, "users.manage")
        await _require_no_open_cash_session(db, employee)
        membership = await _membership_for_employee(db, employee)
        if membership:
            await _ensure_active_owner_remains(db, membership, False, membership.role)
            membership.active = False
            revoked = await _revoke_active_sessions(db, employee.user_id, actor.tenant_id)
            await audit(
                db,
                actor.tenant_id,
                "staff.access_suspended",
                "tenant_membership",
                str(membership.id),
                {
                    "employee_id": str(employee.id),
                    "employment_status": requested_status,
                    "revoked_sessions": revoked,
                },
                str(actor.user_id),
            )
    elif employee.user_id and requested_status == "active":
        await authorize(db, actor, "users.manage")
        membership = await _membership_for_employee(db, employee)
        if membership:
            membership.active = True
    if employee.user_id and "email" in payload and payload["email"] != employee.email:
        raise HTTPException(
            409, "change a signed-in user's email from the account-security workflow"
        )
    try:
        employee = await update_employee(db, actor.tenant_id, employee, payload, str(actor.user_id))
    except ValueError as error:
        raise HTTPException(400, str(error)) from error
    if employee.user_id and "branch_id" in payload:
        membership = await _membership_for_employee(db, employee)
        if membership:
            membership.branch_ids = _effective_branch_scope(employee)
    await db.commit()
    await db.refresh(employee)
    return serialize(employee)


@router.post("/{employee_id}/access")
async def grant_employee_access(
    employee_id: uuid.UUID,
    data: EmployeeAccessCreate,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "employees.manage")
    await authorize(db, actor, "users.manage")
    employee = await _employee_or_404(db, actor, employee_id, lock=True)
    user, membership = await _grant_login(db, actor, employee, data)
    await db.commit()
    return {
        "employee_id": str(employee.id),
        "user_id": str(user.id),
        "role": membership.role,
        "temporary_password_must_change": user.password_must_change,
    }


@router.patch("/{employee_id}/access")
async def update_employee_access(
    employee_id: uuid.UUID,
    data: EmployeeAccessUpdate,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "users.manage")
    employee = await _employee_or_404(db, actor, employee_id, lock=True)
    membership = await _membership_for_employee(db, employee)
    if not membership:
        raise HTTPException(404, "this employee does not have system access")
    if membership.role == "owner" and actor.role != "owner" and not actor.is_platform_administrator:
        raise HTTPException(403, "only an owner can change owner access")
    payload = data.model_dump(exclude_unset=True)
    if not payload:
        raise HTTPException(422, "provide at least one access field to update")
    role = (
        await _resolve_role(db, actor, payload.get("role", membership.role), payload.get("role_id"))
        if "role" in payload or "role_id" in payload
        else None
    )
    # The membership mirrors the profile for external consumers, while
    # current_actor enforces this same primary-branch policy on every request.
    branch_ids = _effective_branch_scope(employee)
    access_enabled = payload.get("access_enabled", membership.active)
    desired_role = role.name if role else membership.role
    if not access_enabled:
        await _require_no_open_cash_session(db, employee)
    await _ensure_active_owner_remains(db, membership, access_enabled, desired_role)
    before = {
        "role": membership.role,
        "role_id": str(membership.role_id) if membership.role_id else None,
        "branch_ids": membership.branch_ids or [],
        "active": membership.active,
    }
    if role:
        membership.role, membership.role_id = role.name, role.id
    membership.branch_ids = branch_ids
    membership.active = access_enabled
    if not access_enabled:
        if employee.employment_status != "terminated":
            employee.employment_status, employee.active = "suspended", False
        revoked = await _revoke_active_sessions(db, employee.user_id, actor.tenant_id)
    else:
        revoked = 0
        if employee.employment_status == "suspended":
            employee.employment_status, employee.active = "active", True
    await audit(
        db,
        actor.tenant_id,
        "staff.access_updated",
        "tenant_membership",
        str(membership.id),
        {
            "employee_id": str(employee.id),
            "role": membership.role,
            "branch_ids": membership.branch_ids or [],
            "active": membership.active,
            "revoked_sessions": revoked,
        },
        str(actor.user_id),
        before=before,
    )
    await db.commit()
    return {
        "employee_id": str(employee.id),
        "role": membership.role,
        "role_id": str(membership.role_id) if membership.role_id else None,
        "branch_ids": membership.branch_ids,
        "access_enabled": membership.active,
    }


@router.delete("/{employee_id}/access/role")
async def remove_employee_role(
    employee_id: uuid.UUID,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    """Remove the baseline role while preserving any direct user overrides."""
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "users.manage")
    employee = await _employee_or_404(db, actor, employee_id, lock=True)
    membership = await _membership_for_employee(db, employee)
    if not membership:
        raise HTTPException(404, "this employee does not have system access")
    if membership.role == "owner" and not actor.is_platform_administrator:
        raise HTTPException(403, "only a platform administrator can remove owner access")
    await _require_no_open_cash_session(db, employee)
    await _ensure_active_owner_remains(db, membership, membership.active, "no_access")
    before = {"role": membership.role, "role_id": str(membership.role_id) if membership.role_id else None}
    membership.role = "no_access"
    membership.role_id = None
    await audit(
        db,
        actor.tenant_id,
        "staff.role_removed",
        "tenant_membership",
        str(membership.id),
        {"employee_id": str(employee.id), "role": "no_access"},
        str(actor.user_id),
        before=before,
    )
    await db.commit()
    return {"employee_id": str(employee.id), "role": "no_access", "role_id": None}


@router.get("/{employee_id}/permission-overrides")
async def list_employee_permission_overrides(
    employee_id: uuid.UUID,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    """List direct user grants and denials, including expired records for review."""
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "users.manage")
    employee = await _employee_or_404(db, actor, employee_id)
    membership = await _membership_for_employee(db, employee)
    if not membership:
        raise HTTPException(404, "this employee does not have system access")
    rows = (await db.execute(select(MembershipPermission, Permission).join(
        Permission, Permission.id == MembershipPermission.permission_id
    ).where(MembershipPermission.membership_id == membership.id).order_by(Permission.code))).all()
    return [_serialize_permission_override(assignment, permission) for assignment, permission in rows]


@router.put("/{employee_id}/permission-overrides")
async def set_employee_permission_override(
    employee_id: uuid.UUID,
    data: EmployeePermissionOverride,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    """Grant or deny one permission directly to a user, optionally until a set time."""
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "users.manage")
    employee = await _employee_or_404(db, actor, employee_id, lock=True)
    membership = await _membership_for_employee(db, employee)
    if not membership:
        raise HTTPException(404, "this employee does not have system access")
    if membership.role == "owner" and not actor.is_platform_administrator:
        raise HTTPException(403, "only a platform administrator can change owner permissions")
    permission = await db.scalar(select(Permission).where(Permission.code == data.permission_code))
    if not permission:
        raise HTTPException(404, "permission not found")
    expires_at = data.expires_at
    if expires_at and expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=timezone.utc)
    if expires_at and expires_at <= business_now():
        raise HTTPException(422, "permission expiry must be in the future")
    try:
        if data.conditions:
            validate_condition_tree(data.conditions)
    except ValueError as error:
        raise HTTPException(422, str(error)) from error
    assignment = await db.scalar(select(MembershipPermission).where(
        MembershipPermission.membership_id == membership.id,
        MembershipPermission.permission_id == permission.id,
    ).with_for_update())
    before = _serialize_permission_override(assignment, permission) if assignment else None
    if assignment:
        assignment.effect = data.effect
        assignment.conditions = data.conditions
        assignment.expires_at = expires_at
        assignment.granted_by_user_id = actor.user_id
    else:
        assignment = MembershipPermission(
            membership_id=membership.id,
            permission_id=permission.id,
            effect=data.effect,
            conditions=data.conditions,
            expires_at=expires_at,
            granted_by_user_id=actor.user_id,
        )
        db.add(assignment)
    await db.flush()
    record = _serialize_permission_override(assignment, permission)
    await audit(
        db,
        actor.tenant_id,
        "staff.permission_override_set",
        "tenant_membership",
        str(membership.id),
        {"employee_id": str(employee.id), **record},
        str(actor.user_id),
        before=before,
    )
    await db.commit()
    return record


@router.delete("/{employee_id}/permission-overrides/{permission_code}")
async def revoke_employee_permission_override(
    employee_id: uuid.UUID,
    permission_code: str,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    """Revoke a direct user permission; the baseline role is left unchanged."""
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "users.manage")
    employee = await _employee_or_404(db, actor, employee_id, lock=True)
    membership = await _membership_for_employee(db, employee)
    if not membership:
        raise HTTPException(404, "this employee does not have system access")
    if membership.role == "owner" and not actor.is_platform_administrator:
        raise HTTPException(403, "only a platform administrator can change owner permissions")
    permission = await db.scalar(select(Permission).where(Permission.code == permission_code))
    if not permission:
        raise HTTPException(404, "permission not found")
    assignment = await db.scalar(select(MembershipPermission).where(
        MembershipPermission.membership_id == membership.id,
        MembershipPermission.permission_id == permission.id,
    ).with_for_update())
    if not assignment:
        raise HTTPException(404, "this user does not have a direct override for that permission")
    before = _serialize_permission_override(assignment, permission)
    await db.delete(assignment)
    await audit(
        db,
        actor.tenant_id,
        "staff.permission_override_revoked",
        "tenant_membership",
        str(membership.id),
        {"employee_id": str(employee.id), "permission_code": permission.code},
        str(actor.user_id),
        before=before,
    )
    await db.commit()
    return {"employee_id": str(employee.id), "permission_code": permission.code, "revoked": True}


@router.post("/{employee_id}/access/reset-password")
async def reset_employee_password(
    employee_id: uuid.UUID,
    data: EmployeePasswordReset,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "users.manage")
    employee = await _employee_or_404(db, actor, employee_id, lock=True)
    membership = await _membership_for_employee(db, employee)
    user = await db.get(User, employee.user_id) if employee.user_id else None
    if not membership or not user:
        raise HTTPException(404, "this employee does not have system access")
    user.password_hash = hash_password(data.temporary_password)
    user.password_must_change = True
    revoked = await _revoke_active_sessions(db, user.id, actor.tenant_id)
    await audit(
        db,
        actor.tenant_id,
        "staff.password_reset",
        "user",
        str(user.id),
        {
            "employee_id": str(employee.id),
            "revoked_sessions": revoked,
            "password_change_required": True,
        },
        str(actor.user_id),
    )
    await db.commit()
    return {
        "employee_id": str(employee.id),
        "password_change_required": True,
        "revoked_sessions": revoked,
    }


@router.post("/{employee_id}/access/revoke-sessions")
async def revoke_employee_sessions(
    employee_id: uuid.UUID,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "users.manage")
    employee = await _employee_or_404(db, actor, employee_id, lock=True)
    membership = await _membership_for_employee(db, employee)
    if not membership or not employee.user_id:
        raise HTTPException(404, "this employee does not have system access")
    revoked = await _revoke_active_sessions(db, employee.user_id, actor.tenant_id)
    await audit(
        db,
        actor.tenant_id,
        "staff.sessions_revoked",
        "user",
        str(employee.user_id),
        {
            "employee_id": str(employee.id),
            "revoked_sessions": revoked,
        },
        str(actor.user_id),
    )
    await db.commit()
    return {"employee_id": str(employee.id), "revoked_sessions": revoked}
