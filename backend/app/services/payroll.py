"""Nigerian payroll, statutory remittance, and employee-loan posting service."""

from app.core.operation_time import business_now
import calendar
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from typing import Any

from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.accounting import Account, FiscalPeriod, JournalEntry, JournalLine
from app.models.organization import Employee
from app.models.payroll import (
    EmployeeCompensation,
    EmployeeLoan,
    EmployeeLoanInstallment,
    NigerianPayrollPolicy,
    PayrollRemittance,
    PayrollRun,
    PayrollRunLine,
)
from app.services.audit import audit
from app.services.common import account, money, tenant_today


SYSTEM_ACCOUNTS = {
    "employee_loans": ("1300", "Employee loans receivable", "asset"),
    "salary_payable": ("2300", "Net salary payable", "liability"),
    "paye_payable": ("2100", "PAYE payable", "liability"),
    "pension_payable": ("2110", "Pension contributions payable", "liability"),
    "nhf_payable": ("2120", "NHF contributions payable", "liability"),
    "nsitf_payable": ("2121", "NSITF contributions payable", "liability"),
    "salary_expense": ("5200", "Salaries and wages", "expense"),
    "pension_expense": ("5210", "Employer pension expense", "expense"),
    "nsitf_expense": ("5220", "Employees compensation expense", "expense"),
    "loan_interest_income": ("4200", "Employee loan interest income", "income"),
}


def _decimal(value: Any) -> Decimal:
    return Decimal(str(value or 0))


def _add_months(value: date, months: int) -> date:
    total_month = value.month - 1 + months
    year, month = value.year + total_month // 12, total_month % 12 + 1
    return date(year, month, min(value.day, calendar.monthrange(year, month)[1]))


async def _system_account(db: AsyncSession, tenant_id: uuid.UUID, key: str) -> Account:
    code, name, kind = SYSTEM_ACCOUNTS[key]
    return await account(db, tenant_id, code, name, kind, is_system=True, allow_manual_posting=False)


async def _asset_account(db: AsyncSession, tenant_id: uuid.UUID, account_id: uuid.UUID) -> Account:
    record = await db.scalar(select(Account).where(
        Account.id == account_id, Account.tenant_id == tenant_id, Account.active.is_(True)))
    if not record or record.account_type != "asset":
        raise ValueError("select an active asset account for this payment")
    return record


async def _new_journal(db: AsyncSession, tenant_id: uuid.UUID, *, reference_type: str,
                       reference_id: uuid.UUID, description: str, entry_date: date,
                       created_by_user_id: uuid.UUID | None) -> JournalEntry:
    period = await db.scalar(select(FiscalPeriod).where(
        FiscalPeriod.tenant_id == tenant_id, FiscalPeriod.status == "open",
        FiscalPeriod.starts_on <= entry_date, FiscalPeriod.ends_on >= entry_date).limit(1))
    if not period:
        raise ValueError("create an open fiscal period covering the payroll transaction date")
    journal = JournalEntry(
        tenant_id=tenant_id, reference_type=reference_type, reference_id=reference_id,
        description=description, entry_date=entry_date, posted=True,
        posted_at=business_now(), approval_status="approved",
        created_by_user_id=created_by_user_id, approved_by=created_by_user_id, period_id=period.id,
    )
    db.add(journal)
    await db.flush()
    return journal


def _append_line(db: AsyncSession, journal: JournalEntry, account_id: uuid.UUID,
                 debit: Decimal = Decimal("0"), credit: Decimal = Decimal("0")) -> None:
    debit, credit = money(debit), money(credit)
    if not debit and not credit:
        return
    if bool(debit) == bool(credit):
        raise ValueError("each journal line must be a debit or a credit")
    db.add(JournalLine(journal_entry_id=journal.id, account_id=account_id, debit=debit, credit=credit))


async def _policy_for(db: AsyncSession, tenant_id: uuid.UUID, on_date: date) -> NigerianPayrollPolicy:
    policy = await db.scalar(select(NigerianPayrollPolicy).where(
        NigerianPayrollPolicy.tenant_id == tenant_id,
        NigerianPayrollPolicy.active.is_(True),
        NigerianPayrollPolicy.effective_from <= on_date,
        or_(NigerianPayrollPolicy.effective_to.is_(None), NigerianPayrollPolicy.effective_to >= on_date),
    ).order_by(NigerianPayrollPolicy.effective_from.desc()).limit(1))
    if not policy:
        raise ValueError("create an active Nigerian payroll policy for this payroll period")
    return policy


async def create_policy(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any]) -> NigerianPayrollPolicy:
    effective_from = payload["effective_from"]
    effective_from = date.fromisoformat(effective_from) if isinstance(effective_from, str) else effective_from
    effective_to = payload.get("effective_to")
    effective_to = date.fromisoformat(effective_to) if isinstance(effective_to, str) else effective_to
    overlapping = await db.scalar(select(NigerianPayrollPolicy.id).where(
        NigerianPayrollPolicy.tenant_id == tenant_id,
        NigerianPayrollPolicy.active.is_(True),
        NigerianPayrollPolicy.effective_from <= (effective_to or date.max),
        or_(NigerianPayrollPolicy.effective_to.is_(None), NigerianPayrollPolicy.effective_to >= effective_from),
    ).limit(1))
    if overlapping:
        raise ValueError("an active Nigerian payroll policy already covers this date range")
    record = NigerianPayrollPolicy(tenant_id=tenant_id, **{
        **payload, "effective_from": effective_from, "effective_to": effective_to,
        "currency": "NGN",
    })
    db.add(record)
    await db.flush()
    return record


async def upsert_compensation(db: AsyncSession, tenant_id: uuid.UUID,
                              payload: dict[str, Any]) -> EmployeeCompensation:
    employee_id = uuid.UUID(str(payload["employee_id"]))
    employee = await db.scalar(select(Employee).where(
        Employee.id == employee_id, Employee.tenant_id == tenant_id))
    if not employee:
        raise ValueError("employee is not available")
    effective_from = payload["effective_from"]
    effective_from = date.fromisoformat(effective_from) if isinstance(effective_from, str) else effective_from
    effective_to = payload.get("effective_to")
    effective_to = date.fromisoformat(effective_to) if isinstance(effective_to, str) else effective_to
    overlap = await db.scalar(select(EmployeeCompensation.id).where(
        EmployeeCompensation.tenant_id == tenant_id,
        EmployeeCompensation.employee_id == employee_id,
        EmployeeCompensation.active.is_(True),
        EmployeeCompensation.effective_from <= (effective_to or date.max),
        or_(EmployeeCompensation.effective_to.is_(None), EmployeeCompensation.effective_to >= effective_from),
    ).limit(1))
    if overlap:
        raise ValueError("an active compensation record already covers this employee and date range")
    record = EmployeeCompensation(tenant_id=tenant_id, **{
        **payload, "employee_id": employee_id, "effective_from": effective_from, "effective_to": effective_to,
    })
    db.add(record)
    await db.flush()
    return record


def _monthly_loan_payment(principal: Decimal, annual_rate: Decimal, term_months: int) -> Decimal:
    monthly_rate = annual_rate / Decimal("12")
    if not monthly_rate:
        return money(principal / Decimal(term_months))
    multiplier = (Decimal("1") + monthly_rate) ** term_months
    return money(principal * monthly_rate * multiplier / (multiplier - Decimal("1")))


async def create_employee_loan(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any]) -> EmployeeLoan:
    employee_id = uuid.UUID(str(payload["employee_id"]))
    employee = await db.scalar(select(Employee).where(
        Employee.id == employee_id, Employee.tenant_id == tenant_id, Employee.active.is_(True)))
    if not employee:
        raise ValueError("active employee is required for an employee loan")
    principal, annual_rate = money(payload["principal"]), _decimal(payload.get("annual_interest_rate"))
    term_months = int(payload["term_months"])
    first_repayment = payload["first_repayment_on"]
    first_repayment = date.fromisoformat(first_repayment) if isinstance(first_repayment, str) else first_repayment
    installment = _monthly_loan_payment(principal, annual_rate, term_months)
    loan = EmployeeLoan(
        tenant_id=tenant_id, employee_id=employee_id,
        loan_number=f"EL-{uuid.uuid4().hex[:10].upper()}", purpose=payload["purpose"].strip(),
        principal=principal, annual_interest_rate=annual_rate, first_repayment_on=first_repayment,
        term_months=term_months, installment_amount=installment,
        outstanding_principal=principal, status="draft",
    )
    db.add(loan)
    await db.flush()
    outstanding = principal
    monthly_rate = annual_rate / Decimal("12")
    for index in range(1, term_months + 1):
        interest = money(outstanding * monthly_rate)
        scheduled = installment if index < term_months else money(outstanding + interest)
        principal_part = money(scheduled - interest)
        if principal_part > outstanding:
            principal_part, scheduled = outstanding, money(outstanding + interest)
        db.add(EmployeeLoanInstallment(
            loan_id=loan.id, installment_number=index, due_on=_add_months(first_repayment, index - 1),
            opening_principal=outstanding, principal_amount=principal_part,
            interest_amount=interest, total_amount=scheduled,
        ))
        outstanding = money(outstanding - principal_part)
    await db.flush()
    return loan


async def issue_employee_loan(db: AsyncSession, tenant_id: uuid.UUID, loan_id: uuid.UUID,
                              payload: dict[str, Any], approver_id: uuid.UUID) -> EmployeeLoan:
    loan = await db.scalar(select(EmployeeLoan).where(
        EmployeeLoan.id == loan_id, EmployeeLoan.tenant_id == tenant_id).with_for_update())
    if not loan or loan.status != "draft":
        raise ValueError("employee loan is not awaiting approval and issue")
    issued_on = payload["issued_on"]
    issued_on = date.fromisoformat(issued_on) if isinstance(issued_on, str) else issued_on
    source = await _asset_account(db, tenant_id, uuid.UUID(str(payload["disbursement_account_id"])))
    receivable = await _system_account(db, tenant_id, "employee_loans")
    journal = await _new_journal(
        db, tenant_id, reference_type="employee_loan_issue", reference_id=loan.id,
        description=f"Employee loan {loan.loan_number}: {payload['reference']}", entry_date=issued_on,
        created_by_user_id=approver_id,
    )
    _append_line(db, journal, receivable.id, debit=loan.principal)
    _append_line(db, journal, source.id, credit=loan.principal)
    loan.status, loan.issued_on = "active", issued_on
    loan.approved_by_user_id, loan.issued_journal_entry_id = approver_id, journal.id
    return loan


def _paye(policy: NigerianPayrollPolicy, gross_monthly: Decimal,
          pension_employee: Decimal, nhf: Decimal) -> tuple[Decimal, Decimal, Decimal]:
    annual_gross = money(gross_monthly * 12)
    annual_relief = max(
        money(_decimal(policy.consolidated_relief_fixed) + annual_gross * _decimal(policy.consolidated_relief_rate)),
        money(annual_gross * _decimal(policy.consolidated_relief_minimum_rate)),
    )
    annual_taxable = max(Decimal("0"), annual_gross - annual_relief - pension_employee * 12 - nhf * 12)
    tax, lower = Decimal("0"), Decimal("0")
    brackets = sorted(policy.paye_brackets, key=lambda item: Decimal(str(item.get("up_to") or "999999999999")))
    for bracket in brackets:
        upper_raw = bracket.get("up_to")
        upper = Decimal(str(upper_raw)) if upper_raw is not None else None
        portion = max(Decimal("0"), annual_taxable - lower) if upper is None else max(
            Decimal("0"), min(annual_taxable, upper) - lower)
        tax += portion * Decimal(str(bracket["rate"]))
        if upper is None or annual_taxable <= upper:
            break
        lower = upper
    if annual_gross and annual_gross <= _decimal(policy.minimum_tax_threshold):
        tax = max(tax, annual_gross * _decimal(policy.minimum_tax_rate))
    return money(tax / 12), money(annual_taxable), money(annual_relief)


async def _active_compensation(db: AsyncSession, tenant_id: uuid.UUID, employee_id: uuid.UUID,
                               on_date: date) -> EmployeeCompensation | None:
    return await db.scalar(select(EmployeeCompensation).where(
        EmployeeCompensation.tenant_id == tenant_id,
        EmployeeCompensation.employee_id == employee_id,
        EmployeeCompensation.active.is_(True),
        EmployeeCompensation.effective_from <= on_date,
        or_(EmployeeCompensation.effective_to.is_(None), EmployeeCompensation.effective_to >= on_date),
    ).order_by(EmployeeCompensation.effective_from.desc()).limit(1))


async def create_payroll_run(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any],
                             created_by_user_id: uuid.UUID) -> PayrollRun:
    period_start, period_end, payment_date = (
        payload["period_start"], payload["period_end"], payload["payment_date"])
    period_start = date.fromisoformat(period_start) if isinstance(period_start, str) else period_start
    period_end = date.fromisoformat(period_end) if isinstance(period_end, str) else period_end
    payment_date = date.fromisoformat(payment_date) if isinstance(payment_date, str) else payment_date
    existing = await db.scalar(select(PayrollRun.id).where(
        PayrollRun.tenant_id == tenant_id, PayrollRun.period_start == period_start,
        PayrollRun.period_end == period_end).limit(1))
    if existing:
        raise ValueError("a payroll run already exists for this period")
    policy = await _policy_for(db, tenant_id, period_end)
    run = PayrollRun(
        tenant_id=tenant_id, run_number=f"PR-{period_end:%Y%m}-{uuid.uuid4().hex[:6].upper()}",
        period_start=period_start, period_end=period_end, payment_date=payment_date,
        policy_id=policy.id, created_by_user_id=created_by_user_id, status="draft",
    )
    db.add(run)
    await db.flush()
    employees = (await db.scalars(select(Employee).where(
        Employee.tenant_id == tenant_id, Employee.active.is_(True),
        Employee.employment_status.in_(["active", "on_leave"]),
    ).order_by(Employee.name))).all()
    for employee in employees:
        compensation = await _active_compensation(db, tenant_id, employee.id, period_end)
        if not compensation:
            continue
        basic, housing, transport, other = (money(compensation.basic_salary), money(compensation.housing_allowance),
                                            money(compensation.transport_allowance), money(compensation.other_allowances))
        gross = money(basic + housing + transport + other)
        pension_base = money(basic + housing + transport)
        pension_employee = money(pension_base * _decimal(policy.pension_employee_rate)) if compensation.pension_enrolled else Decimal("0")
        pension_employer = money(pension_base * _decimal(policy.pension_employer_rate)) if compensation.pension_enrolled else Decimal("0")
        nhf = money(basic * _decimal(policy.nhf_rate)) if compensation.nhf_enrolled else Decimal("0")
        nsitf = money(gross * _decimal(policy.nsitf_employer_rate)) if compensation.nsitf_applicable else Decimal("0")
        paye, annual_taxable, relief = _paye(policy, gross, pension_employee, nhf)
        installments = (await db.scalars(select(EmployeeLoanInstallment).join(
            EmployeeLoan, EmployeeLoan.id == EmployeeLoanInstallment.loan_id).where(
                EmployeeLoan.tenant_id == tenant_id, EmployeeLoan.employee_id == employee.id,
                EmployeeLoan.status == "active", EmployeeLoanInstallment.status == "due",
                EmployeeLoanInstallment.due_on <= period_end,
            ).order_by(EmployeeLoanInstallment.due_on, EmployeeLoanInstallment.installment_number))).all()
        loan_principal = money(sum((item.principal_amount for item in installments), Decimal("0")))
        loan_interest = money(sum((item.interest_amount for item in installments), Decimal("0")))
        total_deductions = money(pension_employee + nhf + paye + loan_principal + loan_interest)
        if total_deductions > gross:
            raise ValueError(f"{employee.name}'s deductions exceed gross pay; reschedule the employee loan")
        net = money(gross - total_deductions)
        db.add(PayrollRunLine(
            payroll_run_id=run.id, employee_id=employee.id, compensation_id=compensation.id,
            gross_pay=gross, pension_employee=pension_employee, pension_employer=pension_employer,
            nhf=nhf, nsitf_employer=nsitf, paye=paye, loan_principal=loan_principal,
            loan_interest=loan_interest, net_pay=net,
            breakdown={"basic_salary": str(basic), "housing_allowance": str(housing),
                       "transport_allowance": str(transport), "other_allowances": str(other),
                       "annual_taxable_income": str(annual_taxable), "annual_consolidated_relief": str(relief),
                       "loan_installment_ids": [str(item.id) for item in installments]},
        ))
        run.gross_pay = money(run.gross_pay + gross)
        run.net_pay = money(run.net_pay + net)
        run.employer_cost = money(run.employer_cost + pension_employer + nsitf)
    if not run.gross_pay:
        raise ValueError("no active employees with compensation apply to this payroll period")
    await db.flush()
    return run


async def approve_payroll_run(db: AsyncSession, tenant_id: uuid.UUID, run_id: uuid.UUID,
                              approver_id: uuid.UUID) -> PayrollRun:
    run = await db.scalar(select(PayrollRun).where(
        PayrollRun.id == run_id, PayrollRun.tenant_id == tenant_id).with_for_update())
    if not run or run.status != "draft":
        raise ValueError("payroll run is not awaiting approval")
    if run.created_by_user_id == approver_id:
        raise ValueError("a payroll run requires independent approval")
    run.status, run.approved_by_user_id = "approved", approver_id
    return run


async def post_payroll_run(db: AsyncSession, tenant_id: uuid.UUID, run_id: uuid.UUID,
                           posted_by_user_id: uuid.UUID) -> PayrollRun:
    run = await db.scalar(select(PayrollRun).where(
        PayrollRun.id == run_id, PayrollRun.tenant_id == tenant_id).with_for_update())
    if not run or run.status != "approved":
        raise ValueError("only an independently approved payroll run can be posted")
    if run.approved_by_user_id == posted_by_user_id:
        raise ValueError("payroll posting requires a separate user from its approver")
    lines = (await db.scalars(select(PayrollRunLine).where(
        PayrollRunLine.payroll_run_id == run.id))).all()
    if not lines:
        raise ValueError("payroll run has no lines")
    totals = {key: money(sum((_decimal(getattr(line, key)) for line in lines), Decimal("0"))) for key in (
        "gross_pay", "pension_employee", "pension_employer", "nhf", "nsitf_employer", "paye",
        "loan_principal", "loan_interest", "net_pay")}
    accounts = {key: await _system_account(db, tenant_id, key) for key in SYSTEM_ACCOUNTS}
    journal = await _new_journal(
        db, tenant_id, reference_type="payroll_run", reference_id=run.id,
        description=f"Payroll {run.run_number}", entry_date=run.payment_date,
        created_by_user_id=posted_by_user_id,
    )
    _append_line(db, journal, accounts["salary_expense"].id, debit=totals["gross_pay"])
    _append_line(db, journal, accounts["pension_expense"].id, debit=totals["pension_employer"])
    _append_line(db, journal, accounts["nsitf_expense"].id, debit=totals["nsitf_employer"])
    _append_line(db, journal, accounts["salary_payable"].id, credit=totals["net_pay"])
    _append_line(db, journal, accounts["paye_payable"].id, credit=totals["paye"])
    _append_line(db, journal, accounts["pension_payable"].id,
                 credit=money(totals["pension_employee"] + totals["pension_employer"]))
    _append_line(db, journal, accounts["nhf_payable"].id, credit=totals["nhf"])
    _append_line(db, journal, accounts["nsitf_payable"].id, credit=totals["nsitf_employer"])
    _append_line(db, journal, accounts["employee_loans"].id, credit=totals["loan_principal"])
    _append_line(db, journal, accounts["loan_interest_income"].id, credit=totals["loan_interest"])
    for line in lines:
        installment_ids = [uuid.UUID(value) for value in line.breakdown.get("loan_installment_ids", [])]
        if not installment_ids:
            continue
        installments = (await db.scalars(select(EmployeeLoanInstallment).where(
            EmployeeLoanInstallment.id.in_(installment_ids)).with_for_update())).all()
        for installment in installments:
            if installment.status != "due":
                raise ValueError("an employee loan installment was already deducted")
            installment.paid_amount, installment.status, installment.payroll_run_line_id = (
                installment.total_amount, "paid", line.id)
            loan = await db.get(EmployeeLoan, installment.loan_id)
            if loan:
                loan.outstanding_principal = money(loan.outstanding_principal - installment.principal_amount)
                if loan.outstanding_principal <= 0:
                    loan.outstanding_principal, loan.status = Decimal("0"), "repaid"
    policy = await db.get(NigerianPayrollPolicy, run.policy_id)
    if not policy:
        raise ValueError("payroll policy is unavailable")
    remittances = {
        "paye": (totals["paye"], run.payment_date + timedelta(days=policy.remittance_days_paye)),
        "pension": (money(totals["pension_employee"] + totals["pension_employer"]),
                    run.payment_date + timedelta(days=policy.remittance_days_pension)),
        "nhf": (totals["nhf"], run.payment_date + timedelta(days=policy.remittance_days_nhf)),
        "nsitf": (totals["nsitf_employer"], run.payment_date + timedelta(days=30)),
    }
    for remittance_type, (amount, due_on) in remittances.items():
        if amount:
            db.add(PayrollRemittance(payroll_run_id=run.id, remittance_type=remittance_type,
                                     amount=amount, due_on=due_on))
    run.status, run.posted_by_user_id, run.journal_entry_id = "posted", posted_by_user_id, journal.id
    return run


async def pay_payroll_run(db: AsyncSession, tenant_id: uuid.UUID, run_id: uuid.UUID,
                          payload: dict[str, Any], user_id: uuid.UUID) -> PayrollRun:
    run = await db.scalar(select(PayrollRun).where(
        PayrollRun.id == run_id, PayrollRun.tenant_id == tenant_id).with_for_update())
    if not run or run.status != "posted":
        raise ValueError("only a posted payroll run can be paid")
    payment_date = payload["paid_on"]
    payment_date = date.fromisoformat(payment_date) if isinstance(payment_date, str) else payment_date
    source = await _asset_account(db, tenant_id, uuid.UUID(str(payload["payment_account_id"])))
    payable = await _system_account(db, tenant_id, "salary_payable")
    journal = await _new_journal(
        db, tenant_id, reference_type="payroll_payment", reference_id=run.id,
        description=f"Payroll payment {run.run_number}: {payload['reference']}", entry_date=payment_date,
        created_by_user_id=user_id,
    )
    _append_line(db, journal, payable.id, debit=run.net_pay)
    _append_line(db, journal, source.id, credit=run.net_pay)
    run.status, run.payment_journal_entry_id = "paid", journal.id
    return run


async def reverse_payroll_run(db: AsyncSession, tenant_id: uuid.UUID, run_id: uuid.UUID,
                              reason: str, user_id: uuid.UUID) -> PayrollRun:
    """Reverse a posted, not-yet-paid payroll run (M5 remediation).

    The mirrored journal posts into the open period covering today, the
    original journal keeps its reversal linkage, deducted loan installments
    return to ``due``, and unpaid statutory remittances are cancelled. A run
    whose salaries were already disbursed cannot be reversed here: refund the
    payment through a reviewed manual journal.
    """
    run = await db.scalar(select(PayrollRun).where(
        PayrollRun.id == run_id, PayrollRun.tenant_id == tenant_id).with_for_update())
    if not run or run.status != "posted":
        raise ValueError("only a posted, unpaid payroll run can be reversed")
    if not reason or not reason.strip():
        raise ValueError("a reversal reason is required")
    original = await db.scalar(select(JournalEntry).where(
        JournalEntry.id == run.journal_entry_id, JournalEntry.tenant_id == tenant_id).with_for_update())
    if not original or original.reversed_by_id:
        raise ValueError("the payroll journal is missing or already reversed")
    lines = (await db.scalars(select(JournalLine).where(
        JournalLine.journal_entry_id == original.id))).all()
    if not lines:
        raise ValueError("payroll journal has no lines to reverse")

    # Validate loan installments before mutating anything: an installment that
    # already changed state after this run must be reviewed, not overwritten.
    run_line_ids = (await db.scalars(select(PayrollRunLine.id).where(
        PayrollRunLine.payroll_run_id == run.id))).all()
    installments = (await db.scalars(select(EmployeeLoanInstallment).where(
        EmployeeLoanInstallment.payroll_run_line_id.in_(run_line_ids)).with_for_update()
    )).all() if run_line_ids else []
    for installment in installments:
        if installment.status != "paid":
            raise ValueError("an employee loan installment deducted by this run already changed state")
    remittances = (await db.scalars(select(PayrollRemittance).where(
        PayrollRemittance.payroll_run_id == run.id).with_for_update())).all()
    if any(remittance.status == "paid" for remittance in remittances):
        raise ValueError("a statutory remittance for this run has already been paid")

    reversal = await _new_journal(
        db, tenant_id, reference_type="payroll_run_reversal", reference_id=run.id,
        description=f"Reversal of {run.run_number}: {reason.strip()[:200]}",
        entry_date=await tenant_today(db, tenant_id), created_by_user_id=user_id,
    )
    reversal.reversal_of_id = original.id
    reversal.reversal_reason = reason.strip()
    for line in lines:
        db.add(JournalLine(journal_entry_id=reversal.id, account_id=line.account_id,
                           debit=line.credit, credit=line.debit))
    original.reversed_by_id = reversal.id
    original.reversal_reason = reason.strip()
    for installment in installments:
        installment.status, installment.paid_amount, installment.payroll_run_line_id = (
            "due", Decimal("0"), None)
        loan = await db.get(EmployeeLoan, installment.loan_id)
        if loan:
            loan.outstanding_principal = money(
                loan.outstanding_principal + installment.principal_amount)
            if loan.status == "repaid" and loan.outstanding_principal > 0:
                loan.status = "active"
    for remittance in remittances:
        remittance.status = "cancelled"
    run.status = "reversed"
    await audit(db, tenant_id, "payroll.run_reversed", "payroll_run", str(run.id), {
        "run_number": run.run_number, "reversal_journal_id": str(reversal.id),
        "cancelled_remittances": len(remittances),
    }, str(user_id), reason=reason.strip())
    return run


async def pay_payroll_remittance(db: AsyncSession, tenant_id: uuid.UUID, remittance_id: uuid.UUID,
                                 payload: dict[str, Any], user_id: uuid.UUID) -> PayrollRemittance:
    remittance = await db.scalar(select(PayrollRemittance).join(
        PayrollRun, PayrollRun.id == PayrollRemittance.payroll_run_id).where(
            PayrollRemittance.id == remittance_id, PayrollRun.tenant_id == tenant_id).with_for_update())
    if not remittance or remittance.status != "due":
        raise ValueError("payroll remittance is not awaiting payment")
    run = await db.scalar(select(PayrollRun).where(
        PayrollRun.id == remittance.payroll_run_id, PayrollRun.tenant_id == tenant_id).with_for_update())
    if not run or run.status != "paid":
        # Statutory deductions come out of salaries: remitting before the
        # employees were actually disbursed is a cash-flow anomaly the ledger
        # must refuse (M5 remediation).
        raise ValueError("disburse the payroll run before remitting its statutory deductions")
    payment_date = payload["paid_on"]
    payment_date = date.fromisoformat(payment_date) if isinstance(payment_date, str) else payment_date
    source = await _asset_account(db, tenant_id, uuid.UUID(str(payload["payment_account_id"])))
    liability_key = {"paye": "paye_payable", "pension": "pension_payable", "nhf": "nhf_payable", "nsitf": "nsitf_payable"}.get(remittance.remittance_type)
    if not liability_key:
        raise ValueError("unsupported payroll remittance type")
    liability = await _system_account(db, tenant_id, liability_key)
    journal = await _new_journal(
        db, tenant_id, reference_type="payroll_remittance", reference_id=remittance.id,
        description=f"{remittance.remittance_type.upper()} remittance: {payload['reference']}",
        entry_date=payment_date, created_by_user_id=user_id,
    )
    _append_line(db, journal, liability.id, debit=remittance.amount)
    _append_line(db, journal, source.id, credit=remittance.amount)
    remittance.status, remittance.paid_on = "paid", payment_date
    remittance.payment_reference, remittance.journal_entry_id = payload["reference"], journal.id
    return remittance


def serialize_policy(policy: NigerianPayrollPolicy) -> dict[str, Any]:
    return {"id": str(policy.id), "name": policy.name, "effective_from": policy.effective_from.isoformat(),
            "effective_to": policy.effective_to.isoformat() if policy.effective_to else None,
            "active": policy.active, "currency": policy.currency, "paye_brackets": policy.paye_brackets,
            "pension_employee_rate": str(policy.pension_employee_rate),
            "pension_employer_rate": str(policy.pension_employer_rate), "nhf_rate": str(policy.nhf_rate),
            "nsitf_employer_rate": str(policy.nsitf_employer_rate)}


def serialize_compensation(item: EmployeeCompensation) -> dict[str, Any]:
    return {"id": str(item.id), "employee_id": str(item.employee_id), "effective_from": item.effective_from.isoformat(),
            "effective_to": item.effective_to.isoformat() if item.effective_to else None,
            "basic_salary": str(item.basic_salary), "housing_allowance": str(item.housing_allowance),
            "transport_allowance": str(item.transport_allowance), "other_allowances": str(item.other_allowances),
            "pension_enrolled": item.pension_enrolled, "nhf_enrolled": item.nhf_enrolled,
            "nsitf_applicable": item.nsitf_applicable, "pension_rsa_pin": item.pension_rsa_pin,
            "pension_pfa": item.pension_pfa, "nhf_number": item.nhf_number, "active": item.active}


def serialize_loan(loan: EmployeeLoan, installments: list[EmployeeLoanInstallment] | None = None) -> dict[str, Any]:
    return {"id": str(loan.id), "employee_id": str(loan.employee_id), "loan_number": loan.loan_number,
            "purpose": loan.purpose, "principal": str(loan.principal),
            "annual_interest_rate": str(loan.annual_interest_rate), "issued_on": loan.issued_on.isoformat() if loan.issued_on else None,
            "first_repayment_on": loan.first_repayment_on.isoformat(), "term_months": loan.term_months,
            "installment_amount": str(loan.installment_amount), "outstanding_principal": str(loan.outstanding_principal),
            "status": loan.status,
            "installments": [{"id": str(item.id), "number": item.installment_number,
                              "due_on": item.due_on.isoformat(), "principal": str(item.principal_amount),
                              "interest": str(item.interest_amount), "total": str(item.total_amount),
                              "paid": str(item.paid_amount), "status": item.status}
                             for item in (installments or [])]}


def serialize_run(run: PayrollRun, lines: list[PayrollRunLine] | None = None,
                  remittances: list[PayrollRemittance] | None = None) -> dict[str, Any]:
    return {"id": str(run.id), "run_number": run.run_number, "period_start": run.period_start.isoformat(),
            "period_end": run.period_end.isoformat(), "payment_date": run.payment_date.isoformat(),
            "status": run.status, "gross_pay": str(run.gross_pay), "net_pay": str(run.net_pay),
            "employer_cost": str(run.employer_cost), "journal_entry_id": str(run.journal_entry_id) if run.journal_entry_id else None,
            "lines": [{"id": str(line.id), "employee_id": str(line.employee_id), "gross_pay": str(line.gross_pay),
                       "pension_employee": str(line.pension_employee), "pension_employer": str(line.pension_employer),
                       "nhf": str(line.nhf), "nsitf_employer": str(line.nsitf_employer), "paye": str(line.paye),
                       "loan_principal": str(line.loan_principal), "loan_interest": str(line.loan_interest),
                       "net_pay": str(line.net_pay), "breakdown": line.breakdown}
                      for line in (lines or [])],
            "remittances": [{"id": str(item.id), "type": item.remittance_type, "amount": str(item.amount),
                             "due_on": item.due_on.isoformat(), "status": item.status,
                             "paid_on": item.paid_on.isoformat() if item.paid_on else None,
                             "reference": item.payment_reference} for item in (remittances or [])]}
