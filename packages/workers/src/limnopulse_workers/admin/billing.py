import argparse
import asyncio
import json
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from typing import Any, NoReturn, Protocol, TextIO

import boto3
from botocore.exceptions import BotoCoreError, ClientError
from pydantic import TypeAdapter, ValidationError

from limnopulse_core.adapters.billing_keys import BillingKeyBuilder
from limnopulse_core.adapters.dynamodb_billing import DynamoBillingRepository, UsageMeasurement
from limnopulse_core.adapters.dynamodb_v2 import utc_now
from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing import (
    COUNTED_DIMENSIONS,
    GRANDFATHERED_PLAN_VERSION_ID,
    BillingAccount,
    BillingBasis,
    BillingStatus,
    EnforcementMode,
    EntitlementSnapshot,
    assign_plan,
    effective_status,
    open_account,
    project_snapshot,
)
from limnopulse_core.domain.billing_audit import (
    BillingAuditActor,
    BillingAuditEvent,
    BillingAuditResource,
    new_billing_audit_event_id,
)
from limnopulse_core.domain.entitlement_decisions import tenant_limit
from limnopulse_core.domain.plans import PlanVersion, canonical_json
from limnopulse_core.domain.v2_common import QuotaDimension, SafeId
from limnopulse_core.repositories.billing import (
    BilledTenantRegistry,
    BillingAccountRepository,
    PlanVersionRepository,
)
from limnopulse_workers.billing import BillingWorkerSettings
from limnopulse_workers.services.billing_outcomes import RecountResult
from limnopulse_workers.services.billing_recount import (
    RECOUNT_ATTEMPTS,
    AuditOrigin,
    UsageRecounter,
    UsageStore,
    compare_usage,
)
from limnopulse_workers.settings import dynamodb_client_kwargs, invalid_setting_names

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_PARTIAL = 3
REGISTRY_PAGE_SIZE = 100
BACKFILL_SOURCE = "billing_cli.backfill"
ASSIGNMENT_SOURCE = "billing_cli.assign"
SERVED_STATUSES = frozenset({BillingStatus.TRIAL, BillingStatus.ACTIVE})
_TENANT_ID: TypeAdapter[str] = TypeAdapter(SafeId)

Clock = Callable[[], datetime]


class BillingAdminStore(
    BillingAccountRepository, BilledTenantRegistry, PlanVersionRepository, UsageStore, Protocol
):
    async def get_item(
        self, key: dict[str, str], *, consistent: bool = False
    ) -> dict[str, Any] | None: ...


class _UsageError(Exception):
    pass


class _InventoryError(Exception):
    pass


class _ArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        raise _UsageError


def _parser() -> _ArgumentParser:
    parser = _ArgumentParser(prog="billing", description="Billing backfill and preflight.")
    commands = parser.add_subparsers(dest="command", required=True)
    backfill = commands.add_parser("backfill", help="open the missing accounts and count usage")
    backfill.add_argument("--inventory", type=Path, required=True)
    assign = commands.add_parser("assign", help="assign a PlanVersion to a tenant")
    assign.add_argument("--tenant", type=_TENANT_ID.validate_python, required=True)
    assign.add_argument("--plan", required=True)
    for command in (backfill, assign):
        command.add_argument("--operator", type=_TENANT_ID.validate_python, required=True)
        command.add_argument("--apply", action="store_true")
    preflight = commands.add_parser("preflight", help="check that enforcement can start")
    preflight.add_argument("--inventory", type=Path, required=True)
    preflight.add_argument("--acknowledge", metavar="DIGEST")
    return parser


def parse_inventory(text: str) -> tuple[str, ...]:
    names = [line.strip() for line in text.splitlines() if line.strip()]
    if not names or len(set(names)) != len(names):
        raise _InventoryError
    try:
        return tuple(sorted(_TENANT_ID.validate_python(name) for name in names))
    except ValidationError:
        raise _InventoryError from None


def _read_inventory(path: Path) -> tuple[str, ...]:
    try:
        return parse_inventory(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError):
        raise _InventoryError from None


@dataclass(frozen=True, slots=True)
class _Context:
    store: BillingAdminStore
    out: TextIO
    clock: Clock

    def emit(self, payload: dict[str, Any]) -> None:
        self.out.write(json.dumps(payload, separators=(",", ":")) + "\n")


@dataclass(frozen=True, slots=True)
class TenantReport:
    tenant_id: str
    listed: bool
    plan_version_id: str | None
    status: str | None
    failures: tuple[str, ...]
    losses: tuple[str, ...]

    @property
    def grandfathered(self) -> bool:
        return self.plan_version_id == GRANDFATHERED_PLAN_VERSION_ID

    def line(self) -> dict[str, Any]:
        return {
            "tenant_id": self.tenant_id,
            "in_inventory": self.listed,
            "plan_version_id": self.plan_version_id,
            "status": self.status,
            "grandfathered": self.grandfathered,
            "would_lose_service": list(self.losses),
            "failures": list(self.failures),
        }


def report_digest(reports: Sequence[TenantReport]) -> str:
    lines = [report.line() for report in sorted(reports, key=lambda report: report.tenant_id)]
    return sha256(canonical_json(lines).encode("ascii")).hexdigest()


def _error_category(error: Exception) -> str:
    if isinstance(error, _InventoryError):
        return "inventory"
    if isinstance(error, BotoCoreError | ClientError):
        return "store_unavailable"
    return "unexpected"


async def run(
    argv: Sequence[str], *, store: BillingAdminStore, out: TextIO, clock: Clock = utc_now
) -> int:
    context = _Context(store, out, clock)
    try:
        args = _parser().parse_args(list(argv))
    except _UsageError:
        context.emit({"error": "usage"})
        return EXIT_ERROR
    try:
        return await _COMMANDS[args.command](args, context)
    except Exception as error:
        context.emit({"error": _error_category(error)})
        return EXIT_ERROR


def _account_audit(
    account: BillingAccount,
    *,
    operator: str,
    source: str,
    action: str,
    before: str | None,
    after: str,
) -> BillingAuditEvent:
    return BillingAuditEvent(
        event_id=new_billing_audit_event_id(),
        tenant_id=account.tenant_id,
        actor_type=BillingAuditActor.OPERATOR,
        actor_id=operator,
        action=action,
        source=source,
        resource_type=BillingAuditResource.ACCOUNT,
        resource_id=account.tenant_id,
        before_status=before,
        after_status=after,
        occurred_at=account.updated_at,
    )


async def _backfill(args: argparse.Namespace, context: _Context) -> int:
    counts = {"opened": 0, "already_billed": 0, "unknown_tenant": 0, "failed": 0}
    tenants = _read_inventory(args.inventory)
    for tenant_id in tenants:
        try:
            result = await _open_tenant(tenant_id, args, context)
            usage = (
                {} if result == "unknown_tenant" else await _count_usage(tenant_id, args, context)
            )
        except Exception as error:
            result, usage = "failed", {"error": _error_category(error)}
        if RecountResult.CONFLICT.value in usage.values():
            result = "failed"
        counts[result] += 1
        context.emit(
            {"tenant_id": tenant_id, "apply": args.apply, "result": result, "usage": usage}
        )
    context.emit({"command": "backfill", "apply": args.apply, "tenants": len(tenants), **counts})
    return EXIT_PARTIAL if counts["failed"] or counts["unknown_tenant"] else EXIT_OK


async def _open_tenant(tenant_id: str, args: argparse.Namespace, context: _Context) -> str:
    if await context.store.get_billing_account(tenant_id) is not None:
        return "already_billed"
    tenant = {"PK": BillingKeyBuilder().tenant_partition(tenant_id), "SK": "META"}
    if await context.store.get_item(tenant, consistent=True) is None:
        return "unknown_tenant"
    if not args.apply:
        return "opened"
    at = context.clock()
    account = open_account(tenant_id, EnforcementMode.AUDIT, at)
    audit = _account_audit(
        account,
        operator=args.operator,
        source=BACKFILL_SOURCE,
        action="billing.account_opened",
        before=None,
        after=account.plan_version_id,
    )
    try:
        await context.store.create_billing_account(
            account, project_snapshot(account, None, at), audit=audit
        )
    except ConflictError:
        if await context.store.get_billing_account(tenant_id) is None:
            raise
        return "already_billed"
    return "opened"


async def _count_usage(
    tenant_id: str, args: argparse.Namespace, context: _Context
) -> dict[str, str]:
    origin = AuditOrigin(BillingAuditActor.OPERATOR, args.operator, BACKFILL_SOURCE)
    recounter = UsageRecounter(context.store, origin=origin, clock=context.clock)
    found: dict[str, str] = {}
    for dimension in COUNTED_DIMENSIONS:
        if args.apply:
            recount = await recounter.recount(tenant_id, dimension)
        else:
            recount = compare_usage(await context.store.measure_usage(tenant_id, dimension))
        found[dimension.value] = recount.result.value
    return found


async def _preflight(args: argparse.Namespace, context: _Context) -> int:
    inventory = frozenset(_read_inventory(args.inventory))
    registered = await _registered(context.store)
    reports = [
        await _report(tenant_id, tenant_id in inventory, tenant_id in registered, context)
        for tenant_id in sorted(inventory | registered)
    ]
    for report in reports:
        context.emit(report.line())
    digest = report_digest(reports)
    failed = sum(bool(report.failures) for report in reports)
    acknowledged = args.acknowledge == digest
    context.emit(
        {
            "command": "preflight",
            "tenants": len(reports),
            "failed": failed,
            "grandfathered": sum(report.grandfathered for report in reports),
            "would_lose_service": sum(bool(report.losses) for report in reports),
            "not_in_inventory": sum(not report.listed for report in reports),
            "digest": digest,
            "acknowledged": acknowledged,
            "passed": acknowledged and not failed,
        }
    )
    return EXIT_OK if acknowledged and not failed else EXIT_PARTIAL


async def _registered(store: BillingAdminStore) -> frozenset[str]:
    found: set[str] = set()
    cursor: str | None = None
    while True:
        page = await store.list_billed_tenants(cursor=cursor, limit=REGISTRY_PAGE_SIZE)
        found.update(page.tenant_ids)
        cursor = page.next_cursor
        if cursor is None:
            return frozenset(found)


async def _report(
    tenant_id: str, listed: bool, registered: bool, context: _Context
) -> TenantReport:
    try:
        return await _inspect(tenant_id, listed, registered, context)
    except (ValueError, KeyError):
        return TenantReport(tenant_id, listed, None, None, ("unreadable_record",), ())


async def _inspect(
    tenant_id: str, listed: bool, registered: bool, context: _Context
) -> TenantReport:
    store = context.store
    account = await store.get_billing_account(tenant_id)
    snapshot = await store.get_entitlement_snapshot(tenant_id, consistent=True)
    failures = _record_failures(registered, account, snapshot)
    plan = None if account is None else await store.get_plan_version(account.plan_version_id)
    if account is not None and plan is None:
        failures.append("unknown_plan_version")
    losses: list[str] = []
    status: BillingStatus | None = None
    if account is not None:
        status = effective_status(account.facts, context.clock())
        if status not in SERVED_STATUSES:
            losses.append(status.value)
    for dimension in COUNTED_DIMENSIONS:
        problem, counted = await _check_counter(store, tenant_id, dimension)
        if problem is not None:
            failures.append(f"{dimension.value}_{problem}")
        if _exceeds(plan, dimension, counted):
            losses.append(f"{dimension.value}_over_limit")
    return TenantReport(
        tenant_id=tenant_id,
        listed=listed,
        plan_version_id=None if account is None else account.plan_version_id,
        status=None if status is None else status.value,
        failures=tuple(failures),
        losses=tuple(losses),
    )


def _record_failures(
    registered: bool, account: BillingAccount | None, snapshot: EntitlementSnapshot | None
) -> list[str]:
    absent = {
        "missing_registration": not registered,
        "missing_account": account is None,
        "missing_snapshot": snapshot is None,
    }
    failures = [name for name, missing in absent.items() if missing]
    if (
        account is not None
        and snapshot is not None
        and (account.plan_version_id, account.facts) != (snapshot.plan_version_id, snapshot.facts)
    ):
        failures.append("snapshot_differs")
    return failures


def _exceeds(plan: PlanVersion | None, dimension: QuotaDimension, counted: int) -> bool:
    limit = None if plan is None else tenant_limit(plan.entitlements, dimension)
    return limit is not None and counted > limit


async def _check_counter(
    store: UsageStore, tenant_id: str, dimension: QuotaDimension
) -> tuple[str | None, int]:
    measured = await store.measure_usage(tenant_id, dimension)
    for _ in range(RECOUNT_ATTEMPTS):
        result = compare_usage(measured).result
        if result is RecountResult.UNCHANGED:
            return None, measured.counted
        again: UsageMeasurement = await store.measure_usage(tenant_id, dimension)
        if again == measured:
            problem = "uncounted" if result is RecountResult.INITIALIZED else "miscounted"
            return problem, measured.counted
        measured = again
    return "unstable", measured.counted


async def _assign(args: argparse.Namespace, context: _Context) -> int:
    store = context.store
    account = await store.get_billing_account(args.tenant)
    if account is None:
        return _refuse(args, context, "unknown_tenant")
    if await store.get_plan_version(args.plan) is None:
        return _refuse(args, context, "unknown_plan_version")
    at = context.clock()
    line = {
        "tenant_id": args.tenant,
        "before_plan": account.plan_version_id,
        "before_status": effective_status(account.facts, at).value,
        "after_plan": args.plan,
        "replaces_subscription": account.provider_subscription_id is not None,
    }
    if account.facts.basis is BillingBasis.INTERNAL and account.plan_version_id == args.plan:
        context.emit({**line, "result": "unchanged"})
        return EXIT_OK
    if not args.apply:
        context.emit({**line, "result": "would_assign"})
        return EXIT_OK
    assigned = assign_plan(account, args.plan, at)
    snapshot = await store.get_entitlement_snapshot(args.tenant, consistent=True)
    stopped = account.facts.stopped_at is not None
    audit = _account_audit(
        assigned,
        operator=args.operator,
        source=ASSIGNMENT_SOURCE,
        action="billing.stop_cleared" if stopped else "billing.plan_assigned",
        before=effective_status(account.facts, at).value if stopped else account.plan_version_id,
        after=effective_status(assigned.facts, at).value if stopped else args.plan,
    )
    try:
        await store.save_billing_account(
            assigned,
            project_snapshot(assigned, snapshot, at),
            expected_version=account.version,
            audit=audit,
        )
    except ConflictError:
        return _refuse(args, context, "conflict")
    context.emit({**line, "result": "assigned"})
    return EXIT_OK


def _refuse(args: argparse.Namespace, context: _Context, reason: str) -> int:
    context.emit({"tenant_id": args.tenant, "result": "refused", "reason": reason})
    return EXIT_PARTIAL


_COMMANDS = {"backfill": _backfill, "preflight": _preflight, "assign": _assign}


def main(
    argv: Sequence[str] | None = None,
    *,
    settings: BillingWorkerSettings | None = None,
    dynamodb_client: Any = None,
    out: TextIO | None = None,
    err: TextIO | None = None,
    clock: Clock = utc_now,
) -> int:
    out, err = out or sys.stdout, err or sys.stderr
    try:
        settings = settings or BillingWorkerSettings()
        client = dynamodb_client or boto3.client("dynamodb", **dynamodb_client_kwargs(settings))
    except ValidationError as error:
        out.write('{"error":"settings"}\n')
        names = {"invalid_settings": invalid_setting_names(error)}
        err.write(json.dumps(names, separators=(",", ":")) + "\n")
        return EXIT_ERROR
    except Exception:
        out.write('{"error":"settings"}\n')
        return EXIT_ERROR
    store = DynamoBillingRepository(
        settings.dynamodb_domain_table,
        client,
        audit_table_name=settings.dynamodb_audit_table,
        clock=clock,
    )
    return asyncio.run(
        run(sys.argv[1:] if argv is None else argv, store=store, out=out, clock=clock)
    )


if __name__ == "__main__":
    sys.exit(main())
