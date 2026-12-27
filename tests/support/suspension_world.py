import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from limnopulse_core.domain.billing import (
    BillingBasis,
    BillingFacts,
    BillingStatus,
    EnforcementMode,
    EntitlementSnapshot,
    StopKind,
)
from limnopulse_workers.services.suspension_gate import SuspensionGate
from tests.support.ingestion_contract_kits import TENANT

STOPPED = (BillingStatus.SUSPENDED, BillingStatus.CANCELED)


def standing_facts(status: BillingStatus, since: datetime) -> BillingFacts:
    if status is BillingStatus.TRIAL:
        return BillingFacts(basis=BillingBasis.TRIAL, trial_started_at=since)
    subscribed = BillingFacts(
        basis=BillingBasis.SUBSCRIPTION,
        subscribed_at=since - timedelta(days=60),
        last_payment_at=since - timedelta(days=30),
        paid_through=since + timedelta(days=3650),
    )
    changes: dict[BillingStatus, dict[str, object]] = {
        BillingStatus.ACTIVE: {},
        BillingStatus.GRACE: {"unpaid_at": since},
        BillingStatus.RESTRICTED: {"unpaid_at": since - timedelta(days=8)},
        BillingStatus.SUSPENDED: {"stopped_at": since, "stop_kind": StopKind.SUSPENDED},
        BillingStatus.CANCELED: {"stopped_at": since, "stop_kind": StopKind.CANCELED},
    }
    return BillingFacts.model_validate({**dict(subscribed), **changes[status]})


def standing(
    status: BillingStatus, since: datetime, *, plan: str = "farm@1", tenant_id: str = TENANT
) -> EntitlementSnapshot:
    return EntitlementSnapshot(
        tenant_id=tenant_id,
        snapshot_version=1,
        plan_version_id=plan,
        facts=standing_facts(status, since),
        updated_at=since,
    )


@dataclass
class FakeEntitlements:
    snapshot: EntitlementSnapshot | None = None
    error: Exception | None = None
    hangs: bool = False
    reads: list[tuple[str, bool]] = field(default_factory=list)

    async def get_billing_facts(
        self, tenant_id: str, *, consistent: bool = False
    ) -> BillingFacts | None:
        self.reads.append((tenant_id, consistent))
        if self.hangs:
            await asyncio.Event().wait()
        if self.error is not None:
            raise self.error
        return None if self.snapshot is None else self.snapshot.facts


def open_gate() -> SuspensionGate:
    return SuspensionGate(FakeEntitlements(), EnforcementMode.AUDIT)
