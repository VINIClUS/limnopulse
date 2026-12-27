from datetime import datetime

from limnopulse_core.adapters.entitlement_lookup import (
    EntitlementStore,
    log_decision,
    look_up_entitlements,
)
from limnopulse_core.core.errors import QuotaDeniedError
from limnopulse_core.domain.billing import EnforcementMode
from limnopulse_core.domain.entitlement_decisions import Verdict, decide_history_read


class EntitlementHistoryGate:
    def __init__(self, store: EntitlementStore, mode: EnforcementMode) -> None:
        self._store = store
        self._mode = mode

    async def require_readable(self, tenant_id: str, oldest: datetime, now: datetime) -> None:
        lookup = await look_up_entitlements(self._store, tenant_id)
        decision = decide_history_read(oldest, lookup, self._mode, now)
        log_decision(tenant_id, self._mode, decision)
        if decision.applied and decision.verdict is Verdict.DENY:
            raise QuotaDeniedError(decision.reason.value)
