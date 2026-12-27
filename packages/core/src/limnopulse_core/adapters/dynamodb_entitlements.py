from limnopulse_core.adapters.billing_keys import BillingKeyBuilder
from limnopulse_core.adapters.dynamodb_billing import entitlement_snapshot_from_item
from limnopulse_core.adapters.dynamodb_v2 import DynamoV2RepositoryBase
from limnopulse_core.domain.billing import EntitlementSnapshot

_KEYS = BillingKeyBuilder()


class DynamoEntitlementReader(DynamoV2RepositoryBase):
    async def get_entitlement_snapshot(
        self, tenant_id: str, *, consistent: bool = False
    ) -> EntitlementSnapshot | None:
        item = await self.get_item(_KEYS.entitlements(tenant_id), consistent=consistent)
        return None if item is None else entitlement_snapshot_from_item(item)
