from typing import Any

from limnopulse_core.adapters.dynamodb_billing import (
    AUDIT_FIELDS,
    DynamoBillingRepository,
    listed_values,
)
from limnopulse_core.adapters.dynamodb_sms_budget import DynamoSmsBudgetRepository
from limnopulse_core.adapters.dynamodb_usage import UsageChange
from limnopulse_core.adapters.dynamodb_v2 import DynamoV2RepositoryBase
from limnopulse_core.adapters.transaction_retry import commit_transaction
from limnopulse_core.domain.billing_audit import BillingAuditEvent
from limnopulse_core.domain.v2_common import QuotaDimension


class DynamoBillingStore(DynamoBillingRepository, DynamoSmsBudgetRepository):
    def __init__(self, client: Any, *, domain_table: str, audit_table: str) -> None:
        super().__init__(domain_table, client, audit_table_name=audit_table)

    def seed_new_tenant(self, tenant_id: str) -> None:
        self.transact_write_sync(self.usage.new_tenant(tenant_id))

    async def change(self, tenant_id: str, dimension: QuotaDimension, net: int) -> None:
        actions = self.usage.change(tenant_id, [UsageChange(dimension, net)])
        await commit_transaction(lambda: self.transact_write(actions))

    def audit_rows(self, tenant_id: str) -> list[dict[str, Any]]:
        reader = DynamoV2RepositoryBase(self.audit_table_name, self.client)
        return reader.query_prefix_sync(
            f"TENANT#{tenant_id}#MONTH#2027-01", "2027", consistent=True
        )

    async def audit_events(self, tenant_id: str) -> tuple[BillingAuditEvent, ...]:
        rows = self.audit_rows(tenant_id)
        return tuple(
            BillingAuditEvent.model_validate(
                {**listed_values(row, AUDIT_FIELDS), "occurred_at": row["created_at"]}
            )
            for row in rows
        )
