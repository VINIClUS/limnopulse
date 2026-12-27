from limnopulse_core.adapters.dynamodb_billing import AUDIT_FIELDS, listed_values
from limnopulse_core.adapters.dynamodb_billing_requests import DynamoBillingRequestRepository
from limnopulse_core.adapters.dynamodb_v2 import DynamoV2RepositoryBase
from limnopulse_core.domain.billing_audit import BillingAuditEvent


class DynamoBillingRequestStore(DynamoBillingRequestRepository):
    async def audit_events(self, tenant_id: str) -> tuple[BillingAuditEvent, ...]:
        reader = DynamoV2RepositoryBase(self.audit_table_name, self.client)
        rows = await reader.query_prefix(
            f"TENANT#{tenant_id}#MONTH#2027-01", "2027", consistent=True
        )
        return tuple(
            BillingAuditEvent.model_validate(
                {**listed_values(row, AUDIT_FIELDS), "occurred_at": row["created_at"]}
            )
            for row in rows
        )
