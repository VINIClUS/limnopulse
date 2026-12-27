import re

from limnopulse_core.domain.billing import COUNTED_DIMENSIONS
from limnopulse_core.domain.plans import MAX_PLAN_VERSION
from limnopulse_core.domain.sms_budget import PERIOD_PATTERN
from limnopulse_core.domain.v2_common import QuotaDimension

ALERT_RULE_PREFIX = "ALERT_RULE#"
BILLING_PROVIDER_KEY = "stripe"


def _part(value: str) -> str:
    if not value or "#" in value:
        raise ValueError("key part must be a non-empty string without '#'")
    return value


def _period(value: str) -> str:
    if re.fullmatch(PERIOD_PATTERN, value) is None:
        raise ValueError("an SMS budget period is YYYY-MM")
    return value


class BillingKeyBuilder:
    TENANT_PREFIX = "TENANT#"
    REGISTRY_PARTITION = "BILLING#TENANTS"

    def tenant_partition(self, tenant_id: str) -> str:
        return f"{self.TENANT_PREFIX}{_part(tenant_id)}"

    def account(self, tenant_id: str) -> dict[str, str]:
        return {"PK": self.tenant_partition(tenant_id), "SK": "BILLING#ACCOUNT"}

    def entitlements(self, tenant_id: str) -> dict[str, str]:
        return {"PK": self.tenant_partition(tenant_id), "SK": "BILLING#ENTITLEMENTS"}

    def usage_counter(self, tenant_id: str, dimension: QuotaDimension) -> dict[str, str]:
        if dimension not in COUNTED_DIMENSIONS:
            raise ValueError("the dimension has no tenant counter")
        return {"PK": self.tenant_partition(tenant_id), "SK": f"USAGE#{dimension.value}"}

    def sms_budget(self, tenant_id: str, period: str) -> dict[str, str]:
        return {"PK": self.tenant_partition(tenant_id), "SK": f"SMS_BUDGET#{_period(period)}"}

    def sms_reservation(self, tenant_id: str, period: str, reservation_id: str) -> dict[str, str]:
        return {
            "PK": self.tenant_partition(tenant_id),
            "SK": f"SMS_RESERVATION#{_period(period)}#{_part(reservation_id)}",
        }

    def open_checkout(self, tenant_id: str) -> dict[str, str]:
        return {"PK": self.tenant_partition(tenant_id), "SK": "BILLING#CHECKOUT"}

    def plan_change(self, tenant_id: str) -> dict[str, str]:
        return {"PK": self.tenant_partition(tenant_id), "SK": "BILLING#PLAN_CHANGE"}

    def plan_change_answer(self, tenant_id: str, request_hash: str) -> dict[str, str]:
        return {
            "PK": self.tenant_partition(tenant_id),
            "SK": f"BILLING#PLAN_CHANGE_ANSWER#{_part(request_hash)}",
        }

    def provider_key_attempt(self, tenant_id: str, purpose: str) -> dict[str, str]:
        return {
            "PK": self.tenant_partition(tenant_id),
            "SK": f"BILLING#PROVIDER_KEY#{_part(purpose)}",
        }

    def provider_customer(self, provider: str, customer_id: str) -> dict[str, str]:
        return {"PK": f"BILLING_CUSTOMER#{_part(provider)}#{_part(customer_id)}", "SK": "META"}

    def event_receipt(self, provider: str, event_id: str) -> dict[str, str]:
        return {"PK": f"BILLING_EVENT#{_part(provider)}#{_part(event_id)}", "SK": "META"}

    def plan_version(self, plan_key: str, version: int) -> dict[str, str]:
        if not 1 <= version <= MAX_PLAN_VERSION:
            raise ValueError("a PlanVersion number has 1 to 6 digits")
        return {"PK": f"PLAN#{_part(plan_key)}", "SK": f"VERSION#{version:06d}"}

    def billed_tenant(self, tenant_id: str) -> dict[str, str]:
        return {"PK": self.REGISTRY_PARTITION, "SK": self.tenant_partition(tenant_id)}
