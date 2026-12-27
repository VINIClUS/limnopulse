import math
import re
from asyncio import to_thread
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from functools import partial
from types import MappingProxyType
from typing import Any

from pydantic import BaseModel

from limnopulse_core.adapters.billing_keys import ALERT_RULE_PREFIX, BillingKeyBuilder
from limnopulse_core.adapters.dynamodb_usage import (
    UsageCounterActions,
    usage_counter_from_item,
    usage_counter_to_item,
)
from limnopulse_core.adapters.dynamodb_v2 import (
    DynamoConditionalConflict,
    DynamoV2KeyBuilder,
    DynamoV2RepositoryBase,
    canonical_timestamp_key,
    utc_now,
)
from limnopulse_core.adapters.transaction_retry import commit_transaction
from limnopulse_core.core.errors import ConflictError, NotFoundError
from limnopulse_core.domain.assets import SiteStatus
from limnopulse_core.domain.billing import (
    BillingAccount,
    BillingCurrency,
    BillingFacts,
    BillingInterval,
    EntitlementSnapshot,
    ExternalProviderEventReceipt,
    ProviderEventStatus,
    UsageCounter,
)
from limnopulse_core.domain.billing_audit import BILLING_AUDIT_RETENTION, BillingAuditEvent
from limnopulse_core.domain.counted_resources import (
    counts_alert_rule,
    counts_component,
    counts_connector_account,
    counts_device,
    counts_site,
)
from limnopulse_core.domain.devices_v2 import ComponentStatus
from limnopulse_core.domain.integrations import IntegrationAccountStatus
from limnopulse_core.domain.legacy_projection import device_status_from_legacy
from limnopulse_core.domain.plans import (
    PLAN_VERSION_ID_PATTERN,
    EnterprisePlanVersion,
    PlanKey,
    PlanVersion,
    catalog_plan_version,
    parse_enterprise_plan_version,
)
from limnopulse_core.domain.v2_common import QuotaDimension
from limnopulse_core.repositories.billing import OpenCheckout, TenantPage

Item = dict[str, Any]

FACT_FIELDS = (
    "basis",
    "trial_started_at",
    "plan_assigned_at",
    "subscribed_at",
    "last_payment_at",
    "paid_through",
    "ended_at",
    "end_reason",
    "unpaid_at",
    "settled_at",
    "notice_at",
    "stopped_at",
    "stop_kind",
)
ACCOUNT_FIELDS = (
    "tenant_id",
    "plan_version_id",
    "provider_customer_id",
    "provider_subscription_id",
    "provider_price_id",
    "billing_interval",
    "billing_currency",
    "facts",
    "reconciled_at",
    "created_at",
    "updated_at",
    "version",
    "schema_version",
)
SNAPSHOT_FIELDS = (
    "tenant_id",
    "snapshot_version",
    "plan_version_id",
    "facts",
    "updated_at",
    "schema_version",
)
RECEIPT_FIELDS = (
    "provider",
    "event_id",
    "event_type",
    "tenant_id",
    "provider_customer_id",
    "provider_subscription_id",
    "status",
    "reconciliation_version",
    "received_at",
    "expires_at",
    "error_code",
)
AUDIT_FIELDS = (
    "event_id",
    "tenant_id",
    "actor_type",
    "actor_id",
    "action",
    "source",
    "resource_type",
    "resource_id",
    "before_status",
    "after_status",
    "provider_evidence",
    "occurred_at",
)

_KEYS = BillingKeyBuilder()


@dataclass(frozen=True)
class UsageMeasurement:
    counter: UsageCounter | None
    counted: int

    @property
    def read_version(self) -> int | None:
        return None if self.counter is None else self.counter.version


def _stored(value: object) -> object:
    if isinstance(value, datetime):
        return canonical_timestamp_key(value)
    if isinstance(value, StrEnum):
        return value.value
    return value


def closed_values(model: type[BaseModel], record: BaseModel, fields: Sequence[str]) -> Item:
    values = dict(model.model_validate(dict(record)))
    if set(values) != set(fields):
        raise ValueError("the record has a field outside its closed list")
    return {name: _stored(values[name]) for name in fields if values[name] is not None}


def listed_values(item: Mapping[str, Any], fields: Sequence[str]) -> Item:
    return {name: item[name] for name in fields if name in item}


def _with_facts(values: Item, facts: BillingFacts) -> Item:
    return {**values, "facts": closed_values(BillingFacts, facts, FACT_FIELDS)}


def _with_listed_facts(item: Mapping[str, Any], fields: Sequence[str]) -> Item:
    return {**listed_values(item, fields), "facts": listed_values(item["facts"], FACT_FIELDS)}


def billing_account_to_item(account: BillingAccount) -> Item:
    values = closed_values(BillingAccount, account, ACCOUNT_FIELDS)
    return {
        **_KEYS.account(account.tenant_id),
        "entity_type": "billing_account",
        **_with_facts(values, account.facts),
    }


def billing_account_from_item(item: Mapping[str, Any]) -> BillingAccount:
    return BillingAccount.model_validate(_with_listed_facts(item, ACCOUNT_FIELDS))


def entitlement_snapshot_to_item(snapshot: EntitlementSnapshot) -> Item:
    values = closed_values(EntitlementSnapshot, snapshot, SNAPSHOT_FIELDS)
    return {
        **_KEYS.entitlements(snapshot.tenant_id),
        "entity_type": "entitlement_snapshot",
        **_with_facts(values, snapshot.facts),
    }


def entitlement_snapshot_from_item(item: Mapping[str, Any]) -> EntitlementSnapshot:
    return EntitlementSnapshot.model_validate(_with_listed_facts(item, SNAPSHOT_FIELDS))


def billing_facts_from_item(item: Mapping[str, Any]) -> BillingFacts:
    if item.get("schema_version", 1) != 1:
        raise ValueError("the snapshot schema is unknown")
    return BillingFacts.model_validate(listed_values(item["facts"], FACT_FIELDS))


def event_receipt_to_item(receipt: ExternalProviderEventReceipt) -> Item:
    values = closed_values(ExternalProviderEventReceipt, receipt, RECEIPT_FIELDS)
    return {
        **_KEYS.event_receipt(receipt.provider, receipt.event_id),
        "entity_type": "billing_event_receipt",
        **values,
        "retained_until": values["expires_at"],
        "expires_at": math.ceil(receipt.expires_at.timestamp()),
    }


def event_receipt_from_item(item: Mapping[str, Any]) -> ExternalProviderEventReceipt:
    return ExternalProviderEventReceipt.model_validate(
        {**listed_values(item, RECEIPT_FIELDS), "expires_at": item["retained_until"]}
    )


def open_checkout_to_item(checkout: OpenCheckout) -> Item:
    return {
        **_KEYS.open_checkout(checkout.tenant_id),
        "entity_type": "billing_open_checkout",
        "tenant_id": checkout.tenant_id,
        "session_id": checkout.session_id,
        "plan_version_id": checkout.plan_version_id,
        "billing_interval": checkout.interval.value,
        "billing_currency": checkout.currency.value,
        "url": checkout.url,
        "session_expires_at": canonical_timestamp_key(checkout.expires_at),
        "schema_version": 1,
    }


def open_checkout_from_item(item: Mapping[str, Any]) -> OpenCheckout:
    return OpenCheckout(
        session_id=item["session_id"],
        tenant_id=item["tenant_id"],
        plan_version_id=item["plan_version_id"],
        interval=BillingInterval(item["billing_interval"]),
        currency=BillingCurrency(item["billing_currency"]),
        url=item["url"],
        expires_at=datetime.fromisoformat(item["session_expires_at"]),
    )


def plan_version_to_item(plan: EnterprisePlanVersion) -> Item:
    document = EnterprisePlanVersion.model_validate(plan.model_dump(mode="json")).model_dump(
        mode="json"
    )
    return {
        **_KEYS.plan_version(plan.plan_key.value, plan.version),
        "entity_type": "plan_version",
        "plan_version_id": plan.plan_version_id,
        "document": document,
        "digest": plan.digest,
        "schema_version": 1,
    }


def plan_version_from_item(item: Mapping[str, Any]) -> EnterprisePlanVersion:
    plan = parse_enterprise_plan_version(item["document"])
    if (plan.plan_version_id, plan.digest) != (item["plan_version_id"], item["digest"]):
        raise ValueError("the stored PlanVersion does not match its digest")
    return plan


def billing_audit_to_item(event: BillingAuditEvent) -> Item:
    values = closed_values(BillingAuditEvent, event, AUDIT_FIELDS)
    occurred_at = values.pop("occurred_at")
    return {
        "PK": f"{_KEYS.tenant_partition(event.tenant_id)}#MONTH#{event.occurred_at:%Y-%m}",
        "SK": f"{occurred_at}#{event.event_id}",
        "entity_type": "audit_event",
        **values,
        "created_at": occurred_at,
        "expires_at": math.ceil((event.occurred_at + BILLING_AUDIT_RETENTION).timestamp()),
    }


def _site_counts(item: Mapping[str, Any]) -> bool:
    return counts_site(SiteStatus(item["status"]))


def _device_counts(item: Mapping[str, Any]) -> bool:
    return counts_device(device_status_from_legacy(str(item.get("status", "active"))))


def _component_counts(item: Mapping[str, Any]) -> bool:
    return counts_component(ComponentStatus(item["status"]))


def _connector_account_counts(item: Mapping[str, Any]) -> bool:
    return counts_connector_account(IntegrationAccountStatus(item["status"]), item["provider_key"])


def _alert_rule_counts(item: Mapping[str, Any]) -> bool:
    return counts_alert_rule(str(item.get("status", "active")), enabled=item["enabled"])


COUNTED_ROWS: Mapping[QuotaDimension, tuple[str, Callable[[Mapping[str, Any]], bool]]] = (
    MappingProxyType(
        {
            QuotaDimension.SITES: (DynamoV2KeyBuilder.SITE_PREFIX, _site_counts),
            QuotaDimension.DEVICES: (DynamoV2KeyBuilder.DEVICE_PREFIX, _device_counts),
            QuotaDimension.COMPONENTS: (DynamoV2KeyBuilder.COMPONENT_PREFIX, _component_counts),
            QuotaDimension.CONNECTOR_ACCOUNTS: (
                DynamoV2KeyBuilder.INTEGRATION_ACCOUNT_PREFIX,
                _connector_account_counts,
            ),
            QuotaDimension.ACTIVE_ALERT_RULES: (ALERT_RULE_PREFIX, _alert_rule_counts),
        }
    )
)


def _require_pair(account: BillingAccount, snapshot: EntitlementSnapshot) -> None:
    if (account.tenant_id, account.plan_version_id, account.facts) != (
        snapshot.tenant_id,
        snapshot.plan_version_id,
        snapshot.facts,
    ):
        raise ValueError("the entitlement snapshot does not describe the billing account")


class DynamoBillingRepository(DynamoV2RepositoryBase):
    def __init__(
        self,
        table_name: str,
        client: Any,
        *,
        audit_table_name: str,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        super().__init__(table_name, client, clock=clock)
        self.audit_table_name = audit_table_name
        self.usage = UsageCounterActions(table_name)

    async def get_entitlement_snapshot(
        self, tenant_id: str, *, consistent: bool = False
    ) -> EntitlementSnapshot | None:
        item = await self.get_item(_KEYS.entitlements(tenant_id), consistent=consistent)
        return None if item is None else entitlement_snapshot_from_item(item)

    async def get_billing_account(self, tenant_id: str) -> BillingAccount | None:
        item = await self.get_item(_KEYS.account(tenant_id), consistent=True)
        return None if item is None else billing_account_from_item(item)

    def new_account_actions(
        self,
        account: BillingAccount,
        snapshot: EntitlementSnapshot,
        audit: BillingAuditEvent | None = None,
    ) -> list[dict[str, Any]]:
        _require_pair(account, snapshot)
        if account.provider_customer_id is not None:
            raise ValueError(
                "a new account has no provider customer; link it through link_provider_customer"
            )
        registered = {
            **_KEYS.billed_tenant(account.tenant_id),
            "entity_type": "billed_tenant",
            "tenant_id": account.tenant_id,
            "created_at": canonical_timestamp_key(account.created_at),
            "schema_version": 1,
        }
        return [
            {"Put": self.put_new_request(billing_account_to_item(account))},
            {"Put": self.put_new_request(entitlement_snapshot_to_item(snapshot))},
            {"Put": self.put_new_request(registered)},
            *self._audit_actions(account.tenant_id, audit),
        ]

    async def create_billing_account(
        self,
        account: BillingAccount,
        snapshot: EntitlementSnapshot,
        *,
        audit: BillingAuditEvent | None = None,
    ) -> None:
        await self._commit(self.new_account_actions(account, snapshot, audit))

    async def save_billing_account(
        self,
        account: BillingAccount,
        snapshot: EntitlementSnapshot,
        *,
        expected_version: int,
        audit: BillingAuditEvent | None = None,
    ) -> BillingAccount:
        _require_pair(account, snapshot)
        saved = account.model_copy(update={"version": expected_version + 1})
        actions = [
            {"Put": self._account_put(saved, expected_version)},
            {"Put": self._snapshot_put(snapshot)},
            *self._audit_actions(account.tenant_id, audit),
        ]
        try:
            await self._commit(actions)
        except DynamoConditionalConflict:
            stored = await self.get_billing_account(account.tenant_id)
            if (
                stored is not None
                and stored.version == expected_version
                and stored.provider_customer_id != account.provider_customer_id
            ):
                raise ValueError("a save does not change the provider customer") from None
            raise
        return saved

    async def link_provider_customer(
        self,
        tenant_id: str,
        provider: str,
        provider_customer_id: str,
        *,
        expected_version: int,
        audit: BillingAuditEvent | None = None,
    ) -> BillingAccount:
        audit_actions = self._audit_actions(tenant_id, audit)
        account = await self.get_billing_account(tenant_id)
        if account is None or account.version != expected_version:
            raise ConflictError("the billing account changed")
        if account.provider_customer_id is not None:
            raise ConflictError("the tenant is already linked to a provider customer")
        linked = BillingAccount.model_validate(
            {
                **dict(account),
                "provider_customer_id": provider_customer_id,
                "version": expected_version + 1,
            }
        )
        lookup = {
            **_KEYS.provider_customer(provider, provider_customer_id),
            "entity_type": "billing_customer_lookup",
            "tenant_id": tenant_id,
            "provider": provider,
            "provider_customer_id": provider_customer_id,
            "schema_version": 1,
        }
        await self._commit(
            [
                {
                    "Put": self.put_request(
                        billing_account_to_item(linked),
                        condition=(
                            "#version = :expected_version AND attribute_not_exists(#customer)"
                        ),
                        names={"#version": "version", "#customer": "provider_customer_id"},
                        values={":expected_version": expected_version},
                    )
                },
                {"Put": self.put_new_request(lookup)},
                *audit_actions,
            ]
        )
        return linked

    async def find_customer_tenant(self, provider: str, provider_customer_id: str) -> str | None:
        key = _KEYS.provider_customer(provider, provider_customer_id)
        item = await self.get_item(key, consistent=True)
        return None if item is None else str(item["tenant_id"])

    async def list_billed_tenants(self, *, cursor: str | None, limit: int) -> TenantPage:
        if limit < 1:
            raise ValueError("limit must be at least 1")
        after = _KEYS.TENANT_PREFIX if cursor is None else _KEYS.billed_tenant(cursor)["SK"]
        rows = await to_thread(
            self._query,
            "PK = :pk AND SK > :sk_lower",
            {":pk": _KEYS.REGISTRY_PARTITION, ":sk_lower": after},
            consistent=True,
            limit=limit + 1,
        )
        page = tuple(str(row["tenant_id"]) for row in rows[:limit])
        return TenantPage(page, page[-1] if len(rows) > limit else None)

    async def get_usage_counter(
        self, tenant_id: str, dimension: QuotaDimension
    ) -> UsageCounter | None:
        item = await self.get_item(_KEYS.usage_counter(tenant_id, dimension), consistent=True)
        return None if item is None else usage_counter_from_item(item)

    async def measure_usage(self, tenant_id: str, dimension: QuotaDimension) -> UsageMeasurement:
        counter = await self.get_usage_counter(tenant_id, dimension)
        prefix, counts = COUNTED_ROWS[dimension]
        rows = await self.query_prefix(_KEYS.tenant_partition(tenant_id), prefix, consistent=True)
        return UsageMeasurement(counter, sum(counts(row) for row in rows))

    async def save_recount(
        self,
        tenant_id: str,
        dimension: QuotaDimension,
        *,
        read_version: int | None,
        counted: int,
        audit: BillingAuditEvent | None = None,
    ) -> UsageCounter:
        counter = UsageCounter(
            tenant_id=tenant_id,
            dimension=dimension,
            used=counted,
            initialized=True,
            version=1 if read_version is None else read_version + 1,
        )
        item = usage_counter_to_item(counter)
        put = (
            self.put_new_request(item)
            if read_version is None
            else self.put_versioned_request(item, read_version)
        )
        await self._commit([{"Put": put}, *self._audit_actions(tenant_id, audit)])
        return counter

    async def record_event_receipt(self, receipt: ExternalProviderEventReceipt) -> bool:
        try:
            await self._commit([{"Put": self.put_new_request(event_receipt_to_item(receipt))}])
        except DynamoConditionalConflict:
            return False
        return True

    async def settle_event_receipt(self, receipt: ExternalProviderEventReceipt) -> None:
        put = self.put_request(
            event_receipt_to_item(receipt),
            condition="attribute_exists(PK) AND #status <> :processed",
            names={"#status": "status"},
            values={":processed": ProviderEventStatus.PROCESSED.value},
        )
        try:
            await self._commit([{"Put": put}])
        except DynamoConditionalConflict:
            stored = await self.get_event_receipt(receipt.provider, receipt.event_id)
            if stored is None:
                raise NotFoundError("the provider event has no receipt") from None
            if stored != receipt:
                raise

    async def get_event_receipt(
        self, provider: str, event_id: str
    ) -> ExternalProviderEventReceipt | None:
        item = await self.get_item(_KEYS.event_receipt(provider, event_id), consistent=True)
        return None if item is None else event_receipt_from_item(item)

    async def create_enterprise_plan_version(self, plan: EnterprisePlanVersion) -> None:
        await self._commit([{"Put": self.put_new_request(plan_version_to_item(plan))}])

    async def get_plan_version(self, plan_version_id: str) -> PlanVersion | None:
        known = catalog_plan_version(plan_version_id)
        plan_key, _, version = plan_version_id.partition("@")
        if (
            known is not None
            or plan_key != PlanKey.ENTERPRISE.value
            or re.fullmatch(PLAN_VERSION_ID_PATTERN, plan_version_id) is None
        ):
            return known
        item = await self.get_item(_KEYS.plan_version(plan_key, int(version)), consistent=True)
        return None if item is None else plan_version_from_item(item)

    async def get_open_checkout(self, tenant_id: str) -> OpenCheckout | None:
        item = await self.get_item(_KEYS.open_checkout(tenant_id), consistent=True)
        return None if item is None else open_checkout_from_item(item)

    async def replace_open_checkout(
        self, checkout: OpenCheckout, *, expected_session_id: str | None
    ) -> None:
        item = open_checkout_to_item(checkout)
        put = (
            self.put_new_request(item)
            if expected_session_id is None
            else self.put_request(
                item,
                condition="#session_id = :expected_session_id",
                names={"#session_id": "session_id"},
                values={":expected_session_id": expected_session_id},
            )
        )
        await self._commit([{"Put": put}])

    def _account_put(self, account: BillingAccount, expected_version: int) -> dict[str, Any]:
        customer = account.provider_customer_id
        same_customer = (
            "attribute_not_exists(#customer)" if customer is None else "#customer = :customer"
        )
        values: dict[str, Any] = {":expected_version": expected_version}
        if customer is not None:
            values[":customer"] = customer
        return self.put_request(
            billing_account_to_item(account),
            condition=f"#version = :expected_version AND {same_customer}",
            names={"#version": "version", "#customer": "provider_customer_id"},
            values=values,
        )

    def _snapshot_put(self, snapshot: EntitlementSnapshot) -> dict[str, Any]:
        item = entitlement_snapshot_to_item(snapshot)
        return self.put_request(
            item,
            condition=(
                "#snapshot_version < :snapshot_version OR (#snapshot_version = :snapshot_version "
                "AND #plan_version_id = :plan_version_id AND #facts = :facts)"
            ),
            names={f"#{name}": name for name in ("snapshot_version", "plan_version_id", "facts")},
            values={
                f":{name}": item[name] for name in ("snapshot_version", "plan_version_id", "facts")
            },
        )

    def _audit_actions(
        self, tenant_id: str, audit: BillingAuditEvent | None
    ) -> list[dict[str, Any]]:
        if audit is None:
            return []
        if audit.tenant_id != tenant_id:
            raise ValueError("the audit event belongs to another tenant")
        return [
            {
                "Put": {
                    "TableName": self.audit_table_name,
                    "Item": self.serialize_item(billing_audit_to_item(audit)),
                    "ConditionExpression": "attribute_not_exists(PK)",
                }
            }
        ]

    async def _commit(self, actions: Sequence[Mapping[str, Any]]) -> None:
        await commit_transaction(partial(self.transact_write, actions))
