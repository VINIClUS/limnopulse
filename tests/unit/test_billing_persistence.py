import asyncio
import random
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from botocore.exceptions import ClientError, ConnectionClosedError, ReadTimeoutError
from hypothesis import given
from hypothesis import strategies as st
from pydantic import ValidationError, create_model

from limnopulse_core.adapters import dynamodb_billing as adapter
from limnopulse_core.adapters import dynamodb_sms_budget as sms_adapter
from limnopulse_core.adapters.billing_keys import BillingKeyBuilder
from limnopulse_core.adapters.dynamodb_billing_requests import DynamoBillingRequestRepository
from limnopulse_core.adapters.dynamodb_usage import (
    UsageChange,
    UsageCounterActions,
    usage_counter_from_item,
    usage_counter_to_item,
)
from limnopulse_core.adapters.transaction_retry import (
    CONFLICT_ATTEMPTS,
    CONFLICT_CAP_SECONDS,
    CONFLICT_MAX_WAIT_SECONDS,
    commit_transaction,
    conflict_backoff_seconds,
    is_pure_transaction_conflict,
    retry_transaction_conflicts,
)
from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.assets import SiteStatus
from limnopulse_core.domain.billing import (
    COUNTED_DIMENSIONS,
    BillingAccount,
    BillingBasis,
    BillingCurrency,
    BillingFacts,
    BillingInterval,
    BillingStatus,
    EnforcementMode,
    EntitlementSnapshot,
    ExternalProviderEventReceipt,
    ProviderEventStatus,
    StopKind,
    SubscriptionEnd,
    UsageCounter,
    open_account,
    project_snapshot,
)
from limnopulse_core.domain.billing_audit import BillingAuditActor, BillingAuditEvent
from limnopulse_core.domain.counted_resources import (
    counts_alert_rule,
    counts_component,
    counts_connector_account,
    counts_device,
    counts_site,
    net_change,
)
from limnopulse_core.domain.devices_v2 import ComponentStatus, DeviceStatus
from limnopulse_core.domain.integrations import IntegrationAccountStatus
from limnopulse_core.domain.plans import LAUNCH_CATALOG, PlanVersion, parse_enterprise_plan_version
from limnopulse_core.domain.sms_budget import (
    SmsBudgetPeriod,
    SmsReservation,
    SmsReservationState,
)
from limnopulse_core.domain.v2_common import QuotaDimension
from limnopulse_core.repositories.billing import OpenCheckout
from limnopulse_core.repositories.billing_requests import ProviderKeyPurpose
from tests.support.billing_contract_kits import audit_event
from tests.support.billing_dynamo_kits import (
    PERIOD,
    DynamoWorld,
    subscribed,
)
from tests.support.billing_strategies import TENANT, billing_facts, day, days
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient

KEYS = BillingKeyBuilder()
RECEIPT = ExternalProviderEventReceipt(
    provider="provider",
    event_id="evt_1",
    event_type="invoice.paid",
    status=ProviderEventStatus.RECEIVED,
    received_at=day(0),
    expires_at=day(30),
)
ACCOUNT = open_account(TENANT, EnforcementMode.ENFORCE, day(0))
SNAPSHOT = project_snapshot(ACCOUNT, None, day(0))
FORBIDDEN_FIELDS: dict[str, object] = {
    "raw_event": {"id": "evt_1"},
    "raw_customer": {"id": "cus_1"},
    "raw_payment": {"id": "pi_1"},
    "raw_invoice": {"id": "in_1"},
    "raw_subscription": {"id": "sub_1"},
    "payload": "{}",
    "customer_email": "someone@example.com",
    "customer_name": "Someone",
    "customer_phone": "+5511999999999",
    "customer_address": "Street 1",
    "customer_tax_id": "00000000000",
    "card_last4": "4242",
    "limits": {"sites_max": 1},
    "error_message": "free text",
}
ROW_ATTRIBUTES = {"PK", "SK", "entity_type", "schema_version", "tenant_id"}
UNRECORDED_ROWS: dict[str, set[str]] = {
    "billed_tenant": {"created_at"},
    "billing_customer_lookup": {"provider", "provider_customer_id"},
    "billing_open_checkout": {
        "session_id",
        "plan_version_id",
        "billing_interval",
        "billing_currency",
        "url",
        "session_expires_at",
    },
    "billing_provider_key": {"version"},
    "plan_version": {"plan_version_id", "document", "digest"},
    "usage_counter": {"dimension", "used", "initialized", "version"},
}
CODECS: dict[str, tuple[Any, Callable[[Any], dict[str, Any]]]] = {
    "account": (ACCOUNT, adapter.billing_account_to_item),
    "snapshot": (SNAPSHOT, adapter.entitlement_snapshot_to_item),
    "receipt": (RECEIPT, adapter.event_receipt_to_item),
    "audit": (audit_event(), adapter.billing_audit_to_item),
}


def _world() -> DynamoWorld:
    return DynamoWorld(IngestionDynamoClient(), "LimnopulseDomain", "LimnopulseAudit")


def _cancelled(*codes: str) -> ClientError:
    return ClientError(
        {
            "Error": {"Code": "TransactionCanceledException", "Message": "cancelled"},
            "CancellationReasons": [{"Code": code} for code in codes],
        },
        "TransactWriteItems",
    )


CONFLICT = _cancelled("None", "TransactionConflict")
SINGLE_CONFLICT = ClientError(
    {"Error": {"Code": "TransactionConflictException", "Message": "conflict"}}, "PutItem"
)
NOT_RETRIED = (
    _cancelled("ConditionalCheckFailed", "None"),
    _cancelled("ConditionalCheckFailed", "TransactionConflict"),
    _cancelled("ThrottlingError", "TransactionConflict"),
    _cancelled("None", "None"),
    ClientError({"Error": {"Code": "ValidationException", "Message": "bad"}}, "PutItem"),
    ClientError({"Error": {"Code": "TransactionCanceledException", "Message": ""}}, "Write"),
    _cancelled("ThrottlingError"),
    _cancelled("ValidationError", "TransactionConflict"),
    ClientError(
        {
            "Error": {"Code": "TransactionCanceledException", "Message": ""},
            "CancellationReasons": [{}, {"Code": "TransactionConflict"}],
        },
        "TransactWriteItems",
    ),
    ClientError({"Error": {"Code": "ThrottlingException", "Message": ""}}, "Write"),
    ClientError(
        {"Error": {"Code": "ProvisionedThroughputExceededException", "Message": ""}}, "Write"
    ),
)
UNKNOWN_OUTCOMES = (
    ReadTimeoutError(endpoint_url="http://127.0.0.1"),
    ConnectionClosedError(endpoint_url="http://127.0.0.1"),
    ClientError({"Error": {"Code": "InternalServerError", "Message": ""}}, "Write"),
    ClientError({"Error": {"Code": "TransactionInProgressException", "Message": ""}}, "Write"),
)


@pytest.mark.parametrize("field", FORBIDDEN_FIELDS)
@pytest.mark.parametrize("codec", CODECS)
def test_no_forbidden_field_reaches_an_item(codec: str, field: str) -> None:
    record, to_item = CODECS[codec]
    smuggled = record.model_copy(update={field: FORBIDDEN_FIELDS[field]})

    with pytest.raises(ValidationError):
        to_item(smuggled)
    with pytest.raises(ValidationError):
        type(record).model_validate({**dict(record), field: FORBIDDEN_FIELDS[field]})


@pytest.mark.asyncio
async def test_the_rows_without_a_record_have_a_closed_set_of_attributes() -> None:
    client = IngestionDynamoClient()
    repository = DynamoBillingRequestRepository(
        "LimnopulseDomain", client, audit_table_name="LimnopulseAudit"
    )
    await repository.create_billing_account(ACCOUNT, SNAPSHOT)
    await repository.link_provider_customer(TENANT, "stripe", "cus_1", expected_version=1)
    checkout = OpenCheckout(
        session_id="cs_1",
        tenant_id=TENANT,
        plan_version_id="farm@1",
        interval=BillingInterval.MONTH,
        currency=BillingCurrency.BRL,
        url="https://checkout.example/cs_1",
        expires_at=day(1),
    )
    await repository.replace_open_checkout(checkout, expected_session_id=None)
    await repository.advance_key_attempt(TENANT, ProviderKeyPurpose.CUSTOMER, spent=1)
    await repository.save_recount(TENANT, QuotaDimension.SITES, read_version=None, counted=1)
    listed = LAUNCH_CATALOG[2].model_dump(mode="json")
    enterprise = {**listed, "plan_key": "enterprise", "version": 1}
    await repository.create_enterprise_plan_version(parse_enterprise_plan_version(enterprise))

    rows = {str(row["entity_type"]): set(row) - ROW_ATTRIBUTES for row in client.items.values()}

    assert {name: rows[name] for name in UNRECORDED_ROWS} == UNRECORDED_ROWS
    assert set(rows) - set(UNRECORDED_ROWS) == {"billing_account", "entitlement_snapshot"}


@pytest.mark.parametrize("field", FORBIDDEN_FIELDS)
def test_no_forbidden_field_hides_in_the_facts(field: str) -> None:
    facts = ACCOUNT.facts.model_copy(update={field: FORBIDDEN_FIELDS[field]})

    with pytest.raises(ValidationError):
        adapter.billing_account_to_item(ACCOUNT.model_copy(update={"facts": facts}))
    with pytest.raises(ValidationError):
        adapter.entitlement_snapshot_to_item(SNAPSHOT.model_copy(update={"facts": facts}))


def test_a_field_added_to_a_record_is_refused_until_it_is_listed() -> None:
    wider = create_model("Wider", __base__=BillingAccount, note=(str, "free text"))

    with pytest.raises(ValueError, match="closed list"):
        adapter.closed_values(wider, wider(**dict(ACCOUNT)), adapter.ACCOUNT_FIELDS)


@pytest.mark.parametrize(
    ("model", "fields"),
    [
        (BillingAccount, adapter.ACCOUNT_FIELDS),
        (EntitlementSnapshot, adapter.SNAPSHOT_FIELDS),
        (BillingFacts, adapter.FACT_FIELDS),
        (ExternalProviderEventReceipt, adapter.RECEIPT_FIELDS),
        (BillingAuditEvent, adapter.AUDIT_FIELDS),
        (SmsBudgetPeriod, sms_adapter.PERIOD_FIELDS),
        (SmsReservation, sms_adapter.RESERVATION_FIELDS),
    ],
)
def test_the_closed_lists_are_the_fields_of_the_records(
    model: type[BillingAccount], fields: tuple[str, ...]
) -> None:
    assert set(fields) == set(model.model_fields)
    assert len(fields) == len(set(fields))


@given(days(), days(), st.integers(0, 999_999), st.integers(1, 10**9))
def test_accounts_and_snapshots_round_trip(
    created: Any, paid: Any, microsecond: int, version: int
) -> None:
    created = created + timedelta(microseconds=microsecond)
    account = open_account(TENANT, EnforcementMode.AUDIT, created).model_copy(
        update={"version": version, "reconciled_at": paid, "provider_customer_id": "cus_1"}
    )
    snapshot = project_snapshot(account, None, created)

    account_item = adapter.billing_account_to_item(account)
    snapshot_item = adapter.entitlement_snapshot_to_item(snapshot)
    assert adapter.billing_account_from_item(account_item) == account
    assert adapter.entitlement_snapshot_from_item(snapshot_item) == snapshot
    newer = {**account_item, "written_by_a_newer_version": 1}
    assert adapter.billing_account_from_item(newer) == account


INSTANTS = st.datetimes(datetime(1970, 1, 2), datetime(8999, 1, 1), timezones=st.just(UTC))
OPTIONAL_INSTANTS = st.none() | INSTANTS
SAFE_IDS = st.from_regex(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,40}", fullmatch=True)
PROVIDER_IDS = st.from_regex(r"[A-Za-z0-9_-]{1,40}", fullmatch=True)
PLAN_IDS = st.sampled_from(["farm@1", "pro@1", "enterprise@999999"])
AMOUNTS = st.integers(0, 10**12)


@st.composite
def subscription_accounts(draw: st.DrawFn) -> BillingAccount:
    ended, stopped = draw(OPTIONAL_INSTANTS), draw(OPTIONAL_INSTANTS)
    facts = BillingFacts(
        basis=BillingBasis.SUBSCRIPTION,
        trial_started_at=draw(OPTIONAL_INSTANTS),
        plan_assigned_at=draw(OPTIONAL_INSTANTS),
        subscribed_at=draw(INSTANTS),
        last_payment_at=draw(INSTANTS),
        paid_through=draw(INSTANTS),
        ended_at=ended,
        end_reason=None if ended is None else draw(st.sampled_from(SubscriptionEnd)),
        unpaid_at=draw(OPTIONAL_INSTANTS),
        settled_at=draw(OPTIONAL_INSTANTS),
        notice_at=draw(OPTIONAL_INSTANTS),
        stopped_at=stopped,
        stop_kind=None if stopped is None else draw(st.sampled_from(StopKind)),
    )
    return BillingAccount(
        tenant_id=draw(SAFE_IDS),
        plan_version_id=draw(PLAN_IDS),
        provider_customer_id=draw(PROVIDER_IDS),
        provider_subscription_id=draw(PROVIDER_IDS),
        provider_price_id=draw(PROVIDER_IDS),
        billing_interval=draw(st.sampled_from(BillingInterval)),
        billing_currency=draw(st.sampled_from(BillingCurrency)),
        facts=facts,
        reconciled_at=draw(OPTIONAL_INSTANTS),
        created_at=draw(INSTANTS),
        updated_at=draw(INSTANTS),
        version=draw(st.integers(1, 10**9)),
    )


def _through_dynamodb(item: dict[str, Any]) -> dict[str, Any]:
    store = _world().store()
    return store.deserialize_item(store.serialize_item(item))


@given(subscription_accounts())
def test_a_subscription_account_and_its_snapshot_round_trip(account: BillingAccount) -> None:
    snapshot = project_snapshot(account, None, account.updated_at)
    item = _through_dynamodb(adapter.billing_account_to_item(account))
    projected = _through_dynamodb(adapter.entitlement_snapshot_to_item(snapshot))

    assert adapter.billing_account_from_item(item) == account
    assert adapter.entitlement_snapshot_from_item(projected) == snapshot


@given(
    st.builds(
        ExternalProviderEventReceipt,
        provider=st.just("provider"),
        event_id=PROVIDER_IDS,
        event_type=st.just("invoice.paid"),
        tenant_id=st.none() | SAFE_IDS,
        provider_customer_id=st.none() | PROVIDER_IDS,
        provider_subscription_id=st.none() | PROVIDER_IDS,
        status=st.sampled_from(ProviderEventStatus),
        reconciliation_version=st.none() | st.integers(1, 10**9),
        received_at=INSTANTS,
        expires_at=INSTANTS,
        error_code=st.none() | st.just("provider_unavailable"),
    )
)
def test_a_receipt_round_trips_and_its_ttl_is_never_early(
    receipt: ExternalProviderEventReceipt,
) -> None:
    item = _through_dynamodb(adapter.event_receipt_to_item(receipt))

    assert adapter.event_receipt_from_item(item) == receipt
    assert 0 <= item["expires_at"] - receipt.expires_at.timestamp() < 1


@given(
    st.builds(
        OpenCheckout,
        session_id=PROVIDER_IDS,
        tenant_id=SAFE_IDS,
        plan_version_id=PLAN_IDS,
        interval=st.sampled_from(BillingInterval),
        currency=st.sampled_from(BillingCurrency),
        url=st.text(min_size=1),
        expires_at=INSTANTS,
    )
)
def test_a_checkout_round_trips(checkout: OpenCheckout) -> None:
    item = _through_dynamodb(adapter.open_checkout_to_item(checkout))

    assert adapter.open_checkout_from_item(item) == checkout
    assert "expires_at" not in item


@given(st.sampled_from(LAUNCH_CATALOG), st.integers(1, 999_999), st.integers(0, 10**9))
def test_a_contract_plan_round_trips(source: PlanVersion, version: int, sites: int) -> None:
    document = source.model_dump(mode="json")
    entitlements = {**document["entitlements"], "sites_max": sites}
    plan = parse_enterprise_plan_version(
        {"plan_key": "enterprise", "version": version, "entitlements": entitlements}
    )

    assert (
        adapter.plan_version_from_item(_through_dynamodb(adapter.plan_version_to_item(plan)))
        == plan
    )


@given(
    st.builds(
        SmsBudgetPeriod,
        tenant_id=SAFE_IDS,
        period=st.just(PERIOD),
        plan_version_id=PLAN_IDS,
        snapshot_version=st.integers(1, 10**9),
        currency=st.just("USD"),
        message_limit=AMOUNTS,
        monetary_limit_minor=AMOUNTS,
        max_price_per_message_minor=AMOUNTS,
        calls_reserved=AMOUNTS,
        calls_started=AMOUNTS,
        monetary_reserved_minor=AMOUNTS,
        monetary_settled_minor=AMOUNTS,
        monetary_released_minor=AMOUNTS,
        version=st.integers(1, 10**9),
    ),
    st.builds(
        SmsReservation,
        reservation_id=SAFE_IDS,
        tenant_id=SAFE_IDS,
        period=st.just(PERIOD),
        amount_minor=st.integers(1, 10**12),
        state=st.sampled_from(SmsReservationState),
        settled_minor=st.none() | AMOUNTS,
    ),
)
def test_the_sms_records_round_trip(period: SmsBudgetPeriod, reservation: SmsReservation) -> None:
    period_item = _through_dynamodb(sms_adapter.sms_period_to_item(period))
    reservation_item = _through_dynamodb(sms_adapter.sms_reservation_to_item(reservation))

    assert sms_adapter.sms_period_from_item(period_item) == period
    assert sms_adapter.sms_reservation_from_item(reservation_item) == reservation


KEY_BUILDERS: dict[str, Callable[[str, str], dict[str, str]]] = {
    "account": lambda first, _: KEYS.account(first),
    "entitlements": lambda first, _: KEYS.entitlements(first),
    "checkout": lambda first, _: KEYS.open_checkout(first),
    "registry": lambda first, _: KEYS.billed_tenant(first),
    "sms_budget": lambda first, _: KEYS.sms_budget(first, PERIOD),
    "sms_reservation": lambda first, second: KEYS.sms_reservation(first, PERIOD, second),
    "customer": KEYS.provider_customer,
    "receipt": KEYS.event_receipt,
}
ONE_PART = {"account", "entitlements", "checkout", "registry", "sms_budget"}
KEY_INPUTS = st.tuples(
    st.sampled_from(sorted(KEY_BUILDERS)),
    st.sampled_from(["a", "b", "a:b", "META"]) | SAFE_IDS,
    st.sampled_from(["a", "b", "b:a", "META"]) | SAFE_IDS,
)


@given(KEY_INPUTS, KEY_INPUTS)
def test_distinct_identities_have_distinct_keys(
    one: tuple[str, str, str], other: tuple[str, str, str]
) -> None:
    identities = [item[:2] if item[0] in ONE_PART else item for item in (one, other)]
    keys = [KEY_BUILDERS[kind](first, second) for kind, first, second in (one, other)]

    assert (keys[0] == keys[1]) is (identities[0] == identities[1])


@given(st.sampled_from(COUNTED_DIMENSIONS), st.integers(-(10**6), 10**6), st.booleans())
def test_counters_round_trip(dimension: QuotaDimension, used: int, initialized: bool) -> None:
    counter = UsageCounter(
        tenant_id=TENANT, dimension=dimension, used=used, initialized=initialized, version=3
    )

    assert usage_counter_from_item(usage_counter_to_item(counter)) == counter


def test_the_keys_are_the_published_ones() -> None:
    tenant = "TENANT#t1"
    assert KEYS.account("t1") == {"PK": tenant, "SK": "BILLING#ACCOUNT"}
    assert KEYS.entitlements("t1") == {"PK": tenant, "SK": "BILLING#ENTITLEMENTS"}
    assert KEYS.usage_counter("t1", QuotaDimension.SITES) == {"PK": tenant, "SK": "USAGE#sites"}
    assert KEYS.sms_budget("t1", PERIOD) == {"PK": tenant, "SK": "SMS_BUDGET#2027-01"}
    assert KEYS.sms_reservation("t1", PERIOD, "r1") == {
        "PK": tenant,
        "SK": "SMS_RESERVATION#2027-01#r1",
    }
    assert KEYS.open_checkout("t1") == {"PK": tenant, "SK": "BILLING#CHECKOUT"}
    assert KEYS.provider_customer("p", "c") == {"PK": "BILLING_CUSTOMER#p#c", "SK": "META"}
    assert KEYS.event_receipt("p", "e") == {"PK": "BILLING_EVENT#p#e", "SK": "META"}
    assert KEYS.plan_version("enterprise", 12) == {"PK": "PLAN#enterprise", "SK": "VERSION#000012"}
    assert KEYS.billed_tenant("t1") == {"PK": "BILLING#TENANTS", "SK": tenant}


@pytest.mark.parametrize(
    "build",
    [
        lambda: KEYS.account(""),
        lambda: KEYS.account("t#1"),
        lambda: KEYS.provider_customer("p#", "c"),
        lambda: KEYS.event_receipt("p", "e#1"),
        lambda: KEYS.sms_budget("t1", "2027-13"),
        lambda: KEYS.sms_reservation("t1", PERIOD, "r#1"),
        lambda: KEYS.plan_version("enterprise", 0),
        lambda: KEYS.plan_version("enterprise", 1_000_000),
        lambda: KEYS.usage_counter("t1", QuotaDimension.ASSETS),
    ],
)
def test_an_ambiguous_key_is_refused(build: Callable[[], object]) -> None:
    with pytest.raises(ValueError):
        build()


def test_the_counted_predicates() -> None:
    assert {item for item in SiteStatus if counts_site(item)} == {SiteStatus.ACTIVE}
    assert {item for item in DeviceStatus if not counts_device(item)} == {
        DeviceStatus.DECOMMISSIONED
    }
    assert {item for item in ComponentStatus if counts_component(item)} == {ComponentStatus.ACTIVE}
    revoked = IntegrationAccountStatus.REVOKED
    for status in IntegrationAccountStatus:
        assert counts_connector_account(status, "tuya") is (status is not revoked)
        assert not counts_connector_account(status, "mqtt_direct")
    assert counts_alert_rule("active", enabled=True)
    assert not counts_alert_rule("active", enabled=False)
    assert not counts_alert_rule("replaced", enabled=True)


@given(st.booleans(), st.booleans())
def test_the_net_change_is_the_difference(before: bool, after: bool) -> None:
    assert net_change(before=before, after=after) == -net_change(before=after, after=before)
    assert (net_change(before=before, after=after) == 1) is (after and not before)


@pytest.mark.asyncio
async def test_a_recount_reads_only_the_rows_of_its_dimension() -> None:
    world = _world()
    rows = (
        ("SITE#s1", {"status": "active"}),
        ("SITE#s2", {"status": "archived"}),
        ("ASSET#a1", {"status": "active"}),
        ("POND#p1", {"status": "active"}),
        ("DEVICE#d1", {}),
        ("DEVICE#d2", {"status": "unknown-legacy"}),
        ("DEVICE#d3", {"status": "suspended"}),
        ("DEVICE#d4", {"status": "decommissioned"}),
        ("DEVICE_INTEGRATION#i1", {"status": "active"}),
        ("COMPONENT#c1", {"status": "active"}),
        ("COMPONENT#c2", {"status": "replaced"}),
        ("INTEGRATION_ACCOUNT#x1", {"status": "pending", "provider_key": "tuya"}),
        ("INTEGRATION_ACCOUNT#x2", {"status": "active", "provider_key": "mqtt_direct"}),
        ("INTEGRATION_ACCOUNT#x3", {"status": "revoked", "provider_key": "tuya"}),
        ("ALERT_RULE#r1", {"enabled": True}),
        ("ALERT_RULE#r2", {"enabled": True, "status": "active"}),
        ("ALERT_RULE#r3", {"enabled": False, "status": "active"}),
        ("ALERT_RULE#r4", {"enabled": False, "status": "replaced"}),
    )
    for key, values in rows:
        world.client.seed({"PK": f"TENANT#{TENANT}", "SK": key, **values})
        world.client.seed({"PK": "TENANT#other", "SK": key, **values})
    store = world.store()

    counted = [(await store.measure_usage(TENANT, item)).counted for item in COUNTED_DIMENSIONS]
    assert counted == [1, 3, 1, 1, 2]
    assert all(consistent for _, _, consistent in world.client.reads)
    assert world.client.reads[0][0] == "get_item"


@pytest.mark.asyncio
async def test_every_deciding_read_is_consistent() -> None:
    world = _world()
    store = world.store()
    held = await subscribed(store)
    world.client.reads.clear()
    await store.get_billing_account(TENANT)
    await store.get_usage_counter(TENANT, QuotaDimension.SITES)
    await store.get_sms_ledger(TENANT, PERIOD, "r1")
    await store.get_open_checkout(TENANT)
    await store.get_event_receipt("provider", "evt_1")
    await store.find_customer_tenant("provider", "cus_1")
    await store.get_plan_version("enterprise@3")
    await store.list_billed_tenants(cursor=None, limit=5)
    assert held.snapshot == await store.get_entitlement_snapshot(TENANT, consistent=True)
    assert len(world.client.reads) == 9
    assert all(consistent for _, _, consistent in world.client.reads)

    await store.get_entitlement_snapshot(TENANT)
    assert world.client.reads[-1][2] is False


def _counter_world(counter: UsageCounter | None) -> DynamoWorld:
    world = _world()
    if counter is not None:
        world.client.seed(usage_counter_to_item(counter))
    return world


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("used", "initialized", "net", "admitted"),
    [
        (4, True, 1, True),
        (5, True, 1, False),
        (4, True, 2, False),
        (99, False, 1, True),
        (-3, False, 1, True),
        (None, False, 1, True),
        (99, True, 0, True),
        (99, True, -1, True),
        (0, True, -1, True),
    ],
)
async def test_the_limit_applies_to_a_net_increase_of_an_initialized_counter(
    used: int | None, initialized: bool, net: int, admitted: bool
) -> None:
    devices = QuotaDimension.DEVICES
    counter = (
        None
        if used is None
        else UsageCounter(
            tenant_id=TENANT, dimension=devices, used=used, initialized=initialized, version=7
        )
    )
    store = _counter_world(counter).store()
    starter = await subscribed(store, "starter@1")
    actions = store.usage.change_within_limits(TENANT, [UsageChange(devices, net)], starter)

    if admitted:
        await store.transact_write(actions)
    else:
        with pytest.raises(ConflictError):
            await store.transact_write(actions)
    stored = await store.get_usage_counter(TENANT, devices)
    assert stored is not None
    assert stored.used == (used or 0) + (net if admitted else 0)
    assert stored.version == (0 if used is None else 7) + admitted
    assert stored.initialized is initialized


@pytest.mark.asyncio
async def test_one_transaction_checks_the_snapshot_once_and_last() -> None:
    store = _world().store()
    farm = await subscribed(store)
    changes = [UsageChange(QuotaDimension.SITES, 1), UsageChange(QuotaDimension.DEVICES, 1)]
    actions = store.usage.change_within_limits(TENANT, changes, farm)

    assert [next(iter(action)) for action in actions] == ["Update", "Update", "ConditionCheck"]
    for net in (0, -1):
        mixed = [UsageChange(QuotaDimension.SITES, net), UsageChange(QuotaDimension.DEVICES, 1)]
        built = store.usage.change_within_limits(TENANT, mixed, farm)
        assert built[-1] == actions[-1]
        assert [next(iter(action)) for action in built[:-1]] == ["Update", "Update"]
    releases = [UsageChange(QuotaDimension.SITES, -1), UsageChange(QuotaDimension.DEVICES, 0)]
    released = store.usage.change_within_limits(TENANT, releases, farm)
    assert [next(iter(action)) for action in released] == ["Update", "Update"]
    assert all("ConditionExpression" not in action["Update"] for action in released)
    assert released == store.usage.change(TENANT, releases)


@pytest.mark.asyncio
async def test_the_counter_actions_refuse_an_ambiguous_change() -> None:
    farm = await subscribed(_world().store())
    usage = UsageCounterActions("LimnopulseDomain")
    twice = [UsageChange(QuotaDimension.SITES, 1), UsageChange(QuotaDimension.SITES, -1)]
    for build in (
        lambda: usage.change(TENANT, twice),
        lambda: usage.change_within_limits(TENANT, twice, farm),
        lambda: usage.change_within_limits("other", twice[:1], farm),
        lambda: usage.change(TENANT, [UsageChange(QuotaDimension.ASSETS, 1)]),
    ):
        with pytest.raises(ValueError):
            build()


@pytest.mark.parametrize("error", [CONFLICT, SINGLE_CONFLICT])
def test_a_pure_conflict_is_recognized(error: ClientError) -> None:
    assert is_pure_transaction_conflict(error)


@pytest.mark.asyncio
@pytest.mark.parametrize("error", NOT_RETRIED)
async def test_any_other_failure_is_never_retried(error: ClientError) -> None:
    calls = 0

    async def write() -> None:
        nonlocal calls
        calls += 1
        raise error

    assert not is_pure_transaction_conflict(error)
    with pytest.raises(ClientError) as raised:
        await commit_transaction(write)
    assert raised.value is error
    assert calls == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("error", UNKNOWN_OUTCOMES)
async def test_a_write_of_unknown_outcome_is_never_sent_again(error: Exception) -> None:
    calls = 0

    async def write() -> None:
        nonlocal calls
        calls += 1
        raise error

    with pytest.raises(type(error)) as raised:
        await commit_transaction(write)
    assert raised.value is error
    assert calls == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("failures", range(CONFLICT_ATTEMPTS + 2))
async def test_a_pure_conflict_is_retried_a_bounded_number_of_times(failures: int) -> None:
    calls, slept = 0, []

    async def write() -> str:
        nonlocal calls
        calls += 1
        if calls <= failures:
            raise CONFLICT
        return "written"

    async def sleep(seconds: float) -> None:
        slept.append(seconds)

    async def attempt() -> str:
        return await retry_transaction_conflicts(write, sleep=sleep, random=lambda: 1.0)

    if failures < CONFLICT_ATTEMPTS:
        assert await attempt() == "written"
    else:
        with pytest.raises(ClientError):
            await attempt()
    assert calls == min(failures + 1, CONFLICT_ATTEMPTS)
    assert len(slept) == calls - 1
    assert slept == sorted(slept)
    assert sum(slept) <= CONFLICT_MAX_WAIT_SECONDS + 1e-9
    if failures >= CONFLICT_ATTEMPTS:
        assert sum(slept) == pytest.approx(CONFLICT_MAX_WAIT_SECONDS)


@pytest.mark.asyncio
async def test_a_committed_write_gets_the_whole_budget_and_really_waits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    defaults = retry_transaction_conflicts.__kwdefaults__
    assert defaults == {
        "attempts": CONFLICT_ATTEMPTS,
        "sleep": asyncio.sleep,
        "random": random.random,
    }
    calls, slept = 0, []

    async def write() -> None:
        nonlocal calls
        calls += 1
        raise CONFLICT

    async def sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setitem(defaults, "sleep", sleep)
    with pytest.raises(ConflictError):
        await commit_transaction(write)
    assert calls == CONFLICT_ATTEMPTS
    assert len(slept) == CONFLICT_ATTEMPTS - 1


@pytest.mark.asyncio
async def test_a_retry_needs_an_attempt() -> None:
    with pytest.raises(ValueError):
        await retry_transaction_conflicts(lambda: asyncio.sleep(0), attempts=0)


@given(st.integers(-5, 10_000), st.floats(0, 1, exclude_max=True))
def test_the_backoff_is_bounded(attempt: int, chosen: float) -> None:
    assert 0 <= conflict_backoff_seconds(attempt, random=lambda: chosen) <= CONFLICT_CAP_SECONDS


@given(st.integers(-5, 10_000), st.floats(0, 1))
def test_the_backoff_scales_with_the_jitter(attempt: int, chosen: float) -> None:
    longest = conflict_backoff_seconds(attempt, random=lambda: 1.0)

    assert conflict_backoff_seconds(attempt, random=lambda: chosen) == chosen * longest


@pytest.mark.asyncio
async def test_a_billing_write_survives_a_conflict_and_reports_a_lasting_one() -> None:
    world = _world()
    store = world.store()
    world.client.fail_next("transact_write_items", CONFLICT)
    await subscribed(store)
    for _ in range(CONFLICT_ATTEMPTS):
        world.client.fail_next("transact_write_items", CONFLICT)
    with pytest.raises(ConflictError):
        await store.save_recount(TENANT, QuotaDimension.SITES, read_version=None, counted=1)
    assert await store.get_usage_counter(TENANT, QuotaDimension.SITES) is None


def test_a_new_account_is_linked_only_through_its_own_write() -> None:
    linked = ACCOUNT.model_copy(update={"provider_customer_id": "cus_1"})

    with pytest.raises(ValueError, match="provider customer"):
        _world().store().new_account_actions(linked, SNAPSHOT)


AUDIT_STATES = (
    st.sampled_from([status.value for status in BillingStatus])
    | PLAN_IDS
    | st.integers(-999_999, 999_999).map(str)
)


@given(st.none() | AUDIT_STATES, st.none() | AUDIT_STATES)
def test_an_audit_state_is_a_status_a_plan_or_a_count(
    before: str | None, after: str | None
) -> None:
    item = adapter.billing_audit_to_item(audit_event(before_status=before, after_status=after))

    assert (item.get("before_status"), item.get("after_status")) == (before, after)


@pytest.mark.parametrize("field", ["before_status", "after_status"])
@pytest.mark.parametrize(
    "state",
    [
        "john.doe@example.com",
        "john",
        "John",
        "11999999999",
        "+5511999999999",
        "123.456.789-09",
        "1000000",
        "-1000000",
        "-0",
        "01",
        "1\n",
        "unknown@1",
        "",
        11999999999,
    ],
)
def test_an_audit_state_holds_no_personal_data(field: str, state: object) -> None:
    with pytest.raises(ValidationError):
        audit_event(**{field: state})


@pytest.mark.asyncio
async def test_an_audit_event_belongs_to_the_tenant_of_the_write() -> None:
    store = _world().store()
    foreign = audit_event(tenant_id="other", actor_type=BillingAuditActor.OPERATOR)
    assert adapter.billing_audit_to_item(foreign)["actor_type"] == foreign.actor_type.value
    with pytest.raises(ValueError):
        await store.create_billing_account(ACCOUNT, SNAPSHOT, audit=foreign)
    assert await store.get_billing_account(TENANT) is None


@pytest.mark.asyncio
async def test_a_changed_contract_plan_is_refused_on_read() -> None:
    world = _world()
    store = world.store()
    document = {
        **LAUNCH_CATALOG[2].model_dump(mode="json"),
        "plan_key": "enterprise",
        "version": 12,
    }
    plan = parse_enterprise_plan_version(document)
    item = adapter.plan_version_to_item(plan)
    assert adapter.plan_version_from_item(item) == plan
    raised = {**document["entitlements"], "sites_max": 999}
    world.client.seed({**item, "document": {**item["document"], "entitlements": raised}})
    with pytest.raises(ValueError, match="digest"):
        await store.get_plan_version("enterprise@12")
    for unknown in ("enterprise@0", "enterprise@", "farm@2", "", "enterprise@1#x"):
        assert await store.get_plan_version(unknown) is None


@pytest.mark.asyncio
async def test_a_page_of_tenants_needs_a_limit() -> None:
    with pytest.raises(ValueError):
        await _world().store().list_billed_tenants(cursor=None, limit=0)


@given(billing_facts())
def test_the_facts_of_a_stored_snapshot_round_trip(facts: BillingFacts) -> None:
    snapshot = SNAPSHOT.model_copy(update={"facts": facts})
    item = _through_dynamodb(adapter.entitlement_snapshot_to_item(snapshot))

    assert adapter.billing_facts_from_item(item) == facts
