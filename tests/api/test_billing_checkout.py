import asyncio
from collections.abc import Iterator
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from limnopulse_api.services.billing import BillingAuthor, BillingRefused
from limnopulse_api.services.billing_checkout import (
    BillingCheckoutService,
    BillingReturnPath,
    CheckoutOrder,
    checkout_key,
)
from limnopulse_core.core.errors import BillingProviderErrorCode
from limnopulse_core.domain.billing import (
    BillingCurrency,
    BillingInterval,
    InvoiceState,
    SubscriptionEnd,
)
from limnopulse_core.repositories.billing import CheckoutState
from tests.support.billing_api_world import OWNER, SUMMARY, BillingWorld, open_world
from tests.support.billing_fakes import FakeBillingProvider
from tests.support.billing_strategies import invoice, subscription

UNPAID = invoice(0, InvoiceState.OPEN, first=True, settling=True, period_end=30)
PAID = invoice(0, InvoiceState.PAID, first=True, period_end=30, settled=0)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> Iterator[BillingWorld]:
    yield from open_world(monkeypatch)


def _refused(detail: str, status: int = 409) -> tuple[int, dict[str, str]]:
    return status, {"detail": detail}


def _usable(world: BillingWorld) -> list[str]:
    return [
        session
        for session, checkout in world.provider.checkouts.items()
        if world.provider._checkout_state(checkout) is CheckoutState.OPEN
    ]


def test_the_first_checkout_links_one_customer_and_opens_one_session(world: BillingWorld) -> None:
    status, answer = world.checkout()

    assert (status, answer["url"]) == (201, "https://checkout.example/cs_1")
    assert set(answer) == {"url", "expires_at"}
    (request,) = world.provider.opened
    assert request.success_url == "https://app.example/settings/billing/success"
    assert request.cancel_url == "https://app.example/settings/billing"
    account = asyncio.run(world.store.get_billing_account(world.tenant_id))
    assert account is not None and account.provider_customer_id == request.provider_customer_id
    assert asyncio.run(world.store.find_customer_tenant("stripe", "cus_1")) == world.tenant_id
    assert sorted(world.actions()) == [
        ("billing.checkout.allowed", OWNER),
        ("billing.customer_linked", OWNER),
    ]


def test_the_open_session_of_the_same_order_is_returned(world: BillingWorld) -> None:
    first = world.checkout()
    assert world.checkout() == first
    assert world.checkout(success_path="/settings/billing") == first
    assert _usable(world) == ["cs_1"]


@pytest.mark.parametrize("other", [{"plan_key": "pro"}, {"billing_interval": "year"}])
def test_another_order_expires_the_open_session(other: dict[str, str], world: BillingWorld) -> None:
    world.checkout()
    status, answer = world.checkout(**other)
    assert (status, answer["url"]) == (201, "https://checkout.example/cs_2")
    assert _usable(world) == ["cs_2"]
    assert world.checkout()[1]["url"] == "https://checkout.example/cs_3"
    assert _usable(world) == ["cs_3"]


def test_an_expired_session_is_followed_by_a_new_one(world: BillingWorld) -> None:
    world.checkout()
    world.wait(hours=25)
    assert world.checkout()[1]["url"] == "https://checkout.example/cs_2"


def test_a_session_that_the_provider_does_not_know_is_replaced(world: BillingWorld) -> None:
    world.checkout()
    del world.provider.checkouts["cs_1"]
    assert world.checkout()[1]["url"] == "https://checkout.example/cs_2"


def test_a_complete_session_holds_the_checkout_until_it_would_have_expired(
    world: BillingWorld,
) -> None:
    world.checkout()
    world.provider.completed_checkouts.add("cs_1")
    assert world.checkout() == _refused("checkout_completed")
    assert world.checkout(plan_key="pro") == _refused("checkout_completed")
    world.wait(hours=24)
    assert world.checkout()[0] == 201


def test_a_session_completed_while_it_is_replaced_is_a_conflict(world: BillingWorld) -> None:
    world.checkout()
    world.provider.before["expire_checkout"] = lambda: world.provider.completed_checkouts.add(
        "cs_1"
    )
    assert world.checkout(plan_key="pro") == _refused("checkout_completed")
    assert len(world.provider.checkouts) == 1


def test_a_live_subscription_refuses_whatever_the_stored_account_says(world: BillingWorld) -> None:
    world.subscribe()
    assert world.checkout() == _refused("subscription_exists")
    world.subscribe(facts=subscription(UNPAID))
    assert world.checkout() == _refused("first_payment_pending")
    ended = subscription(PAID, ended=1, reason=SubscriptionEnd.CUSTOMER)
    world.subscribe(facts=ended)
    assert world.checkout()[0] == 201


@pytest.mark.parametrize(
    "order", [{"plan_key": "trial"}, {"plan_key": "business"}, {"currency": "USD"}]
)
def test_a_plan_without_an_offer_is_refused(order: dict[str, str], world: BillingWorld) -> None:
    assert world.checkout(**order) == _refused("plan_not_offered")
    assert world.provider.customer_keys == []


@pytest.mark.parametrize(
    ("code", "new_key"),
    [
        (BillingProviderErrorCode.PROVIDER_UNAVAILABLE, True),
        (BillingProviderErrorCode.REQUEST_REFUSED, True),
        (BillingProviderErrorCode.CONNECTION_FAILED, False),
        (BillingProviderErrorCode.RATE_LIMITED, False),
        (BillingProviderErrorCode.REQUEST_IN_PROGRESS, False),
    ],
)
def test_a_key_is_left_only_when_its_failure_may_be_saved(
    code: BillingProviderErrorCode, new_key: bool, world: BillingWorld
) -> None:
    world.provider.failures = {"create_customer": [code], "open_checkout": [code]}
    assert world.checkout()[0] in {503, 409}
    assert world.checkout()[0] in {503, 409}
    assert world.checkout()[0] == 201
    customers, sessions = world.provider.customer_keys, world.provider.opened
    assert (len(customers), len(sessions)) == (2, 2)
    assert (customers[0] != customers[1]) is new_key
    assert (sessions[0].idempotency_key != sessions[1].idempotency_key) is new_key


def test_a_lost_answer_is_repeated_with_the_same_key(world: BillingWorld) -> None:
    world.link()
    assert world.checkout()[0] == 201
    asyncio.run(world.provider.expire_checkout("cs_1"))
    world.provider.failures["open_checkout"] = [BillingProviderErrorCode.CONNECTION_FAILED]
    assert world.checkout() == _refused("billing_provider_unavailable", 503)
    assert world.checkout()[0] == 201
    keys = [request.idempotency_key for request in world.provider.opened]
    assert keys[0] != keys[1] == keys[2]


def test_the_address_of_a_session_that_is_not_stored_is_never_given(
    world: BillingWorld, caplog: pytest.LogCaptureFixture
) -> None:
    world.link()
    provider = world.provider

    async def create() -> None:
        await FakeBillingProvider.open_checkout(provider, provider.opened[-1])

    provider.before["open_checkout"] = create
    provider.failures["open_checkout"] = [BillingProviderErrorCode.CONNECTION_FAILED]
    lost = world.checkout()
    assert lost == _refused("billing_provider_unavailable", 503)
    (unknown,) = provider.checkouts.values()
    assert _usable(world) == [unknown.session_id]

    given = []
    for plan in ("pro", "farm", "farm"):
        status, answer = world.checkout(plan_key=plan)
        stored = asyncio.run(world.store.get_open_checkout(world.tenant_id))
        assert stored is not None
        assert (status, answer["url"]) == (201, stored.url)
        given.append(answer["url"])

    assert unknown.url not in given
    assert given[1] == given[2]
    assert unknown.session_id not in f"{world.ask('GET', SUMMARY)} {caplog.text}"


def _order(plan: str = "farm@1") -> CheckoutOrder:
    return CheckoutOrder(
        plan,
        BillingInterval.MONTH,
        BillingCurrency.BRL,
        BillingReturnPath.SUCCESS,
        BillingReturnPath.BILLING,
    )


@pytest.mark.parametrize("plans", [("farm@1", "farm@1"), ("farm@1", "pro@1")])
def test_concurrent_requests_end_with_one_usable_session(
    plans: tuple[str, str], world: BillingWorld
) -> None:
    service = BillingCheckoutService(world.store, world.state.billing_gateway, clock=world.now)
    author = BillingAuthor(world.tenant_id, OWNER)

    async def race() -> list[object]:
        return list(
            await asyncio.gather(
                *(service.open_checkout(_order(plan), author) for plan in plans),
                return_exceptions=True,
            )
        )

    outcomes = asyncio.run(race())

    stored = asyncio.run(world.store.get_open_checkout(world.tenant_id))
    assert stored is not None
    assert _usable(world) == [stored.session_id]
    assert all(
        getattr(outcome, "session_id", None) is not None or isinstance(outcome, BillingRefused)
        for outcome in outcomes
    )
    assert stored in outcomes
    account = asyncio.run(world.store.get_billing_account(world.tenant_id))
    assert account is not None and account.provider_customer_id in world.provider.customers.values()


def test_a_twin_that_stored_first_wins(world: BillingWorld) -> None:
    world.link()
    service = BillingCheckoutService(world.store, world.state.billing_gateway, clock=world.now)
    author = BillingAuthor(world.tenant_id, OWNER)
    world.provider.before["open_checkout"] = lambda: service.open_checkout(_order("pro@1"), author)

    status, answer = world.checkout()

    assert status == 201
    assert _usable(world) == [answer["url"].rpartition("/")[2]]
    assert len(world.provider.checkouts) == 3


def test_a_tenant_without_an_account_is_refused(world: BillingWorld) -> None:
    dynamo = world.farm.dynamo
    del dynamo.items[(f"TENANT#{world.tenant_id}", "BILLING#ACCOUNT")]
    assert world.checkout() == _refused("billing_account_missing")


ORDERS = st.builds(
    CheckoutOrder,
    plan_version_id=st.sampled_from(["starter@1", "farm@1"]),
    interval=st.sampled_from(BillingInterval),
    currency=st.sampled_from(BillingCurrency),
    success_path=st.sampled_from(BillingReturnPath),
    cancel_path=st.sampled_from(BillingReturnPath),
)
IDENTITIES = st.tuples(
    ORDERS,
    st.sampled_from(["cus_1", "cus_2"]),
    st.none() | st.sampled_from(["cs_1", "cs_2"]),
    st.integers(1, 3),
)


@given(IDENTITIES, IDENTITIES)
def test_a_checkout_key_names_one_request(
    one: tuple[CheckoutOrder, str, str | None, int],
    other: tuple[CheckoutOrder, str, str | None, int],
) -> None:
    assert (checkout_key(*one) == checkout_key(*other)) is (one == other)


def test_a_wrong_write_of_the_store_is_not_retried(
    world: BillingWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[int] = []

    async def wrong(*_: object, **__: object) -> None:
        calls.append(1)
        raise ValueError("wrong write")

    monkeypatch.setattr(world.state.billing_store, "link_provider_customer", wrong)
    with pytest.raises(ValueError, match="wrong write"):
        world.checkout()
    assert len(calls) == 1


def test_the_key_changes_after_a_lost_write_of_a_session_that_closed(
    world: BillingWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.link()
    store = type(world.store)
    real = store.replace_open_checkout
    calls: list[int] = []

    async def once(self: object, *args: Any, **kwargs: Any) -> None:
        if not calls:
            calls.append(1)
            raise RuntimeError("process died")
        await real(self, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(store, "replace_open_checkout", once)
    with pytest.raises(RuntimeError, match="process died"):
        world.checkout()
    asyncio.run(world.provider.expire_checkout("cs_1"))

    status, answer = world.checkout()

    assert (status, answer["url"]) == (201, "https://checkout.example/cs_2")
