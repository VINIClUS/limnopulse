import asyncio
import re
from collections.abc import Awaitable, Callable, Iterator

import pytest

from limnopulse_api.services.billing import BillingAuthor
from limnopulse_api.services.billing_checkout import (
    KEY_KEEPS_ITS_REQUEST,
    BillingCheckoutService,
    BillingReturnPath,
    CheckoutOrder,
)
from limnopulse_core.core.errors import BillingProviderErrorCode, ConflictError
from limnopulse_core.domain.billing import BillingCurrency, BillingInterval
from limnopulse_core.repositories.billing import CheckoutState, OpenCheckout
from limnopulse_core.repositories.billing_requests import ProviderKeyPurpose
from tests.formal.test_tla_conformance_credentials import FORMAL, pair_set
from tests.formal.test_tla_conformance_provisioning import config_constants
from tests.support.billing_api_world import OWNER, BillingWorld, ScriptedProvider, open_world
from tests.support.billing_fakes import FakeBillingProvider
from tests.support.billing_request_dynamo_subject import DynamoBillingRequestStore
from tests.support.billing_request_kits import a_spent_provider_key_is_advanced_once
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient

SPEC = FORMAL / "ProviderKeys.tla"
GUARDS = {"KeepGuard", "AdvanceGuard", "CompareGuard", "DropGuard", "StoreGuard", "ExpireGuard"}
WITNESSES = {"NeverReplayed", "NeverAdvancedTwice"}
ORDER = CheckoutOrder(
    "farm@1",
    BillingInterval.MONTH,
    BillingCurrency.BRL,
    BillingReturnPath.SUCCESS,
    BillingReturnPath.BILLING,
)


@pytest.fixture
def unlinked(monkeypatch: pytest.MonkeyPatch) -> Iterator[BillingWorld]:
    yield from open_world(monkeypatch)


@pytest.fixture
def world(unlinked: BillingWorld) -> BillingWorld:
    unlinked.link()
    return unlinked


def _definition(name: str) -> str:
    text = SPEC.read_text(encoding="utf-8")
    match = re.search(rf"^{re.escape(name)} ==\n(.*?)(?=^\S|\Z)", text, re.MULTILINE | re.DOTALL)
    assert match is not None, name
    return " ".join(match.group(1).split())


def _attempt(world: BillingWorld, purpose: ProviderKeyPurpose = ProviderKeyPurpose.CHECKOUT) -> int:
    return asyncio.run(world.store.get_key_attempt(world.tenant_id, purpose))


def _keys(world: BillingWorld) -> list[str]:
    return [request.idempotency_key for request in world.provider.opened]


def _open_sessions(world: BillingWorld) -> set[str]:
    return {
        session
        for session, checkout in world.provider.checkouts.items()
        if world.provider._checkout_state(checkout) is CheckoutState.OPEN
    }


def _stored(world: BillingWorld) -> str | None:
    stored = asyncio.run(world.store.get_open_checkout(world.tenant_id))
    return None if stored is None else stored.session_id


def test_the_spec_sorts_the_failures_as_the_code_does() -> None:
    failures = pair_set(SPEC, "Failures")
    kept = {code for code, step in failures if step == "keep"}
    spent = {code for code, step in failures if step == "advance"}
    assert kept == {code.value for code in KEY_KEEPS_ITS_REQUEST}
    assert spent and spent <= {code.value for code in BillingProviderErrorCode} - kept
    assert len(failures) == len(kept | spent)


@pytest.mark.parametrize("code,step", sorted(pair_set(SPEC, "Failures")))
def test_a_failure_moves_the_counter_as_in_the_spec(
    code: str, step: str, world: BillingWorld
) -> None:
    world.provider.failures["open_checkout"] = [BillingProviderErrorCode(code)]
    assert world.checkout()[0] in {409, 503}
    assert _attempt(world) == (2 if step == "advance" else 1)
    assert world.checkout()[0] == 201
    first, second = _keys(world)
    assert (first == second) is (step == "keep")
    assert _open_sessions(world) == {_stored(world)}


def test_a_session_behind_a_lost_answer_is_the_one_that_is_stored(world: BillingWorld) -> None:
    provider = world.provider

    async def create() -> None:
        await FakeBillingProvider.open_checkout(provider, provider.opened[-1])

    provider.before["open_checkout"] = create
    provider.failures["open_checkout"] = [BillingProviderErrorCode.CONNECTION_FAILED]
    assert world.checkout()[0] == 503
    (created,) = _open_sessions(world)
    assert _stored(world) is None

    assert world.checkout()[0] == 201

    assert _stored(world) == created
    assert _open_sessions(world) == {created}


def test_a_replayed_session_that_closed_spends_its_key_once(world: BillingWorld) -> None:
    provider = world.provider

    async def create_and_close() -> None:
        opened = await FakeBillingProvider.open_checkout(provider, provider.opened[-1])
        await FakeBillingProvider.expire_checkout(provider, opened.session_id)

    provider.before["open_checkout"] = create_and_close
    assert world.checkout()[0] == 201
    first, second = _keys(world)
    assert first != second
    assert _attempt(world) == 2
    assert _open_sessions(world) == {_stored(world)}


async def _unavailable(provider: ScriptedProvider, operation: str) -> None:
    provider.failures[operation] = [BillingProviderErrorCode.PROVIDER_UNAVAILABLE]


async def _closed_replay(provider: ScriptedProvider, operation: str) -> None:
    opened = await FakeBillingProvider.open_checkout(provider, provider.opened[-1])
    await FakeBillingProvider.expire_checkout(provider, opened.session_id)


async def _conflict(provider: ScriptedProvider, operation: str) -> None:
    raise ConflictError("the key was replayed")


@pytest.mark.parametrize(
    "operation,purpose,answer,status",
    [
        ("open_checkout", ProviderKeyPurpose.CHECKOUT, _unavailable, 503),
        ("open_checkout", ProviderKeyPurpose.CHECKOUT, _closed_replay, 201),
        ("create_customer", ProviderKeyPurpose.CUSTOMER, _unavailable, 503),
        ("create_customer", ProviderKeyPurpose.CUSTOMER, _conflict, 503),
    ],
    ids=["checkout-failure", "closed-replay", "customer-failure", "customer-conflict"],
)
def test_a_late_answer_does_not_spend_the_next_key(
    operation: str,
    purpose: ProviderKeyPurpose,
    answer: Callable[[ScriptedProvider, str], Awaitable[None]],
    status: int,
    unlinked: BillingWorld,
) -> None:
    if purpose is ProviderKeyPurpose.CHECKOUT:
        unlinked.link()

    async def another_request_spends_the_key() -> None:
        await unlinked.store.advance_key_attempt(unlinked.tenant_id, purpose, spent=1)
        await answer(unlinked.provider, operation)

    unlinked.provider.before[operation] = another_request_spends_the_key

    assert unlinked.checkout()[0] == status
    assert _attempt(unlinked, purpose) == 2


def test_a_twin_with_the_same_session_does_not_close_it(world: BillingWorld) -> None:
    service = BillingCheckoutService(world.store, world.state.billing_gateway, clock=world.now)
    author = BillingAuthor(world.tenant_id, OWNER)
    twins: list[OpenCheckout] = []

    async def twin() -> None:
        twins.append(await service.open_checkout(ORDER, author))

    world.provider.before["open_checkout"] = twin
    opened = asyncio.run(service.open_checkout(ORDER, author))

    assert [opened] == twins
    first, second = _keys(world)
    assert first == second
    assert _open_sessions(world) == {_stored(world)} == {opened.session_id}


def test_the_counter_is_compared_as_in_the_spec() -> None:
    assert (
        "attempt' = IF CompareGuard /\\ attempt # key[w] THEN attempt ELSE attempt + 1"
        in _definition("Advance(w)")
    )
    store = DynamoBillingRequestStore(
        "LimnopulseDomain", IngestionDynamoClient(), audit_table_name="LimnopulseAudit"
    )
    asyncio.run(a_spent_provider_key_is_advanced_once(store))


def test_every_passing_configuration_enables_every_guard() -> None:
    passing = {path.name: config_constants(path) for path in FORMAL.glob("ProviderKeys*.cfg")}
    assert set(passing) == {f"ProviderKeys{kind}.cfg" for kind in ("", ".Orders", ".Liveness")}
    for constants in passing.values():
        assert {name for name in constants if name.endswith("Guard")} == GUARDS
        assert {constants[guard] for guard in GUARDS} == {"TRUE"}


def test_every_guard_and_every_witness_has_an_expected_failure() -> None:
    texts = [
        path.read_text(encoding="utf-8")
        for path in (FORMAL / "expect-fail").glob("ProviderKeys.*.cfg")
    ]
    removed = [guard for text in texts for guard in re.findall(r"(\w+Guard) = FALSE", text)]
    expected = {text.splitlines()[0].removeprefix("\\* expect: ") for text in texts}
    assert sorted(removed) == sorted(GUARDS)
    assert expected >= WITNESSES
