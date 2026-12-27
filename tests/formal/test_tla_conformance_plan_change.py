import itertools
import re
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256

import pytest
import stripe

from limnopulse_core.core.errors import BillingProviderError, ConflictError
from limnopulse_core.domain.billing import BillingCurrency, BillingInterval, InvoiceState
from limnopulse_core.repositories.billing import PlanChangeRequest
from tests.formal.test_tla_conformance_credentials import FORMAL, pair_set
from tests.support.billing_strategies import DAY_ZERO, day, invoice, subscription
from tests.support.stripe_stub import Call
from tests.support.stripe_world import CATALOG, StripeWorld

SPEC = FORMAL / "PlanChange.tla"
FIRST = invoice(0, InvoiceState.PAID, first=True, period_end=30, settled=0)
WRITES = {
    r"/v1/subscription_schedules": "create",
    r"/v1/subscription_schedules/[^/]+": "update",
    r"/v1/subscription_schedules/[^/]+/release": "release",
    r"/v1/subscriptions/[^/]+": "charge",
}


@dataclass(frozen=True)
class Request:
    target: str
    effective_at: datetime
    key: str


REQUESTS = {
    "down": Request("starter@1", day(30), "down"),
    "keep": Request("farm@1", day(30), "keep"),
    "up": Request("pro@1", DAY_ZERO, "up"),
    "reused": Request("pro@1", day(30), "down"),
    "again": Request("starter@1", day(30), "again"),
}


@dataclass(frozen=True)
class Loss:
    write: int
    reached: bool


class Client:
    def __init__(self, world: StripeWorld, customer: str) -> None:
        self.world = world
        self.stub = world.stub
        self.customer = customer
        self.crossing: int | None = None
        self.points = 0

    @property
    def crossed(self) -> bool:
        return self.crossing is not None and self.points > self.crossing

    def cross(self) -> None:
        self.world.cross_the_boundary("sub_a")

    async def in_effect(self, name: str) -> bool:
        target, upcoming = REQUESTS[name].target, await self.upcoming()
        if name == "up":
            return self.plan == target
        settled = upcoming is None and (self.crossed or not self.attached)
        return upcoming == target or (settled and self.plan == target)

    @property
    def plan(self) -> str:
        price = self.stub.objects["sub_a"]["items"]["data"][0]["price"]["id"]
        return CATALOG.known(price).plan_version_id

    @property
    def attached(self) -> bool:
        return self.stub.objects["sub_a"]["schedule"] is not None

    def applied(self, name: str) -> bool:
        request = REQUESTS[name]
        key = f"plan-change-{sha256(request.key.encode()).hexdigest()}"
        if key not in self.stub._replays:
            return False
        call, _, status = self.stub._replays[key]
        price = CATALOG.offered(request.target, BillingInterval.MONTH, BillingCurrency.BRL)
        named = call.path.endswith("/release") or price.price_id in str(call.params)
        return status == 200 and named

    async def upcoming(self) -> str | None:
        change = await self.world.scheduled_plan_change("sub_a")
        return None if change is None else change.target_plan_version_id

    async def ask(self, name: str, loss: Loss | None = None) -> str:
        request = REQUESTS[name]
        change = PlanChangeRequest(self.customer, "sub_a", request.target, request.effective_at)
        self.stub.before = self._watched(None if loss is None else self._losing(loss))
        try:
            await self.world.provider.schedule_plan_change(change, idempotency_key=request.key)
        except ConflictError:
            return "refuse"
        except BillingProviderError as error:
            return "lost" if error.retryable else "refuse"
        finally:
            self.stub.before = None
        return "done"

    def _watched(self, lose: Callable[[Call], None] | None) -> Callable[[Call], None]:
        written: list[bool] = []

        def before(call: Call) -> None:
            if not written or written[-1] or call.method == "post":
                if self.points == self.crossing:
                    self.cross()
                self.points += 1
            written.append(call.method == "post" or any(written))
            if lose is not None:
                lose(call)

        return before

    def _losing(self, loss: Loss) -> Callable[[Call], None]:
        keys: list[str] = []

        def lose(call: Call) -> None:
            if call.method != "post":
                return
            key = call.headers["Idempotency-Key"]
            if key not in keys:
                keys.append(key)
            if keys.index(key) != loss.write:
                return
            if not loss.reached:
                raise stripe.APIConnectionError("connection lost", should_retry=True)
            self.stub.lose_responses = 1

        return lose


async def _client(*, owed: bool = False) -> Client:
    world = StripeWorld()
    customer = await world.provider.create_customer("tenant-1", idempotency_key="k1")
    debts = [invoice(1, period_end=30)] if owed else []
    world.seed(customer, subscription(FIRST, *debts))
    return Client(world, customer)


async def _nothing(client: Client) -> None:
    assert not client.attached


async def _scheduled(client: Client) -> None:
    assert await client.ask("down") == "done"


async def _attached_without_a_change(client: Client) -> None:
    assert await client.ask("down", Loss(1, reached=False)) == "lost"
    assert (client.attached, await client.upcoming()) == (True, None)


async def _crossed(client: Client) -> None:
    client.cross()


async def _changed_by_the_boundary(client: Client) -> None:
    await _scheduled(client)
    client.cross()


SITUATIONS: dict[str, tuple[Callable[[Client], Awaitable[None]], bool, str]] = {
    "later, nothing attached": (_nothing, False, "down"),
    "later, attached": (_attached_without_a_change, False, "down"),
    "keep, nothing attached": (_nothing, False, "keep"),
    "keep, attached": (_scheduled, False, "keep"),
    "now, owes": (_nothing, True, "up"),
    "now, change upcoming": (_scheduled, False, "up"),
    "now, nothing upcoming": (_attached_without_a_change, False, "up"),
    "now, nothing attached": (_nothing, False, "up"),
    "late, date of the last period": (_crossed, False, "up"),
    "late, in effect": (_changed_by_the_boundary, False, "down"),
    "late, cheaper": (_crossed, False, "down"),
    "late, owes": (_changed_by_the_boundary, True, "keep"),
    "late, attached": (_changed_by_the_boundary, False, "keep"),
    "late, nothing attached": (_crossed, False, "reused"),
}


def _written(call: Call) -> str:
    return next(step for path, step in WRITES.items() if re.fullmatch(path, call.path))


@pytest.mark.asyncio
async def test_the_first_step_of_every_situation_follows_the_spec() -> None:
    seen = set()
    for situation, (prepare, owed, name) in SITUATIONS.items():
        client = await _client(owed=owed)
        await prepare(client)
        before = len(client.stub.writes())
        answer = await client.ask(name)
        written = client.stub.writes()[before:]
        seen.add((situation, _written(written[0]) if written else answer))
    assert seen == pair_set(SPEC, "FirstSteps")


async def _same_change_stored(client: Client) -> str:
    assert await client.ask("down", Loss(1, reached=True)) == "lost"
    return "down"


async def _another_change_stored(client: Client) -> str:
    assert await client.ask("down") == "done"
    return "reused"


async def _not_running(client: Client) -> str:
    assert await client.ask("down") == "done"
    assert await client.ask("keep") == "done"
    return "reused"


@pytest.mark.asyncio
async def test_a_reused_key_is_answered_from_the_stored_schedule_as_in_the_spec() -> None:
    seen = set()
    for stored, prepare in {
        "same change stored": _same_change_stored,
        "another change stored": _another_change_stored,
        "not running": _not_running,
    }.items():
        client = await _client()
        name = await prepare(client)
        answer = await client.ask(name)
        update, read = client.stub.calls[-2:]
        assert (update.method, _written(update)) == ("post", "update")
        assert (read.method, read.path) == ("get", update.path)
        seen.add((stored, answer))
    assert seen == pair_set(SPEC, "Recoveries")


@pytest.mark.asyncio
async def test_an_outdated_release_key_refuses_and_keeps_the_newer_change() -> None:
    client = await _client()
    kept = [
        await client.ask("down"),
        await client.ask("keep", Loss(0, reached=True)),
        await client.ask("again"),
        await client.ask("keep"),
    ]
    assert kept == ["done", "lost", "done", "refuse"]
    assert await client.upcoming() == "starter@1"

    client = await _client()
    upgraded = [
        await client.ask("down", Loss(1, reached=False)),
        await client.ask("up", Loss(0, reached=True)),
        await client.ask("again", Loss(1, reached=False)),
        await client.ask("up"),
    ]
    assert upgraded == ["lost", "lost", "lost", "refuse"]
    assert (client.plan, client.attached) == ("farm@1", True)


@pytest.mark.asyncio
async def test_a_replayed_change_that_was_removed_is_refused() -> None:
    client = await _client()
    answers = [
        await client.ask("down", Loss(1, reached=True)),
        await client.ask("keep"),
        await client.ask("down"),
    ]
    assert answers == ["lost", "done", "refuse"]
    assert (client.plan, client.attached) == ("farm@1", False)


@pytest.mark.asyncio
async def test_a_declined_upgrade_stays_refused_under_its_key() -> None:
    client = await _client()
    client.stub.decline = ("card_declined", None)
    assert await client.ask("up") == "refuse"
    client.stub.decline = None
    assert await client.ask("up") == "refuse"
    assert client.plan == "farm@1"
    assert {call.params["payment_behavior"] for call in _charges(client)} == {"error_if_incomplete"}


def _charges(client: Client) -> list[Call]:
    return [call for call in client.stub.writes() if call.path == "/v1/subscriptions/sub_a"]


LOSSES = [None, *(Loss(write, reached) for write in range(2) for reached in (True, False))]


async def _follow(order: tuple[str, ...], lost: int, loss: Loss | None, *, owed: bool) -> str:
    client = await _client(owed=owed)
    answers = []
    keys: dict[tuple[str, str], set[str]] = {}
    asked = [(name, loss if index == lost else None) for index, name in enumerate(order)]
    for name, planned in (*asked, (order[lost], None)):
        upcoming = await client.upcoming()
        before = len(client.stub.writes())
        answer = await client.ask(name, planned)
        for call in client.stub.writes()[before:]:
            keys.setdefault((name, call.path), set()).add(call.headers["Idempotency-Key"])
        changed = await client.upcoming()
        target = REQUESTS[name].target
        if name == "up":
            assert changed == upcoming
        kept = client.plan == target and (name == "up" or not client.attached)
        assert answer != "done" or changed == target or kept
        assert not owed or client.plan == "farm@1"
        answers.append(answer)
    assert answers[-1] != "lost"
    assert all(len(sent) == 1 for sent in keys.values())
    running = [
        item
        for item in client.stub.objects.values()
        if item["object"] == "subscription_schedule" and item["status"] == "active"
    ]
    assert len(running) == client.attached
    return f"{'lost' if 'lost' in answers else 'answered'} then {answers[-1]}"


@pytest.mark.parametrize("lost", range(3))
@pytest.mark.parametrize("owed", [False, True])
@pytest.mark.asyncio
async def test_every_order_with_one_lost_answer_keeps_the_invariants(lost: int, owed: bool) -> None:
    reached: Counter[str] = Counter()
    for order in itertools.permutations(("down", "keep", "up", "reused"), 3):
        for loss in LOSSES:
            reached[await _follow(order, lost, loss, owed=owed)] += 1
    assert set(reached) == {
        "answered then done",
        "answered then refuse",
        "lost then done",
        "lost then refuse",
    }


async def _follow_across_the_boundary(
    order: tuple[str, ...], crossing: int, loss: Loss | None
) -> str | None:
    client = await _client()
    client.crossing = crossing
    answers = []
    for name, planned in ((order[0], loss), (order[1], None), (order[0], None)):
        answer = await client.ask(name, planned)
        after = await client.in_effect(name)
        if answer == "done":
            assert after, (order, crossing, loss, answers)
        if answer == "refuse" and name != "up" and client.applied(name):
            assert not after, (order, crossing, loss, answers)
        answers.append(answer)
    return answers[-1] if client.crossed else None


@pytest.mark.parametrize("loss", LOSSES)
@pytest.mark.asyncio
async def test_every_order_across_the_boundary_keeps_the_invariants(loss: Loss | None) -> None:
    reached: dict[int, set[str | None]] = {}
    for crossing in range(20):
        reached[crossing] = {
            await _follow_across_the_boundary(order, crossing, loss)
            for order in itertools.permutations(("down", "keep", "up", "reused", "again"), 2)
        }
    assert {"done", "refuse"} <= set.union(*reached.values())
    assert reached[max(reached)] == {None}
