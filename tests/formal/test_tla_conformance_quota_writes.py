import asyncio
import re
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any

import pytest

from limnopulse_core.adapters.dynamodb_quota import QuotaWriter
from limnopulse_core.adapters.dynamodb_usage import (
    UsageChange,
    UsageCounterActions,
    usage_counter_to_item,
)
from limnopulse_core.adapters.dynamodb_v2 import DynamoConditionalConflict, DynamoV2KeyBuilder
from limnopulse_core.core.errors import QuotaDeniedError
from limnopulse_core.domain.billing import EnforcementMode, UsageCounter
from limnopulse_core.domain.entitlement_decisions import TenantEntitlements
from limnopulse_core.domain.v2_common import QuotaDimension
from tests.formal.test_tla_conformance_credentials import FORMAL, spec_text
from tests.support.billing_dynamo_kits import (
    DynamoWorld,
    InterposedClient,
    _run,
    downgrade,
    subscribed,
    suspend,
)
from tests.support.billing_dynamo_subject import DynamoBillingStore
from tests.support.billing_strategies import TENANT, day
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient

SPEC = FORMAL / "QuotaCounter.tla"
TABLE = "LimnopulseDomain"
DEVICES = QuotaDimension.DEVICES
KEYS = DynamoV2KeyBuilder()
SYMBOLS = (
    ("/\\", " and "),
    ("\\/", " or "),
    ("\\subseteq", " <= "),
    ("\\cap", " & "),
    ("\\cup", " | "),
    ("\\", " - "),
    ("~", " not "),
    ("#", " != "),
    ("{}", " frozenset() "),
)

type State = dict[str, Any]


def _python(text: str) -> str:
    text = text.replace("[w]", "").replace("(w)", "")
    grouped = re.sub(
        r"\(([^()]*=>[^()]*)\)", lambda group: f"({_python(group[1])})", text, count=1
    )
    if grouped != text:
        return _python(grouped)
    chosen = re.fullmatch(r"\s*IF (.+) THEN (.+) ELSE (.+)", text)
    if chosen is not None:
        condition, value, other = map(_python, chosen.groups())
        return f"(({value}) if ({condition}) else ({other}))"
    head, implies, tail = text.partition("=>")
    if implies:
        return f"(not ({_python(head)}) or ({_python(tail)}))"
    text = re.sub(r"(?<![<>])=", "==", text)
    for symbol, replacement in SYMBOLS:
        text = text.replace(symbol, replacement)
    return text.strip()


class Spec:
    def __init__(self, text: str) -> None:
        self._text = text
        self._guards = dict.fromkeys(re.findall(r"\b\w+Guard\b", text), True)

    def _clauses(self, name: str) -> list[str]:
        found = re.search(rf"^{name}\(w\) ==(.*?)(?=^\S)", self._text, re.MULTILINE | re.DOTALL)
        assert found is not None, name
        return re.split(r"\n\s+/\\ ", found[1])

    def _evaluate(self, text: str, state: State) -> Any:
        return eval(_python(text), {"Cardinality": len, **self._guards, **state})

    def _operator(self, name: str, state: State) -> Any:
        first, *rest = self._clauses(name)
        if not rest:
            return self._evaluate(first, state)
        condition = first.strip().removesuffix("=>")
        return not self._evaluate(condition, state) or all(
            self._evaluate(clause, state) for clause in rest
        )

    def commit(self, state: State) -> State | None:
        scope = dict(state)
        for name in ("Net", "Fenced", "Checked", "Admitted"):
            scope[name] = self._operator(name, scope)
        after = dict(state)
        for clause in self._clauses("Commit")[1:]:
            if clause.startswith(("step", "Forget", "UNCHANGED")):
                continue
            changed = re.match(r"(\w+)' = (.+)", clause)
            if changed is not None:
                after[changed[1]] = self._evaluate(changed[2], scope)
            elif not self._evaluate(clause, scope):
                return None
        return after


@dataclass(frozen=True)
class Case:
    plan: str
    present: int
    counter: tuple[int, bool] | None
    removed: tuple[int, ...]
    added: tuple[int, ...]
    between: str
    mode: EnforcementMode


async def _steal(store: DynamoBillingStore) -> None:
    await store.transact_write([_release(store, 0), *_counted(store, -1)])


async def _take(store: DynamoBillingStore) -> None:
    await store.transact_write([_create(store, 90), *_counted(store, 1)])


BETWEEN: Mapping[str, Callable[[DynamoBillingStore], Awaitable[None]]] = {
    "downgrade": downgrade,
    "suspend": suspend,
    "steal": _steal,
    "take": _take,
}


def _counted(store: DynamoBillingStore, net: int) -> list[dict[str, Any]]:
    return store.usage.change(TENANT, [UsageChange(DEVICES, net)])


def _device(number: int) -> dict[str, str]:
    return KEYS.device(TENANT, f"dev-{number}")


def _create(store: DynamoBillingStore, number: int) -> dict[str, Any]:
    row = {**_device(number), "tenant_id": TENANT, "status": "active"}
    return {"Put": store.put_new_request(row)}


def _release(store: DynamoBillingStore, number: int) -> dict[str, Any]:
    return {
        "Update": store.update_request(
            _device(number),
            update_expression="SET #status = :gone",
            condition="#status = :active",
            names={"#status": "status"},
            values={":gone": "decommissioned", ":active": "active"},
        )
    }


async def _state(store: DynamoBillingStore) -> State:
    counter = await store.get_usage_counter(TENANT, DEVICES)
    rows = await store.query_prefix(f"TENANT#{TENANT}", "DEVICE#", consistent=True)
    return {
        "present": frozenset(
            int(row["SK"].rpartition("-")[2]) for row in rows if row["status"] == "active"
        ),
        "used": 0 if counter is None else counter.used,
        "version": 0 if counter is None else counter.version,
        "initialized": counter is not None and counter.initialized,
    }


class _AnotherRound(Exception):
    pass


async def _measure(case: Case) -> tuple[State, State | None]:
    world = DynamoWorld(IngestionDynamoClient(), TABLE, "LimnopulseAudit")
    outside = world.store()
    held: TenantEntitlements = await subscribed(outside, case.plan)
    for number in range(case.present):
        await outside.transact_write([_create(outside, number), *_counted(outside, 1)])
    world.client.items.pop((f"TENANT#{TENANT}", "USAGE#devices"), None)
    if case.counter is not None:
        used, initialized = case.counter
        counter = UsageCounter(
            tenant_id=TENANT, dimension=DEVICES, used=used, initialized=initialized, version=3
        )
        await outside.put_item(outside.put_request(usage_counter_to_item(counter)))
    client = InterposedClient(world.client)
    if case.between != "nothing":
        client.before_write = _run(lambda: BETWEEN[case.between](outside))
    store = world.store(client)
    before: State = {}

    async def send(actions: Sequence[Mapping[str, Any]]) -> None:
        if before:
            raise _AnotherRound
        hook, client.before_write = client.before_write, None
        if hook is not None:
            await asyncio.to_thread(hook)
        before.update(await _state(outside))
        before["snapshot"] = await _snapshot_version(outside)
        await store.transact_write(actions)

    writer = QuotaWriter(TABLE, store=store, mode=case.mode, clock=lambda: day(2))
    actions = [_release(store, number) for number in case.removed]
    actions += [_create(store, number) for number in case.added]
    changes = [UsageChange(DEVICES, -len(case.removed))] if case.removed else []
    committed = True
    try:
        await writer.commit(TENANT, actions, send, changes=changes)
    except (QuotaDeniedError, DynamoConditionalConflict, _AnotherRound):
        committed = False
    if not before:
        before.update(await _state(outside))
        before["snapshot"] = await _snapshot_version(outside)
    before.update(
        removed=frozenset(case.removed),
        added=frozenset(case.added),
        Enforced=case.mode is EnforcementMode.ENFORCE,
        readOpen=True,
        readSnapshot=held.snapshot.snapshot_version,
        readLimit=held.plan.entitlements.devices_max,
    )
    after = {**before, **await _state(outside)}
    if not committed:
        assert after == before, case
    return before, after if committed else None


async def _snapshot_version(store: DynamoBillingStore) -> int:
    snapshot = await store.get_entitlement_snapshot(TENANT, consistent=True)
    assert snapshot is not None
    return snapshot.snapshot_version


MOVES = (((), (9,)), ((0,), ()), ((0,), (9,)), ((), (1,)), ((8,), ()), ((), (8, 9)), ((0, 1), (9,)))


def _cases() -> list[Case]:
    base = Case("starter@1", 4, (4, True), (), (9,), "nothing", EnforcementMode.ENFORCE)
    cases = []
    for removed, added in MOVES:
        for between in ("nothing", *BETWEEN):
            for present in (2, 4, 5, 6):
                for mode in EnforcementMode:
                    case = replace(
                        base,
                        present=present,
                        counter=(present, True),
                        removed=removed,
                        added=added,
                        between=between,
                        mode=mode,
                    )
                    cases.append(case)
                    if between == "nothing" and present in (2, 6):
                        cases += [
                            replace(case, counter=counter)
                            for counter in (None, (-1, False), (present, False))
                        ]
                    if between in ("downgrade", "suspend"):
                        cases.append(replace(case, plan="farm@1"))
    return cases


CASES = _cases()


@pytest.fixture(scope="module")
def measured() -> list[tuple[State, State | None]]:
    return [asyncio.run(_measure(case)) for case in CASES]


def _differences(text: str, measured: Sequence[tuple[State, State | None]]) -> list[Case]:
    spec = Spec(text)
    return [
        case
        for case, (before, after) in zip(CASES, measured, strict=True)
        if spec.commit(before) != after
    ]


def test_a_quota_write_follows_the_spec(
    measured: list[tuple[State, State | None]],
) -> None:
    committed = sum(after is not None for _, after in measured)

    assert _differences(spec_text(SPEC), measured) == []
    assert 0 < committed < len(measured)


@pytest.mark.parametrize(
    ("original", "planted"),
    [
        ("    /\\ PredicateGuard => Fenced(w)", "    /\\ PredicateGuard => Net(w) = Net(w)"),
        ("NetChangeGuard => Net(w) > 0", "NetChangeGuard => Net(w) >= 0"),
        ("Checked(w) == Enforced /\\", "Checked(w) =="),
        ("SnapshotGuard => readSnapshot[w] = snapshot", "SnapshotGuard => readOpen[w]"),
        ("used + Net(w) <= readLimit[w]", "used + Net(w) < readLimit[w]"),
        ("used + Net(w) <= readLimit[w]", "used <= readLimit[w]"),
        ("InitializedGuard /\\ ~initialized", "InitializedGuard /\\ initialized"),
        ("used' = used + Net(w)", "used' = used + Cardinality(added[w])"),
        ("VersionGuard \\/ Net(w) # 0", "Net(w) # 0"),
    ],
)
def test_a_planted_change_of_the_spec_is_noticed(
    original: str, planted: str, measured: list[tuple[State, State | None]]
) -> None:
    text = spec_text(SPEC)
    assert text.count(original) == 1, original

    assert _differences(text.replace(original, planted), measured)


def test_a_write_without_its_conditions_is_noticed(monkeypatch: pytest.MonkeyPatch) -> None:
    def unchecked(
        self: UsageCounterActions,
        tenant_id: str,
        changes: Sequence[UsageChange],
        entitlements: TenantEntitlements,
    ) -> list[dict[str, Any]]:
        return self.change(tenant_id, changes)

    monkeypatch.setattr(UsageCounterActions, "change_within_limits", unchecked)
    noticed = _differences(spec_text(SPEC), [asyncio.run(_measure(case)) for case in CASES])

    assert {case.between for case in noticed} == {"downgrade", "suspend", "take"}
