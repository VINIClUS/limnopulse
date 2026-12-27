from collections.abc import Callable, Iterator
from dataclasses import dataclass

import pytest
import z3

from limnopulse_core.domain.roles import WRITE_ROLES, TenantRole
from tests.support.billing_api_world import (
    BILLING,
    CHANGES,
    CHECKOUT,
    PORTAL,
    PREVIEW,
    SUBSCRIPTION,
    BillingWorld,
    open_world,
)

RoleSort, _ROLES = z3.EnumSort("Role", [role.name for role in TenantRole])
ROLES = dict(zip(TenantRole, _ROLES, strict=True))
STATUSES = ("active", "removed", "invited", "", "ACTIVE")
MANAGED = {
    ("GET", SUBSCRIPTION): "subscription",
    ("POST", CHECKOUT): "checkout",
    ("POST", PORTAL): "portal",
    ("POST", PREVIEW): "plan_change_preview",
    ("POST", CHANGES): "plan_change",
}
READ_BY_EVERY_MEMBER = {
    ("GET", f"{BILLING}/{name}") for name in ("summary", "entitlements", "plans")
}


@dataclass(frozen=True)
class Gate:
    exists: z3.BoolRef
    status: z3.SeqRef
    role: z3.ExprRef
    allowed: z3.BoolRef


def _gate(
    managers: frozenset[TenantRole] = WRITE_ROLES,
    *,
    absent_is_refused: bool = True,
    status_is_checked: bool = True,
) -> Gate:
    exists, status, role = z3.Bool("exists"), z3.String("status"), z3.Const("role", RoleSort)
    found = exists if absent_is_refused else z3.BoolVal(True)
    active = status == "active" if status_is_checked else z3.BoolVal(True)
    manager = z3.Or(*(role == ROLES[item] for item in sorted(managers)))
    return Gate(exists, status, role, z3.And(found, active, manager))


def _has_a_counterexample(claim: z3.BoolRef) -> bool:
    solver = z3.Solver()
    solver.set("timeout", 60_000)
    solver.add(z3.Not(claim))
    answer = solver.check()
    assert answer != z3.unknown, solver.reason_unknown()
    return answer == z3.sat


def _only_a_member(gate: Gate) -> z3.BoolRef:
    return z3.Implies(gate.allowed, gate.exists)


def _only_an_active_member(gate: Gate) -> z3.BoolRef:
    return z3.Implies(gate.allowed, gate.status == "active")


def _only_an_owner_or_admin(gate: Gate) -> z3.BoolRef:
    manager = z3.Or(gate.role == ROLES[TenantRole.OWNER], gate.role == ROLES[TenantRole.ADMIN])
    return z3.Implies(gate.allowed, manager)


def _every_active_owner_and_admin(gate: Gate) -> z3.BoolRef:
    manager = z3.Or(gate.role == ROLES[TenantRole.OWNER], gate.role == ROLES[TenantRole.ADMIN])
    return z3.Implies(z3.And(gate.exists, gate.status == "active", manager), gate.allowed)


PROOFS: dict[str, Callable[[Gate], z3.BoolRef]] = {
    "only a member": _only_a_member,
    "only an active member": _only_an_active_member,
    "only an owner or admin": _only_an_owner_or_admin,
    "every active owner and admin": _every_active_owner_and_admin,
}
MUTANTS = {
    "an absent membership passes": (_gate(absent_is_refused=False), "only a member"),
    "a removed membership passes": (_gate(status_is_checked=False), "only an active member"),
    "a member manages": (_gate(WRITE_ROLES | {TenantRole.MEMBER}), "only an owner or admin"),
    "a viewer manages": (_gate(WRITE_ROLES | {TenantRole.VIEWER}), "only an owner or admin"),
    "an admin is refused": (
        _gate(WRITE_ROLES - {TenantRole.ADMIN}),
        "every active owner and admin",
    ),
}


@pytest.mark.parametrize("proof", PROOFS)
def test_the_billing_gate_holds(proof: str) -> None:
    gate = _gate()
    assert not _has_a_counterexample(PROOFS[proof](gate))


@pytest.mark.parametrize("mutant", MUTANTS)
def test_a_mutant_of_the_billing_gate_is_caught(mutant: str) -> None:
    gate, proof = MUTANTS[mutant]
    assert _has_a_counterexample(PROOFS[proof](gate))


def test_every_proof_of_the_billing_gate_has_a_mutant() -> None:
    assert {proof for _, proof in MUTANTS.values()} == set(PROOFS)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> Iterator[BillingWorld]:
    yield from open_world(monkeypatch)


def _is_allowed(gate: Gate, status: str | None, role: TenantRole) -> bool:
    ruling = z3.substitute(
        gate.allowed,
        (gate.exists, z3.BoolVal(status is not None)),
        (gate.status, z3.StringVal(status or "")),
        (gate.role, ROLES[role]),
    )
    return z3.is_true(z3.simplify(ruling))


def test_the_encoding_agrees_with_the_routes(world: BillingWorld) -> None:
    gate = _gate()
    world.state.billing_gateway = None
    cases = [(status, role) for status in STATUSES for role in TenantRole]
    for number, (status, role) in enumerate(cases):
        world.join(f"user-{number}", role, status=status)
    asked = [(f"user-{at}", *case) for at, case in enumerate(cases)]
    asked.append(("outsider", None, TenantRole.OWNER))
    ruled: list[tuple[str, str]] = []
    for user, status, role in asked:
        expected = _is_allowed(gate, status, role)
        verdict = "allowed" if expected else "denied"
        for (method, path), operation in MANAGED.items():
            answer = world.ask(method, path, {}, user=user)
            allowed = answer != (403, {"detail": "tenant access denied"})
            assert allowed is expected, (path, status, role)
            ruled.append((f"billing.{operation}.{verdict}", user))
    assert sorted(world.actions()) == sorted(ruled)


def test_every_billing_route_has_its_side_of_the_gate(world: BillingWorld) -> None:
    prefix = BILLING.replace("{t}", "{tenant_id}")
    paths = world.farm.http.get("/openapi.json").json()["paths"]
    served = {
        (method.upper(), path.replace("{tenant_id}", "{t}"))
        for path, methods in paths.items()
        if path.startswith(prefix)
        for method in methods
    }
    assert served == set(MANAGED) | READ_BY_EVERY_MEMBER
