import string
from collections.abc import Callable
from random import Random
from unittest.mock import patch
from uuid import UUID

import pytest
from hypothesis import given
from hypothesis import strategies as st

from limnopulse_core.domain import ids
from limnopulse_core.domain.ids import (
    SAFE_ID_PATTERN,
    asset_id_for_legacy_pond,
    default_component_id_for_legacy_device,
    default_probe_profile_id_for_legacy_device,
    default_site_id,
    deployment_id_for_legacy_device,
    is_canonical_id,
    quarantine_entry_id,
    replay_ingress_id,
    require_canonical_id,
    require_device_id,
    require_safe_id,
)
from tests.support.property_strategies import HEX_DIGITS, canonical_ids, safe_ids

GENERATORS: list[tuple[Callable[[], str], str]] = [
    (ids.new_tenant_id, "tnt"),
    (ids.new_pond_id, "pond"),
    (ids.new_device_id, "dev"),
    (ids.new_alert_rule_id, "rule"),
    (ids.new_site_id, "site"),
    (ids.new_asset_id, "ast"),
    (ids.new_component_id, "cmp"),
    (ids.new_probe_profile_id, "prb"),
    (ids.new_actuator_profile_id, "act"),
    (ids.new_integration_account_id, "ia"),
    (ids.new_device_integration_id, "di"),
    (ids.new_deployment_id, "dep"),
    (ids.new_capability_id, "cap"),
    (ids.new_ingest_credential_id, "ic"),
    (ids.new_ingress_id, "ing"),
]
DERIVED: list[tuple[Callable[[str, str], str], str]] = [
    (asset_id_for_legacy_pond, "ast"),
    (default_component_id_for_legacy_device, "cmp"),
    (default_probe_profile_id_for_legacy_device, "prb"),
    (deployment_id_for_legacy_device, "dep"),
]
SAFE_FIRST = string.ascii_letters + string.digits
SAFE_REST = SAFE_FIRST + "._:-"
PREFIXES = st.text(alphabet=string.ascii_lowercase, min_size=1, max_size=6)

identifier_like = st.text(
    alphabet=st.sampled_from([*SAFE_REST, "#", "/", " ", "\n", "_", "\u00e9", "\uff11", "A"])
    | st.characters(),
    max_size=140,
)


def mutated(base: st.SearchStrategy[str]) -> st.SearchStrategy[str]:
    return st.tuples(
        base, st.integers(0, 200), st.sampled_from(["#", " ", "\n", "/", "\u00e9", ""])
    ).map(lambda parts: parts[0][: parts[1]] + parts[2] + parts[0][parts[1] :])


candidates = (
    identifier_like
    | mutated(safe_ids())
    | safe_ids().map(lambda value: value + "x" * 128)
    | mutated(canonical_ids("dev"))
    | mutated(canonical_ids("site"))
    | canonical_ids("site").map(str.upper)
)


def is_safe(value: str) -> bool:
    return (
        1 <= len(value) <= 128
        and value[0] in SAFE_FIRST
        and all(char in SAFE_REST for char in value[1:])
    )


def is_canonical(value: str, prefix: str) -> bool:
    head, separator, digits = value.partition("_")
    return (
        head == prefix
        and separator == "_"
        and len(digits) == 32
        and all(char in HEX_DIGITS for char in digits)
    )


@pytest.mark.parametrize(("generate", "prefix"), GENERATORS, ids=[p for _, p in GENERATORS])
@given(st.uuids(version=4))
def test_generated_ids_are_canonical_and_safe(
    generate: Callable[[], str], prefix: str, value: UUID
) -> None:
    with patch.object(ids, "uuid4", return_value=value):
        generated = generate()

    assert generated == f"{prefix}_{value.hex}"
    assert SAFE_ID_PATTERN.fullmatch(generated)
    assert require_safe_id(generated) == generated
    assert require_canonical_id(generated, prefix) == generated
    assert is_canonical(generated, prefix)


@given(safe_ids(), safe_ids())
def test_default_site_ids_are_deterministic_canonical_and_injective(
    first: str, second: str
) -> None:
    site = default_site_id(first)

    assert site == default_site_id(first)
    assert is_canonical_id(site, "site")
    assert require_safe_id(site) == site
    assert (default_site_id(second) == site) == (first == second)


@pytest.mark.parametrize(("derive", "prefix"), DERIVED, ids=[p for _, p in DERIVED])
@given(safe_ids(), safe_ids(), safe_ids(), safe_ids())
def test_legacy_derived_ids_are_canonical_and_injective(
    derive: Callable[[str, str], str], prefix: str, tenant: str, item: str, other: str, more: str
) -> None:
    derived = derive(tenant, item)

    assert derived == derive(tenant, item)
    assert is_canonical_id(derived, prefix)
    assert (derive(other, more) == derived) == ((other, more) == (tenant, item))


@given(st.lists(safe_ids(), min_size=1, max_size=6), st.randoms(use_true_random=False))
def test_replay_ingress_ids_ignore_entry_order(keys: list[str], rng: Random) -> None:
    shuffled = list(keys)
    rng.shuffle(shuffled)

    replay = replay_ingress_id(keys)

    assert replay == replay_ingress_id(shuffled)
    assert is_canonical_id(replay, "ing")


def test_a_replay_group_needs_an_entry() -> None:
    with pytest.raises(ValueError, match="at least one"):
        replay_ingress_id([])


@given(canonical_ids("ing"), st.integers(0, 1000), st.text(max_size=64), st.text(max_size=64))
def test_quarantine_entry_ids_are_content_derived(
    ingress: str, ordinal: int, excerpt: str, other: str
) -> None:
    entry = quarantine_entry_id(ingress, ordinal, excerpt)

    assert entry == quarantine_entry_id(ingress, ordinal, excerpt)
    assert is_canonical_id(entry, "qtn")
    assert (quarantine_entry_id(ingress, ordinal, other) == entry) == (other == excerpt)


@given(candidates)
def test_safe_ids_are_exactly_the_documented_alphabet(value: str) -> None:
    if is_safe(value):
        assert require_safe_id(value) == value
    else:
        with pytest.raises(ValueError, match="identifier must match"):
            require_safe_id(value)


@given(candidates, PREFIXES)
def test_canonical_ids_are_exactly_prefix_and_32_lower_hex(value: str, prefix: str) -> None:
    for candidate_prefix in (prefix, "site", "dev"):
        assert is_canonical_id(value, candidate_prefix) == is_canonical(value, candidate_prefix)


@given(candidates)
def test_device_ids_are_canonical_when_dev_prefixed_and_safe_otherwise(value: str) -> None:
    expected = is_canonical(value, "dev") if value.startswith("dev_") else is_safe(value)

    if expected:
        assert require_device_id(value) == value
    else:
        with pytest.raises(ValueError):
            require_device_id(value)


def is_lowercase_word(prefix: str) -> bool:
    return bool(prefix) and all(char in string.ascii_lowercase for char in prefix)


@given(candidates, st.text(max_size=8).filter(lambda prefix: not is_lowercase_word(prefix)))
def test_malformed_prefixes_are_programming_errors(value: str, prefix: str) -> None:
    with pytest.raises(ValueError, match="canonical prefix"):
        is_canonical_id(value, prefix)
