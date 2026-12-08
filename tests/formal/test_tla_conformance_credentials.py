import itertools
import re
from pathlib import Path

import pytest

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.device_credentials import (
    BACKING_CREDENTIAL_STATUSES,
    LIVE_CREDENTIAL_STATUSES,
    PENDING_CREDENTIAL_STATUSES,
    CredentialStatus,
    credential_transition_allowed,
    ensure_credential_transition,
)
from limnopulse_core.domain.integrations import (
    DeviceIntegrationStatus,
    ensure_device_integration_transition,
)

FORMAL = Path(__file__).resolve().parents[2] / "formal" / "tla"
CREDENTIAL_SPEC = FORMAL / "CredentialLifecycle.tla"
FENCE_SPEC = FORMAL / "DecommissionFence.tla"
SPECS = (CREDENTIAL_SPEC, FENCE_SPEC)

_STRING = r'"([^"\\]*)"'
_PAIR = re.compile(rf"<<\s*{_STRING}\s*,\s*{_STRING}\s*>>")
_SINGLE = re.compile(_STRING)


def spec_text(path: Path) -> str:
    text = path.read_text(encoding="utf-8")
    previous = None
    while previous != text:
        previous = text
        text = re.sub(r"\(\*(?:(?!\(\*)(?!\*\)).)*\*\)", " ", text, flags=re.DOTALL)
    return re.sub(r"\\\*[^\n]*", "", text)


def definition_body(path: Path, name: str) -> str:
    bodies = re.findall(
        rf"^{re.escape(name)}\s*==\s*\{{(.*?)\}}\s*$",
        spec_text(path),
        flags=re.MULTILINE | re.DOTALL,
    )
    assert len(bodies) == 1, f"{path.name} must define {name} once as a set literal"
    return str(bodies[0])


def string_set(path: Path, name: str) -> set[str]:
    body = definition_body(path, name)
    leftover = _SINGLE.sub("", body).replace(",", "").strip()
    assert leftover == "", f"{name} holds more than strings: {leftover!r}"
    return {match.group(1) for match in _SINGLE.finditer(body)}


def pair_set(path: Path, name: str) -> set[tuple[str, str]]:
    body = definition_body(path, name)
    leftover = _PAIR.sub("", body).replace(",", "").strip()
    assert leftover == "", f"{name} holds more than string pairs: {leftover!r}"
    return {(match.group(1), match.group(2)) for match in _PAIR.finditer(body)}


def python_credential_transitions() -> set[tuple[str, str]]:
    return {
        (current.value, target.value)
        for current, target in itertools.product(CredentialStatus, repeat=2)
        if current != target and credential_transition_allowed(current, target)
    }


def python_integration_transitions() -> set[tuple[str, str]]:
    allowed: set[tuple[str, str]] = set()
    for current, target in itertools.product(DeviceIntegrationStatus, repeat=2):
        if current == target:
            continue
        try:
            ensure_device_integration_transition(current, target)
        except ConflictError:
            continue
        allowed.add((current.value, target.value))
    return allowed


@pytest.mark.parametrize("path", SPECS, ids=lambda path: path.name)
def test_credential_states_equal_the_python_enum(path: Path) -> None:
    assert string_set(path, "CredentialStates") == {status.value for status in CredentialStatus}


@pytest.mark.parametrize("path", SPECS, ids=lambda path: path.name)
def test_integration_states_equal_the_python_enum(path: Path) -> None:
    assert string_set(path, "IntegrationStates") == {
        status.value for status in DeviceIntegrationStatus
    }


@pytest.mark.parametrize("path", SPECS, ids=lambda path: path.name)
def test_credential_transitions_equal_the_python_transition_function(path: Path) -> None:
    assert pair_set(path, "CredentialTransitions") == python_credential_transitions()


@pytest.mark.parametrize("path", SPECS, ids=lambda path: path.name)
def test_integration_transitions_equal_the_python_transition_function(path: Path) -> None:
    assert pair_set(path, "IntegrationTransitions") == python_integration_transitions()


@pytest.mark.parametrize("path", SPECS, ids=lambda path: path.name)
def test_live_states_equal_the_python_live_set(path: Path) -> None:
    assert string_set(path, "LiveStates") == {status.value for status in LIVE_CREDENTIAL_STATUSES}


def test_pending_and_backing_states_equal_the_python_sets() -> None:
    assert string_set(CREDENTIAL_SPEC, "PendingStates") == {
        status.value for status in PENDING_CREDENTIAL_STATUSES
    }
    assert string_set(CREDENTIAL_SPEC, "BackingStates") == {
        status.value for status in BACKING_CREDENTIAL_STATUSES
    }


def test_every_spec_transition_names_only_declared_states() -> None:
    for path in SPECS:
        credential_states = string_set(path, "CredentialStates")
        integration_states = string_set(path, "IntegrationStates")
        assert {state for pair in pair_set(path, "CredentialTransitions") for state in pair} <= (
            credential_states
        )
        assert {
            state for pair in pair_set(path, "IntegrationTransitions") for state in pair
        } <= integration_states


@pytest.mark.parametrize(
    ("current", "target"),
    list(itertools.product(CredentialStatus, repeat=2)),
    ids=lambda status: status.value,
)
def test_the_python_transition_function_follows_the_spec_for_every_pair(
    current: CredentialStatus, target: CredentialStatus
) -> None:
    spec = pair_set(CREDENTIAL_SPEC, "CredentialTransitions")

    if current == target or (current.value, target.value) in spec:
        ensure_credential_transition(current, target)
    else:
        with pytest.raises(ConflictError):
            ensure_credential_transition(current, target)
