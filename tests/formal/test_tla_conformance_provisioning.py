import re
from pathlib import Path

import pytest

from limnopulse_core.domain.device_credentials import (
    LIVE_CREDENTIAL_STATUSES,
    PENDING_CREDENTIAL_STATUSES,
)
from limnopulse_core.domain.integrations import DeviceIntegrationStatus
from limnopulse_core.repositories.device_credentials import MAX_LIVE_CREDENTIALS
from limnopulse_core.services.device_provisioning import (
    ACTIVATING_INTEGRATION_STATUSES,
    ENROLLABLE_INTEGRATION_STATUSES,
    FAILABLE_CREDENTIAL_STATUSES,
    FENCED_CREDENTIAL_STATUSES,
    ISSUABLE_INTEGRATION_STATUSES,
    LAST_ENABLED_REVOKE_STATUS,
    ROTATABLE_INTEGRATION_STATUSES,
)
from tests.formal.test_tla_conformance_credentials import (
    CREDENTIAL_SPEC,
    FENCE_SPEC,
    spec_text,
    string_set,
)

FORMAL = CREDENTIAL_SPEC.parent
_STRINGS = re.compile(r'"([^"\\]*)"')


def action_body(path: Path, name: str) -> str:
    bodies = re.findall(
        rf"^{re.escape(name)}(?:\([^)]*\))?\s*==\s*\n(.*?)(?=^\S)",
        spec_text(path),
        flags=re.MULTILINE | re.DOTALL,
    )
    assert len(bodies) == 1, f"{path.name} must define {name} once"
    return " ".join(str(bodies[0]).split())


def guarded_set(body: str, pattern: str) -> set[str]:
    match = re.search(pattern, body)
    assert match is not None, pattern
    return set(_STRINGS.findall(match.group(1)))


def config_constants(path: Path) -> dict[str, str]:
    text = path.with_suffix(".cfg").read_text(encoding="utf-8")
    block = text.split("CONSTANTS", 1)[1].split("SPECIFICATION", 1)[0]
    return dict(re.findall(r"^\s*(\w+)\s*=\s*(\S.*?)\s*$", block, flags=re.MULTILINE))


def values(statuses: frozenset[DeviceIntegrationStatus]) -> set[str]:
    return {status.value for status in statuses}


def test_enroll_follows_the_spec_guard() -> None:
    body = action_body(CREDENTIAL_SPEC, "Enroll")

    assert values(ENROLLABLE_INTEGRATION_STATUSES) == guarded_set(
        body, r"integration \\in \{([^}]*)\} /\\ Live = \{\}"
    )
    assert "MarkerFree" in body


def test_rotate_follows_the_spec_guard() -> None:
    body = action_body(CREDENTIAL_SPEC, "Rotate")

    assert values(ROTATABLE_INTEGRATION_STATUSES) == guarded_set(
        body, r'integration = ("[a-z]+")'
    )
    assert "o \\in Enabled" in body and "MarkerFree" in body


def test_record_issued_follows_the_spec_guard() -> None:
    body = action_body(CREDENTIAL_SPEC, "RecordIssued")
    excluded = guarded_set(body, r'integration # ("[a-z]+")')

    assert values(ISSUABLE_INTEGRATION_STATUSES) == (
        string_set(CREDENTIAL_SPEC, "IntegrationStates") - excluded
    )
    assert 'credential[c] = "requested"' in body


def test_fail_follows_the_spec_guard() -> None:
    body = action_body(CREDENTIAL_SPEC, "Fail")

    assert "credential[c] \\in PendingStates" in body
    assert FAILABLE_CREDENTIAL_STATUSES == PENDING_CREDENTIAL_STATUSES


def test_activation_follows_the_spec() -> None:
    body = action_body(CREDENTIAL_SPEC, "EnableOnConnect")

    assert values(ACTIVATING_INTEGRATION_STATUSES) == guarded_set(
        body, r"IF integration \\in \{([^}]*)\}"
    )
    assert 'integration # "decommissioned"' in body
    complete = action_body(CREDENTIAL_SPEC, "Complete")
    assert 'credential[n] = "enabled"' in complete
    assert '"disabled"' in complete


def test_revoking_the_last_enabled_credential_follows_the_spec() -> None:
    body = action_body(CREDENTIAL_SPEC, "Revoke")

    assert guarded_set(body, r'Enabled = \{c\} /\\ IntegrationAllows\("active", ("[a-z]+")\)') == {
        LAST_ENABLED_REVOKE_STATUS.value
    }
    assert 'integration = "active"' in body


def test_the_live_credential_cap_is_the_spec_bound() -> None:
    text = spec_text(CREDENTIAL_SPEC)
    bound = re.search(r"^AtMostTwoLiveCredentials == Cardinality\(Live\) <= (\d+)$", text, re.M)

    assert bound is not None and int(bound.group(1)) == MAX_LIVE_CREDENTIALS
    assert "AtMostTwoLiveCredentials" in CREDENTIAL_SPEC.with_suffix(".cfg").read_text()


def test_the_sweep_covers_every_live_credential() -> None:
    assert config_constants(FENCE_SPEC)["SweepCoversInFlight"] == "TRUE"
    assert "SweepTargets == IF SweepCoversInFlight THEN LiveStates" in " ".join(
        spec_text(FENCE_SPEC).split()
    )
    assert FENCED_CREDENTIAL_STATUSES == LIVE_CREDENTIAL_STATUSES


@pytest.mark.parametrize(
    ("spec", "guard"),
    [
        (CREDENTIAL_SPEC, "RotationMarkerGuard"),
        (CREDENTIAL_SPEC, "VerifiedBeforeDisableGuard"),
        (CREDENTIAL_SPEC, "FailureKeepsOldGuard"),
        (CREDENTIAL_SPEC, "PrincipalMatchGuard"),
        (CREDENTIAL_SPEC, "DecommissionFenceGuard"),
        (CREDENTIAL_SPEC, "LastEnabledRevokeGuard"),
        (CREDENTIAL_SPEC, "TransitionTableGuard"),
        (FENCE_SPEC, "ConditionalIssueGuard"),
        (FENCE_SPEC, "ConditionalEnableGuard"),
        (FENCE_SPEC, "TransitionTableGuard"),
    ],
    ids=lambda item: item if isinstance(item, str) else item.stem,
)
def test_the_checked_configuration_enables_every_guard_the_service_implements(
    spec: Path, guard: str
) -> None:
    assert config_constants(spec)[guard] == "TRUE"
