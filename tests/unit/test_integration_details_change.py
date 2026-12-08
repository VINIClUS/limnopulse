from typing import Any

import pytest

from limnopulse_core.domain.integrations import DeviceIntegration, DeviceIntegrationStatus
from limnopulse_core.repositories.device_credentials import (
    DeviceCredentialRepository,
    IntegrationDetailsChange,
)
from tests.support.device_provisioning_contract_kits import NOW, details_change, integration
from tests.support.device_provisioning_fakes import FakeProvisioningStore


def updated(current: DeviceIntegration, **changes: Any) -> DeviceIntegration:
    return DeviceIntegration.model_validate(
        {**current.model_dump(), "updated_at": NOW, "version": current.version + 1, **changes}
    )


def test_a_details_change_moves_only_the_details() -> None:
    change = details_change(integration(), {"identity_name": "device-a"})

    assert change.updated.provider_details == {"identity_name": "device-a"}
    assert change.updated.version == 2


@pytest.mark.parametrize(
    "changes",
    [
        {"status": DeviceIntegrationStatus.ACTIVE},
        {"device_id": "dev-9"},
        {"external_identity_hash": "c" * 64},
        {"provider_key": "https_direct"},
    ],
)
def test_a_details_change_refuses_any_other_field(changes: dict[str, Any]) -> None:
    current = integration()
    with pytest.raises(ValueError):
        IntegrationDetailsChange(current=current, updated=updated(current, **changes))


def test_a_details_change_bumps_the_version_by_one() -> None:
    current = integration()
    with pytest.raises(ValueError):
        IntegrationDetailsChange(
            current=current, updated=updated(current, version=3, provider_details={"a": "b"})
        )


def test_the_fake_store_still_implements_the_port() -> None:
    assert isinstance(FakeProvisioningStore(), DeviceCredentialRepository)
