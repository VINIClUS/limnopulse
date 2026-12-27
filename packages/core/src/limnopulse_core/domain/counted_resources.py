from limnopulse_core.domain.assets import SiteStatus
from limnopulse_core.domain.devices_v2 import ComponentStatus, DeviceStatus
from limnopulse_core.domain.ingestion import MQTT_DIRECT_PROVIDER_KEY
from limnopulse_core.domain.integrations import IntegrationAccountStatus

REPLACED_ALERT_RULE_STATUS = "replaced"
UNCOUNTED_COMPONENT_STATUSES = frozenset({ComponentStatus.REPLACED, ComponentStatus.DECOMMISSIONED})


def counts_site(status: SiteStatus) -> bool:
    return status is not SiteStatus.ARCHIVED


def counts_device(status: DeviceStatus) -> bool:
    return status is not DeviceStatus.DECOMMISSIONED


def counts_component(status: ComponentStatus) -> bool:
    return status not in UNCOUNTED_COMPONENT_STATUSES


def counts_connector_account(status: IntegrationAccountStatus, provider_key: str) -> bool:
    return (
        status is not IntegrationAccountStatus.REVOKED and provider_key != MQTT_DIRECT_PROVIDER_KEY
    )


def counts_alert_rule(status: str, *, enabled: bool) -> bool:
    return enabled and status != REPLACED_ALERT_RULE_STATUS


def net_change(*, before: bool, after: bool) -> int:
    return int(after) - int(before)
