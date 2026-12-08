from limnopulse_core.domain.ids import is_canonical_id, require_canonical_id
from limnopulse_core.domain.ingestion import MQTT_DIRECT_PROVIDER_KEY
from limnopulse_core.services.provider_identity_naming import require_environment_name

AWS_IOT_PROVIDER_KEY = MQTT_DIRECT_PROVIDER_KEY
THING_NAME_PREFIX = "lp"
DEVICE_TOPIC_ROOT = "lp/v2"
DEVICE_PUBLISH_STREAMS = ("telemetry", "health", "state/reported")
PRESENCE_CONNECTED_TOPIC = "$aws/events/presence/connected/+"

TELEMETRY_RULE_SQL = (
    "SELECT encode(*, 'base64') AS payload_b64, topic(3) AS device_integration_id, "
    "topic(4) AS stream, clientid() AS client_id, principal() AS principal_id, "
    "timestamp() AS received_at_ms, 'provider-ingress@1' AS schema FROM 'lp/v2/+/+' "
    "WHERE topic(4) = 'telemetry' OR topic(4) = 'health'"
)
PRESENCE_RULE_SQL_TEMPLATE = (
    "SELECT clientId AS client_id, principalIdentifier AS principal_id, "
    "eventType AS event_type, timestamp AS occurred_at_ms, "
    "sessionIdentifier AS session_id, 'connection-event@1' AS schema "
    f"FROM '{PRESENCE_CONNECTED_TOPIC}' "
    "WHERE startswith(clientId, '{thing_name_prefix}')"
)


def thing_name_prefix(environment: str) -> str:
    return f"{THING_NAME_PREFIX}-{require_environment_name(environment)}-"


def presence_rule_sql(environment: str) -> str:
    return PRESENCE_RULE_SQL_TEMPLATE.format(thing_name_prefix=thing_name_prefix(environment))


def device_topics(device_integration_id: str) -> tuple[str, ...]:
    require_canonical_id(device_integration_id, "di")
    return tuple(
        f"{DEVICE_TOPIC_ROOT}/{device_integration_id}/{stream}" for stream in DEVICE_PUBLISH_STREAMS
    )


class AwsIotThingNaming:
    def __init__(self, environment: str) -> None:
        self._prefix = thing_name_prefix(environment)

    @property
    def provider_key(self) -> str:
        return AWS_IOT_PROVIDER_KEY

    @property
    def identity_prefix(self) -> str:
        return self._prefix

    def identity_name(self, device_integration_id: str) -> str:
        return self._prefix + require_canonical_id(device_integration_id, "di")

    def device_integration_id_of(self, identity_name: str) -> str | None:
        if not identity_name.startswith(self._prefix):
            return None
        candidate = identity_name.removeprefix(self._prefix)
        return candidate if is_canonical_id(candidate, "di") else None
