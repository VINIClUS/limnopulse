import pytest

from limnopulse_api.core.config import Settings
from limnopulse_core.domain.billing import COUNTED_DIMENSIONS, EnforcementMode
from tests.support.ingestion_harness import IngestionTables, dynamodb_client
from tests.support.quota_farm import DEVICES, SITES, Farm, open_farm, operate

WALK = (
    ("site", "sites", 1),
    ("rename site", "sites", 1),
    ("archive site", "sites", 0),
    ("pond", "sites", 1),
    ("legacy device", "devices", 1),
    ("component", "components", 2),
    ("retire component", "components", 1),
    ("retire device", "devices", 0),
    ("account", "connector_accounts", 1),
    ("revoke account", "connector_accounts", 0),
    ("sleeping rule", "active_alert_rules", 0),
    ("toggle rule", "active_alert_rules", 1),
    ("replace rule", "active_alert_rules", 1),
)


@pytest.mark.parametrize("mode", EnforcementMode)
def test_every_counted_write_runs_on_dynamodb_local(
    mode: EnforcementMode, ingestion_tables: IngestionTables, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = Settings(
        app_env="test",
        billing_enforcement=mode,
        dynamodb_domain_table=ingestion_tables.domain,
        dynamodb_audit_table=ingestion_tables.audit,
    )

    def walk(farm: Farm) -> None:
        assert farm.usage() == {dimension.value: (0, True) for dimension in COUNTED_DIMENSIONS}
        farm.save(plan="farm@1")
        for operation, dimension, count in WALK:
            assert operate(farm, operation, 1) in {200, 201}, operation
            assert farm.usage()[dimension] == (count, True), operation
        farm.save(plan="trial@1")
        denied = farm.call("POST", SITES, {"name": "South"})
        created = [farm.call("POST", DEVICES, {"name": "D"}).status_code for _ in range(3)]
        enforced = mode is EnforcementMode.ENFORCE
        assert denied.status_code == (402 if enforced else 201)
        assert created == [201, 201, 402 if enforced else 201]

    for farm in open_farm(monkeypatch, config, dynamodb_client()):
        walk(farm)
