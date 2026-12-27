from datetime import datetime

from limnopulse_core.domain.metric_catalog import metric_definition
from limnopulse_core.domain.telemetry_v2 import (
    CanonicalObservation,
    QualityFlag,
    QualityProvenance,
    StoredObservation,
    observation_event_id,
)


def stored_for(o: CanonicalObservation) -> StoredObservation:
    resolved = o.resolved
    return StoredObservation(
        event_id=o.event_id,
        observed_at=o.observation.observed_at,
        received_at=o.source.received_at,
        ingested_at=o.delivery.ingested_at,
        metric_key=o.observation.metric_key,
        value=o.observation.value,
        canonical_unit=o.observation.canonical_unit,
        site_id=resolved.site_id,
        asset_id=resolved.asset_id,
        device_id=resolved.device_id,
        component_id=resolved.component_id,
        probe_id=resolved.probe_id,
        deployment_id=resolved.deployment_id,
        quality_state=o.quality.state,
        quality_flags=o.quality.flags,
        quality_provenance=o.quality.provenance,
        sequence=o.observation.sequence,
        source_type=o.source.source_type,
    )


def variant(
    o: CanonicalObservation,
    *,
    observed_at: datetime | None = None,
    received_at: datetime | None = None,
    ingested_at: datetime | None = None,
    metric_key: str | None = None,
    component_id: str | None = None,
    probe_id: object = ...,
    replay: bool = False,
) -> CanonicalObservation:
    """A valid copy with new times/identity; event_id recomputed, quality mirrors kept."""
    data = o.model_dump()
    if observed_at is not None:
        data["observation"]["observed_at"] = observed_at
    if received_at is not None:
        data["source"]["received_at"] = received_at
    if ingested_at is not None:
        data["delivery"]["ingested_at"] = ingested_at
    if metric_key is not None:
        definition = metric_definition(metric_key)
        assert definition is not None
        data["observation"]["metric_key"] = metric_key
        data["observation"]["canonical_unit"] = definition.canonical_unit
        data["observation"]["source_unit"] = definition.canonical_unit
        data["observation"]["value_type"] = definition.value_type
    if component_id is not None:
        data["resolved"]["component_id"] = component_id
    if probe_id is not ...:
        data["resolved"]["probe_id"] = probe_id
    if replay:
        data["quality"]["flags"] = (QualityFlag.DELAYED, QualityFlag.REPLAY)
        data["quality"]["provenance"] = (
            QualityProvenance.SCHEMA_VALIDATION,
            QualityProvenance.UNIT_MAPPING,
            QualityProvenance.TIMELINESS,
            QualityProvenance.REPLAY,
        )
        data["delivery"]["delayed"] = True
        data["delivery"]["replay"] = True
    data["event_id"] = observation_event_id(
        data["resolved"]["tenant_id"],
        data["resolved"]["component_id"],
        data["observation"]["metric_key"],
        data["observation"]["observed_at"],
    )
    return CanonicalObservation.model_validate(data)
