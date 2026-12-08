import asyncio
import random
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from botocore.exceptions import ClientError

from limnopulse_core.adapters.dynamodb_deployments import RESOLUTION_HORIZON_ATTRIBUTE
from limnopulse_core.adapters.dynamodb_v2 import (
    DynamoConditionalConflict,
    DynamoV2KeyBuilder,
    DynamoV2RepositoryBase,
    canonical_timestamp_key,
    component_ingest_state_from_item,
    connector_health_from_item,
)
from limnopulse_core.domain.device_credentials import CredentialStatus
from limnopulse_core.domain.ingestion import (
    BoundCredential,
    ComponentIngestState,
    ConnectorHealth,
    IngestMarks,
    IngressAcceptance,
    IngressAcceptanceResult,
)
from limnopulse_core.domain.integrations import DeviceIntegrationStatus

_SIMPLE = "attribute_not_exists(#m) OR #m < :t"
_PAIRED = "attribute_not_exists(#m) OR #m < :t OR (#m = :t AND #tb < :tb)"
_ACCEPT_ATTEMPTS = 4
_CONTENTION_PAUSE_SECONDS = 0.025
_COMPLETION_ENTITY_TYPE = "ingress_completion"
_CERTIFICATE_BINDING_ENTITY_TYPE = "certificate_binding"
_LEDGER_INDEX = 0


@dataclass(frozen=True)
class _MarkRow:
    key: Mapping[str, str]
    identity: Mapping[str, object]
    simple: tuple[tuple[str, datetime | None], ...]
    paired: tuple[tuple[str, datetime | None, str, object], ...]


@dataclass(frozen=True)
class _Raise:
    assignments: tuple[str, ...]
    conditions: tuple[str, ...]
    names: Mapping[str, str]
    values: Mapping[str, object]


def _mark_rows(marks: IngestMarks, keys: DynamoV2KeyBuilder) -> tuple[_MarkRow, ...]:
    rows: list[_MarkRow] = []
    for mark in marks.component_marks:
        rows.append(
            _MarkRow(
                key=keys.component_ingest_state(mark.component_id),
                identity={
                    "entity_type": "component_ingest_state",
                    "tenant_id": marks.tenant_id,
                    "component_id": mark.component_id,
                    "device_id": marks.device_id,
                },
                simple=(
                    ("last_received_at", mark.received_at),
                    ("last_ingested_at", mark.ingested_at),
                ),
                paired=(
                    ("last_observed_at", mark.observed_at, "last_observed_sequence", mark.sequence),
                ),
            )
        )
    if marks.device_mark is not None and marks.device_id is not None:
        rows.append(
            _MarkRow(
                key=keys.device_ingest_state(marks.device_id),
                identity={
                    "entity_type": "device_ingest_state",
                    "tenant_id": marks.tenant_id,
                    "device_id": marks.device_id,
                },
                simple=(
                    ("last_received_at", marks.device_mark.received_at),
                    ("last_ingested_at", marks.device_mark.ingested_at),
                ),
                paired=(),
            )
        )
    connector = marks.connector_mark
    rows.append(
        _MarkRow(
            key=keys.connector_health(marks.integration_account_id),
            identity={
                "entity_type": "connector_health",
                "tenant_id": marks.tenant_id,
                "integration_account_id": marks.integration_account_id,
            },
            simple=(
                ("last_received_at", connector.received_at),
                ("last_accepted_at", connector.accepted_at),
            ),
            paired=(
                (
                    "last_quarantined_at",
                    connector.quarantined_at,
                    "last_quarantine_reason",
                    connector.quarantine_reason,
                ),
                (
                    "last_fenced_at",
                    connector.fenced_at,
                    "last_fence_reason",
                    connector.fence_reason,
                ),
            ),
        )
    )
    return tuple(rows)


def _pending_raise(row: _MarkRow, stored: Mapping[str, object] | None) -> _Raise | None:
    current = stored or {}
    assignments: list[str] = []
    conditions: list[str] = []
    names: dict[str, str] = {}
    values: dict[str, object] = {}
    for index, (name, value) in enumerate(row.simple):
        if value is None:
            continue
        mark = canonical_timestamp_key(value)
        previous = current.get(name)
        if isinstance(previous, str) and previous >= mark:
            continue
        names[f"#s{index}"] = name
        values[f":s{index}"] = mark
        assignments.append(f"#s{index} = :s{index}")
        conditions.append(f"(attribute_not_exists(#s{index}) OR #s{index} < :s{index})")
    for index, (name, value, breaker, tie) in enumerate(row.paired):
        if value is None:
            continue
        mark = canonical_timestamp_key(value)
        previous = current.get(name)
        previous_tie = current.get(breaker)
        if isinstance(previous, str) and (
            previous > mark or (previous == mark and not _tie_raises(previous_tie, tie))
        ):
            continue
        names.update({f"#p{index}": name, f"#q{index}": breaker})
        values.update({f":p{index}": mark, f":q{index}": tie})
        assignments.extend((f"#p{index} = :p{index}", f"#q{index} = :q{index}"))
        conditions.append(
            f"(attribute_not_exists(#p{index}) OR #p{index} < :p{index}"
            f" OR (#p{index} = :p{index} AND #q{index} < :q{index}))"
        )
    if not assignments:
        return None
    for index, (attribute, identity_value) in enumerate(row.identity.items()):
        names[f"#i{index}"] = attribute
        values[f":i{index}"] = identity_value
        assignments.append(f"#i{index} = if_not_exists(#i{index}, :i{index})")
    return _Raise(tuple(assignments), tuple(conditions), names, values)


async def _contention_pause(attempt: int) -> None:
    await asyncio.sleep(random.uniform(0, _CONTENTION_PAUSE_SECONDS * (1 << attempt)))


def _tie_raises(previous: object, tie: object) -> bool:
    if isinstance(previous, int) and isinstance(tie, int):
        return previous < tie
    if isinstance(previous, str) and isinstance(tie, str):
        return previous < tie
    return False


class DynamoIngestStateRepository(DynamoV2RepositoryBase):
    async def get_component_states(
        self, tenant_id: str, component_ids: Sequence[str]
    ) -> dict[str, ComponentIngestState]:
        states: dict[str, ComponentIngestState] = {}
        for component_id in dict.fromkeys(component_ids):
            item = await self.get_item(
                self.keys.component_ingest_state(component_id), consistent=True
            )
            if item is not None and item.get("tenant_id") == tenant_id:
                states[component_id] = component_ingest_state_from_item(item)
        return states

    async def apply_ingest_marks(self, marks: IngestMarks) -> None:
        for mark in marks.component_marks:
            key = self.keys.component_ingest_state(mark.component_id)
            identity = {
                "entity_type": "component_ingest_state",
                "tenant_id": marks.tenant_id,
                "component_id": mark.component_id,
                "device_id": marks.device_id,
            }
            await self._advance(key, identity, "last_received_at", mark.received_at)
            await self._advance(key, identity, "last_ingested_at", mark.ingested_at)
            await self._advance(
                key,
                identity,
                "last_observed_at",
                mark.observed_at,
                breaker=("last_observed_sequence", mark.sequence),
            )
        if marks.device_mark is not None and marks.device_id is not None:
            key = self.keys.device_ingest_state(marks.device_id)
            identity = {
                "entity_type": "device_ingest_state",
                "tenant_id": marks.tenant_id,
                "device_id": marks.device_id,
            }
            await self._advance(key, identity, "last_received_at", marks.device_mark.received_at)
            await self._advance(key, identity, "last_ingested_at", marks.device_mark.ingested_at)
        connector = marks.connector_mark
        key = self.keys.connector_health(marks.integration_account_id)
        identity = {
            "entity_type": "connector_health",
            "tenant_id": marks.tenant_id,
            "integration_account_id": marks.integration_account_id,
        }
        await self._advance(key, identity, "last_received_at", connector.received_at)
        await self._advance(key, identity, "last_accepted_at", connector.accepted_at)
        await self._advance(
            key,
            identity,
            "last_quarantined_at",
            connector.quarantined_at,
            breaker=("last_quarantine_reason", connector.quarantine_reason),
        )
        await self._advance(
            key,
            identity,
            "last_fenced_at",
            connector.fenced_at,
            breaker=("last_fence_reason", connector.fence_reason),
        )

    async def advance_resolution_horizons(
        self, tenant_id: str, device_id: str, horizons: Mapping[str, datetime]
    ) -> None:
        for component_id, horizon in sorted(horizons.items()):
            identity = {
                "entity_type": "component_ingest_state",
                "tenant_id": tenant_id,
                "component_id": component_id,
                "device_id": device_id,
            }
            await self._advance(
                self.keys.component_ingest_state(component_id),
                identity,
                RESOLUTION_HORIZON_ATTRIBUTE,
                horizon,
            )

    async def is_ingress_completed(self, ingress_id: str) -> bool:
        item = await self.get_item(self.keys.ingress_completion(ingress_id), consistent=True)
        return item is not None and item.get("entity_type") == _COMPLETION_ENTITY_TYPE

    async def get_bound_credential(
        self, provider_key: str, certificate_fingerprint: str
    ) -> BoundCredential | None:
        item = await self.get_item(
            self.keys.certificate_binding(provider_key, certificate_fingerprint), consistent=True
        )
        if item is None or item.get("entity_type") != _CERTIFICATE_BINDING_ENTITY_TYPE:
            return None
        return BoundCredential(
            tenant_id=item["tenant_id"],
            device_integration_id=item["device_integration_id"],
            status=CredentialStatus(item["status"]),
        )

    async def accept_ingress(self, acceptance: IngressAcceptance) -> IngressAcceptanceResult:
        rows = _mark_rows(acceptance.marks, self.keys)
        for attempt in range(_ACCEPT_ATTEMPTS):
            if attempt:
                await _contention_pause(attempt)
            raises = [(row, await self._raise_for(row)) for row in rows]
            actions, integration_index, certificate_index = self._acceptance_actions(
                acceptance, [(row, pending) for row, pending in raises if pending is not None]
            )
            try:
                await self.transact_write(actions)
            except DynamoConditionalConflict as conflict:
                failed = set(conflict.failed_indexes)
                if _LEDGER_INDEX in failed:
                    return IngressAcceptanceResult.ALREADY_COMPLETED
                if integration_index in failed:
                    return IngressAcceptanceResult.INTEGRATION_NOT_ACTIVE
                if certificate_index in failed:
                    return IngressAcceptanceResult.CREDENTIAL_NOT_ENABLED
                continue
            except ClientError as error:
                if error.response.get("Error", {}).get("Code") != "TransactionCanceledException":
                    raise
                continue
            return IngressAcceptanceResult.ACCEPTED
        return IngressAcceptanceResult.CONTENDED

    async def _raise_for(self, row: _MarkRow) -> _Raise | None:
        stored = await self.get_item(row.key, consistent=True)
        return _pending_raise(row, stored)

    def _acceptance_actions(
        self, acceptance: IngressAcceptance, raises: Sequence[tuple[_MarkRow, _Raise]]
    ) -> tuple[list[dict[str, Any]], int, int]:
        actions: list[dict[str, Any]] = [
            {
                "Put": self.put_request(
                    {
                        **self.keys.ingress_completion(acceptance.ingress_id),
                        "entity_type": _COMPLETION_ENTITY_TYPE,
                        "ingress_id": acceptance.ingress_id,
                        "tenant_id": acceptance.tenant_id,
                        "outcome": acceptance.outcome.value,
                        "completed_at": canonical_timestamp_key(acceptance.completed_at),
                        "expires_at": acceptance.expires_at,
                    },
                    condition="attribute_not_exists(PK)",
                )
            }
        ]
        integration_index = certificate_index = -1
        if acceptance.integration_guard is not None:
            integration_index = len(actions)
            actions.append(
                {
                    "ConditionCheck": self.condition_check_request(
                        self.keys.device_integration(
                            acceptance.tenant_id, acceptance.integration_guard
                        ),
                        condition="#status = :active",
                        names={"#status": "status"},
                        values={":active": DeviceIntegrationStatus.ACTIVE.value},
                    )
                }
            )
        guard = acceptance.certificate_guard
        if guard is not None:
            certificate_index = len(actions)
            actions.append(
                {
                    "ConditionCheck": self.condition_check_request(
                        self.keys.certificate_binding(
                            guard.provider_key, guard.certificate_fingerprint
                        ),
                        condition=(
                            "#status = :enabled AND #tenant_id = :tenant_id"
                            " AND #device_integration_id = :device_integration_id"
                        ),
                        names={
                            "#status": "status",
                            "#tenant_id": "tenant_id",
                            "#device_integration_id": "device_integration_id",
                        },
                        values={
                            ":enabled": CredentialStatus.ENABLED.value,
                            ":tenant_id": acceptance.tenant_id,
                            ":device_integration_id": guard.device_integration_id,
                        },
                    )
                }
            )
        for row, pending in raises:
            actions.append(
                {
                    "Update": self.update_request(
                        row.key,
                        update_expression="SET " + ", ".join(pending.assignments),
                        condition=" AND ".join(pending.conditions),
                        names=pending.names,
                        values=pending.values,
                    )
                }
            )
        return actions, integration_index, certificate_index

    async def get_connector_health(
        self, tenant_id: str, integration_account_id: str
    ) -> ConnectorHealth | None:
        item = await self.get_item(
            self.keys.connector_health(integration_account_id), consistent=True
        )
        if item is None or item.get("tenant_id") != tenant_id:
            return None
        return connector_health_from_item(item)

    async def _advance(
        self,
        key: Mapping[str, str],
        identity: Mapping[str, Any],
        name: str,
        value: datetime | None,
        *,
        breaker: tuple[str, Any] | None = None,
    ) -> None:
        if value is None:
            return
        names = {"#m": name}
        values: dict[str, Any] = {":t": canonical_timestamp_key(value)}
        assignments = ["#m = :t"]
        condition = _SIMPLE
        if breaker is not None:
            names["#tb"] = breaker[0]
            values[":tb"] = breaker[1]
            assignments.append("#tb = :tb")
            condition = _PAIRED
        for attribute, identity_value in identity.items():
            assignments.append(f"{attribute} = if_not_exists({attribute}, :{attribute})")
            values[f":{attribute}"] = identity_value
        request = self.update_request(
            key,
            update_expression="SET " + ", ".join(assignments),
            condition=condition,
            names=names,
            values=values,
        )
        try:
            await self.update_item(request)
        except DynamoConditionalConflict:
            return
