from typing import Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from limnopulse_api.api.v1.schemas.common import VersionedResponse
from limnopulse_api.domain.alerts import (
    AlertAggregation,
    AlertDuration,
    AlertMetricKey,
    AlertOperator,
    AlertRuleName,
    AlertSeverity,
    AlertWindow,
    require_component_for_device_metric,
)
from limnopulse_core.domain.v2_common import SafeId


class AlertRuleDefinition(BaseModel):
    model_config = ConfigDict(extra="forbid")

    asset_id: SafeId
    component_id: SafeId | None = None
    metric_key: AlertMetricKey
    name: AlertRuleName
    operator: AlertOperator
    threshold: float = Field(allow_inf_nan=False)
    aggregation: AlertAggregation
    window: AlertWindow
    duration: AlertDuration
    severity: AlertSeverity
    cooldown_seconds: int = Field(ge=60, le=86_400)
    enabled: bool

    @model_validator(mode="after")
    def device_metrics_require_component(self) -> Self:
        require_component_for_device_metric(self.metric_key, self.component_id)
        return self


class AlertRuleCreate(AlertRuleDefinition):
    pass


class AlertRuleUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(ge=1)
    name: AlertRuleName | None = None
    operator: AlertOperator | None = None
    threshold: float | None = Field(default=None, allow_inf_nan=False)
    aggregation: AlertAggregation | None = None
    window: AlertWindow | None = None
    duration: AlertDuration | None = None
    severity: AlertSeverity | None = None
    cooldown_seconds: int | None = Field(default=None, ge=60, le=86_400)
    enabled: bool | None = None

    @model_validator(mode="after")
    def require_non_null_change(self) -> Self:
        changed_fields = self.model_fields_set - {"expected_version"}
        if not changed_fields:
            raise ValueError("at least one mutable field is required")
        if any(getattr(self, field_name) is None for field_name in changed_fields):
            raise ValueError("mutable fields cannot be null")
        return self

    def updates(self) -> dict[str, object]:
        return self.model_dump(
            mode="python",
            exclude={"expected_version"},
            exclude_unset=True,
        )


class AlertRuleReplace(AlertRuleDefinition):
    expected_version: int = Field(ge=1)


class AlertRuleResponse(VersionedResponse):
    tenant_id: str
    rule_id: str
    asset_id: str
    component_id: str | None = None
    metric_key: str
    name: str
    operator: AlertOperator
    threshold: float
    aggregation: AlertAggregation
    window: str
    duration: str
    severity: AlertSeverity
    cooldown_seconds: int
    enabled: bool
    replaces_rule_id: str | None = None
    replaced_by_rule_id: str | None = None


class AlertRuleListResponse(BaseModel):
    items: list[AlertRuleResponse]


class AlertRuleReplacementResponse(BaseModel):
    replaced: AlertRuleResponse
    replacement: AlertRuleResponse
