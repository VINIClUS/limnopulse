import json
from collections.abc import Mapping
from enum import StrEnum
from hashlib import sha256
from types import MappingProxyType
from typing import Annotated, Literal, Self

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

MAX_LIMIT = 1_000_000_000
MAX_HISTORY_DAYS = 36_500
MAX_PLAN_VERSION = 999_999
PLAN_VERSION_ID_PATTERN = r"^[a-z]+@[1-9][0-9]{0,5}$"


class PlanKey(StrEnum):
    TRIAL = "trial"
    STARTER = "starter"
    FARM = "farm"
    PRO = "pro"
    BUSINESS = "business"
    GRANDFATHERED = "grandfathered"
    ENTERPRISE = "enterprise"


def _require_known_plan_key(value: str) -> str:
    PlanKey(value.partition("@")[0])
    return value


def _require_no_overage(value: bool) -> bool:
    if value:
        raise ValueError("automatic SMS overage is disabled")
    return value


Limit = Annotated[int, Field(ge=0, le=MAX_LIMIT)]
PlanVersionId = Annotated[
    str, Field(pattern=PLAN_VERSION_ID_PATTERN), AfterValidator(_require_known_plan_key)
]


class SmsEntitlement(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    critical: bool
    monthly_messages_max: Limit
    monthly_budget_minor: Limit
    monthly_budget_currency: Literal["USD"]
    max_price_per_message_minor: Limit
    overage: Annotated[bool, AfterValidator(_require_no_overage)]


class Entitlements(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    sites_max: Limit
    devices_max: Limit
    components_max: Limit
    connector_accounts_max: Limit
    active_alert_rules_max: Limit
    history_days: Annotated[int, Field(ge=0, le=MAX_HISTORY_DAYS)]
    push_destinations_per_user_max: Limit
    sms: SmsEntitlement
    manual_commands: bool
    assisted_commands: bool
    automatic_policies: bool


class PlanVersion(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    plan_key: Annotated[PlanKey, Field(strict=False)]
    version: Annotated[int, Field(ge=1, le=MAX_PLAN_VERSION)]
    entitlements: Entitlements

    @property
    def plan_version_id(self) -> str:
        return f"{self.plan_key.value}@{self.version}"

    @property
    def digest(self) -> str:
        return _digest(self.model_dump(mode="json"))


class EnterprisePlanVersion(PlanVersion):
    @model_validator(mode="after")
    def validate_plan_key(self) -> Self:
        if self.plan_key is not PlanKey.ENTERPRISE:
            raise ValueError("only an enterprise PlanVersion is a contract record")
        return self


def canonical_json(document: object) -> str:
    return json.dumps(document, ensure_ascii=True, separators=(",", ":"), sort_keys=True)


def _digest(document: object) -> str:
    return sha256(canonical_json(document).encode("ascii")).hexdigest()


def _sms(messages: int, budget_minor: int, max_price_minor: int) -> SmsEntitlement:
    return SmsEntitlement(
        critical=messages > 0,
        monthly_messages_max=messages,
        monthly_budget_minor=budget_minor,
        monthly_budget_currency="USD",
        max_price_per_message_minor=max_price_minor,
        overage=False,
    )


_NO_SMS = _sms(0, 0, 0)

LAUNCH_CATALOG: tuple[PlanVersion, ...] = (
    PlanVersion(
        plan_key=PlanKey.TRIAL,
        version=1,
        entitlements=Entitlements(
            sites_max=1,
            devices_max=2,
            components_max=4,
            connector_accounts_max=0,
            active_alert_rules_max=3,
            history_days=7,
            push_destinations_per_user_max=1,
            sms=_NO_SMS,
            manual_commands=False,
            assisted_commands=False,
            automatic_policies=False,
        ),
    ),
    PlanVersion(
        plan_key=PlanKey.STARTER,
        version=1,
        entitlements=Entitlements(
            sites_max=1,
            devices_max=5,
            components_max=15,
            connector_accounts_max=0,
            active_alert_rules_max=20,
            history_days=30,
            push_destinations_per_user_max=2,
            sms=_NO_SMS,
            manual_commands=False,
            assisted_commands=False,
            automatic_policies=False,
        ),
    ),
    PlanVersion(
        plan_key=PlanKey.FARM,
        version=1,
        entitlements=Entitlements(
            sites_max=3,
            devices_max=25,
            components_max=75,
            connector_accounts_max=1,
            active_alert_rules_max=100,
            history_days=90,
            push_destinations_per_user_max=3,
            sms=_sms(10, 50, 5),
            manual_commands=True,
            assisted_commands=False,
            automatic_policies=False,
        ),
    ),
    PlanVersion(
        plan_key=PlanKey.PRO,
        version=1,
        entitlements=Entitlements(
            sites_max=10,
            devices_max=100,
            components_max=300,
            connector_accounts_max=5,
            active_alert_rules_max=500,
            history_days=365,
            push_destinations_per_user_max=5,
            sms=_sms(50, 250, 5),
            manual_commands=True,
            assisted_commands=True,
            automatic_policies=False,
        ),
    ),
    PlanVersion(
        plan_key=PlanKey.BUSINESS,
        version=1,
        entitlements=Entitlements(
            sites_max=50,
            devices_max=500,
            components_max=1500,
            connector_accounts_max=20,
            active_alert_rules_max=2000,
            history_days=730,
            push_destinations_per_user_max=10,
            sms=_sms(250, 1250, 5),
            manual_commands=True,
            assisted_commands=True,
            automatic_policies=False,
        ),
    ),
    PlanVersion(
        plan_key=PlanKey.GRANDFATHERED,
        version=1,
        entitlements=Entitlements(
            sites_max=50,
            devices_max=500,
            components_max=1500,
            connector_accounts_max=20,
            active_alert_rules_max=2000,
            history_days=730,
            push_destinations_per_user_max=10,
            sms=_NO_SMS,
            manual_commands=False,
            assisted_commands=False,
            automatic_policies=False,
        ),
    ),
)
LAUNCH_CATALOG_DIGEST = "cd64843b2a35a09ceedcc91ef250dcc0dabbfeb3878fcba180af663591db39d8"

_CATALOG_BY_ID: Mapping[str, PlanVersion] = MappingProxyType(
    {plan.plan_version_id: plan for plan in LAUNCH_CATALOG}
)


def catalog_digest(catalog: tuple[PlanVersion, ...]) -> str:
    return _digest([plan.model_dump(mode="json") for plan in catalog])


def catalog_plan_version(plan_version_id: str) -> PlanVersion | None:
    return _CATALOG_BY_ID.get(plan_version_id)


def parse_enterprise_plan_version(document: Mapping[str, object]) -> EnterprisePlanVersion:
    return EnterprisePlanVersion.model_validate(dict(document))
