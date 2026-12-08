from typing import Protocol

from limnopulse_api.domain.alerts import AlertRule, AlertRuleReplacement, AlertRuleUpdates
from limnopulse_core.domain.audit import AuditContext
from limnopulse_core.domain.deployments import Deployment


class AlertRuleRepository(Protocol):
    async def list_rules(self, tenant_id: str) -> list[AlertRule]:
        raise NotImplementedError

    async def create_rule(self, rule: AlertRule, audit: AuditContext) -> AlertRule:
        raise NotImplementedError

    async def update_rule(
        self,
        tenant_id: str,
        rule_id: str,
        expected_version: int,
        updates: AlertRuleUpdates,
        audit: AuditContext,
    ) -> AlertRule:
        raise NotImplementedError

    async def get_replacement_replay(
        self,
        tenant_id: str,
        idempotency_key: str,
        request_hash: str,
    ) -> AlertRuleReplacement | None:
        raise NotImplementedError

    async def replace_rule(
        self,
        tenant_id: str,
        rule_id: str,
        expected_version: int,
        replacement: AlertRule,
        idempotency_key: str,
        request_hash: str,
        audit: AuditContext,
    ) -> AlertRuleReplacement:
        raise NotImplementedError


class CurrentDeploymentReader(Protocol):
    async def get_current_deployment(
        self, tenant_id: str, component_id: str
    ) -> Deployment | None:
        raise NotImplementedError
