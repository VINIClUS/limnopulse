class AllowDirectIngressEntitlements:
    async def allows(
        self, tenant_id: str, integration_account_id: str, observation_count: int
    ) -> bool:
        return True
