from fastapi import APIRouter

from limnopulse_api.api import stripe_webhook
from limnopulse_api.api.v1.routers import (
    alert_events,
    alert_rules,
    billing,
    devices,
    health,
    leads,
    me,
    ponds,
    tenants,
)
from limnopulse_api.api.v2.router import V2_PREFIX, build_v2_router


def build_api_router() -> APIRouter:
    api_router = APIRouter()
    api_router.include_router(health.router)
    api_router.include_router(stripe_webhook.router)
    api_router.include_router(me.router, prefix="/v1")
    api_router.include_router(tenants.router, prefix="/v1")
    api_router.include_router(ponds.router, prefix="/v1")
    api_router.include_router(devices.router, prefix="/v1")
    api_router.include_router(alert_rules.router, prefix="/v1")
    api_router.include_router(alert_events.router, prefix="/v1")
    api_router.include_router(leads.router, prefix="/v1")
    api_router.include_router(billing.router, prefix="/v1")
    api_router.include_router(build_v2_router(), prefix=V2_PREFIX)
    return api_router
