from typing import Any

from fastapi import HTTPException, Request

INGESTION_STATE_NAMES = (
    "connector_authenticator",
    "trusted_mapping",
    "ingress_receipt_repository",
    "ingress_queue_producer",
    "ingress_preauth_global_rate_limiter",
    "ingress_preauth_rate_limiter",
    "ingress_rate_limiter",
    "ingress_entitlement_check",
    "telemetry_metrics",
)


def _state(request: Request, attribute_name: str) -> Any:
    try:
        return getattr(request.app.state, attribute_name)
    except AttributeError as exc:
        raise HTTPException(status_code=503, detail="service unavailable") from exc


def get_connector_authenticator(request: Request) -> Any:
    return _state(request, "connector_authenticator")


def get_trusted_mapping(request: Request) -> Any:
    return _state(request, "trusted_mapping")


def get_ingress_receipt_repository(request: Request) -> Any:
    return _state(request, "ingress_receipt_repository")


def get_ingress_queue_producer(request: Request) -> Any:
    return _state(request, "ingress_queue_producer")


def get_ingress_preauth_global_rate_limiter(request: Request) -> Any:
    return _state(request, "ingress_preauth_global_rate_limiter")


def get_ingress_preauth_rate_limiter(request: Request) -> Any:
    return _state(request, "ingress_preauth_rate_limiter")


def get_ingress_rate_limiter(request: Request) -> Any:
    return _state(request, "ingress_rate_limiter")


def get_ingress_entitlement_check(request: Request) -> Any:
    return _state(request, "ingress_entitlement_check")


def get_telemetry_metrics(request: Request) -> Any:
    return _state(request, "telemetry_metrics")
