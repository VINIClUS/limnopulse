import logging
from dataclasses import dataclass

from limnopulse_core.adapters.stripe_billing import (
    StripeBillingConfig,
    StripeBillingProvider,
    StripeMode,
    api_version_matches,
    parse_price_catalog,
)
from limnopulse_workers.services.billing_reconciler import EvidenceSource

logger = logging.getLogger("limnopulse.billing")

PRODUCTION = "prod"


@dataclass(frozen=True, slots=True)
class ConfiguredProvider:
    source: EvidenceSource
    livemode: bool


class ProviderRefused(Exception):
    pass


def configured_provider(
    *, app_env: str, mode: str, secret_key: str, price_catalog: str
) -> ConfiguredProvider | None:
    given = [value.strip() for value in (mode, secret_key, price_catalog)]
    if not any(given):
        return None
    if not all(given):
        raise ProviderRefused("its configuration is incomplete")
    if not api_version_matches():
        raise ProviderRefused("the SDK does not speak the pinned API version")
    try:
        config = StripeBillingConfig(
            mode=StripeMode(given[0]), secret_key=given[1], prices=parse_price_catalog(given[2])
        )
    except ValueError as error:
        raise ProviderRefused(f"its configuration is invalid ({type(error).__name__})") from None
    if not config.prices.prices:
        raise ProviderRefused("its price catalog is empty")
    livemode = config.mode is StripeMode.LIVE
    if livemode is not (app_env == PRODUCTION):
        raise ProviderRefused("its mode does not belong to this environment")
    return ConfiguredProvider(StripeBillingProvider(config), livemode)


def compose_provider(
    *, app_env: str, mode: str, secret_key: str, price_catalog: str
) -> ConfiguredProvider | None:
    try:
        return configured_provider(
            app_env=app_env, mode=mode, secret_key=secret_key, price_catalog=price_catalog
        )
    except ProviderRefused as reason:
        logger.error("billing provider is off: %s", reason)
        return None
