import logging
from collections.abc import Callable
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
MODE_SETTING = "STRIPE_MODE"
KEY_SETTING = "STRIPE_SECRET_KEY"
PRICES_SETTING = "BILLING_PRICE_CATALOG"


@dataclass(frozen=True, slots=True)
class ConfiguredProvider:
    source: EvidenceSource
    livemode: bool


class ProviderRefused(Exception):
    pass


def _parsed[Value](setting: str, parse: Callable[[], Value]) -> Value:
    try:
        return parse()
    except ValueError as error:
        raise ProviderRefused(f"{setting} is invalid ({type(error).__name__})") from None


def configured_provider(
    *, app_env: str, mode: str, secret_key: str, price_catalog: str
) -> ConfiguredProvider | None:
    given = {
        MODE_SETTING: mode.strip(),
        KEY_SETTING: secret_key.strip(),
        PRICES_SETTING: price_catalog.strip(),
    }
    if not any(given.values()):
        return None
    missing = [name for name, value in given.items() if not value]
    if missing:
        raise ProviderRefused(f"{', '.join(missing)} is missing")
    if not api_version_matches():
        raise ProviderRefused("the SDK does not speak the pinned API version")
    chosen = _parsed(MODE_SETTING, lambda: StripeMode(given[MODE_SETTING]))
    prices = _parsed(PRICES_SETTING, lambda: parse_price_catalog(given[PRICES_SETTING]))
    if not prices.prices:
        raise ProviderRefused(f"{PRICES_SETTING} has no price")
    config = _parsed(
        KEY_SETTING,
        lambda: StripeBillingConfig(mode=chosen, secret_key=given[KEY_SETTING], prices=prices),
    )
    livemode = chosen is StripeMode.LIVE
    if livemode is not (app_env == PRODUCTION):
        raise ProviderRefused(f"{MODE_SETTING} does not belong to this environment")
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
