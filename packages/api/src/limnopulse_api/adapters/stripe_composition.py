import logging
import re
from dataclasses import dataclass
from urllib.parse import urlsplit

from limnopulse_api.core.config import Settings
from limnopulse_api.services.billing import BillingGateway, BillingOffer
from limnopulse_core.adapters.stripe_billing import (
    StripeBillingConfig,
    StripeBillingProvider,
    StripeMode,
    api_version_matches,
    parse_price_catalog,
)
from limnopulse_core.domain.plan_change_requests import SOLD_PLAN_KEYS, plan_key_of

PRODUCTION = "prod"
_LABEL = r"[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?"
_AUTHORITY = re.compile(rf"{_LABEL}(?:\.{_LABEL})*(?::[0-9]+)?")

_LOGGER = logging.getLogger("limnopulse.billing")


class StripeRefused(Exception):
    pass


@dataclass(frozen=True)
class ComposedBilling:
    provider: StripeBillingProvider
    gateway: BillingGateway
    events_queue_url: str


def _web_origin(value: str) -> str:
    parts = urlsplit(value)
    origin = f"https://{parts.netloc}"
    if not _AUTHORITY.fullmatch(parts.netloc) or parts.port == 0 or value.rstrip("/") != origin:
        raise ValueError("the web address is an https origin")
    return origin


def _configured(settings: Settings) -> ComposedBilling | None:
    secret_key = settings.stripe_secret_key.get_secret_value().strip()
    webhook_secrets = settings.stripe_webhook_secrets.get_secret_value().strip()
    mode = settings.stripe_mode.strip()
    portal = settings.stripe_portal_configuration_id.strip()
    catalog = settings.billing_price_catalog.strip()
    web_base_url = settings.billing_web_base_url.strip()
    queue_url = settings.billing_events_queue_url.strip()
    given = (secret_key, webhook_secrets, mode, portal, catalog, web_base_url, queue_url)
    if not any(given):
        return None
    if not all(given):
        raise StripeRefused("its configuration is incomplete")
    if not api_version_matches():
        raise StripeRefused("the SDK does not speak the pinned API version")
    try:
        prices = parse_price_catalog(catalog)
        config = StripeBillingConfig(
            mode=StripeMode(mode),
            secret_key=secret_key,
            prices=prices,
            webhook_secrets=tuple(secret.strip() for secret in webhook_secrets.split(",")),
            portal_configuration_id=portal,
        )
        origin = _web_origin(web_base_url)
    except ValueError as error:
        raise StripeRefused(f"its configuration is invalid ({type(error).__name__})") from None
    if (config.mode is StripeMode.LIVE) is not (settings.app_env == PRODUCTION):
        raise StripeRefused("its mode does not belong to this environment")
    offers = tuple(
        BillingOffer(price.plan_version_id, price.interval, price.currency)
        for price in prices.prices
        if price.offered and plan_key_of(price.plan_version_id) in SOLD_PLAN_KEYS
    )
    if not offers:
        raise StripeRefused("its price catalog offers no plan")
    provider = StripeBillingProvider(config)
    return ComposedBilling(provider, BillingGateway(provider, offers, origin), queue_url)


def compose_billing(settings: Settings) -> ComposedBilling | None:
    try:
        composed = _configured(settings)
    except StripeRefused as reason:
        _LOGGER.error("billing provider is off: %s", reason)
        return None
    if composed is None:
        _LOGGER.warning("billing provider is off: it has no configuration")
    return composed
