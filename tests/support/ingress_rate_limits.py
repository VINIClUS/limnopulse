from limnopulse_api.core.config import Settings
from limnopulse_api.services.ingress_rate_limit import IngressRateLimiters, ingress_rate_limiters


def settings_rate_limiters(settings: Settings) -> IngressRateLimiters:
    return ingress_rate_limiters(
        preauth_global_per_minute=settings.ingest_preauth_global_per_minute,
        preauth_per_minute=settings.ingest_preauth_rate_limit_per_minute,
        account_per_minute=settings.ingest_rate_limit_per_minute,
        account_burst=settings.ingest_rate_limit_burst,
        max_keys=settings.ingest_rate_limiter_max_keys,
    )
