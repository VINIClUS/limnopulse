import base64
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from hashlib import sha256

RELAY_BUCKET_COUNT = 64
RELAY_SCHEMA_VERSION = 3
RELAY_INTENT = "INTENT"


@dataclass(frozen=True, slots=True)
class RelayIndexKey:
    partition_key: str
    sort_key: str


def require_identity_fields(*values: str) -> None:
    for value in values:
        if not value or "\0" in value:
            raise ValueError("identity fields must be non-empty and free of NUL")


def notification_subscriber_id(tenant_id: str, recipient_id: str) -> str:
    require_identity_fields(tenant_id, recipient_id)
    canonical = "\0".join(("limnopulse:subscriber:v1", tenant_id, recipient_id))
    return f"sub_{sha256(canonical.encode()).hexdigest()}"


def fixed_instant(value: datetime) -> str:
    if value.tzinfo is None:
        raise ValueError("an instant is timezone-aware")
    utc = value.astimezone(UTC)
    return f"{utc:%Y-%m-%dT%H:%M:%S}.{utc.microsecond:06d}000Z"


def parse_fixed_instant(value: str) -> datetime:
    whole, _, fraction = value.removesuffix("Z").partition(".")
    if len(fraction) != 9 or not fraction.isdigit() or not value.endswith("Z"):
        raise ValueError("a relay instant has nine fraction digits and ends in Z")
    micros = -(-int(fraction) // 1000)
    return datetime.strptime(whole, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC) + timedelta(
        microseconds=micros
    )


def relay_index_key(
    work_kind: str, tenant_id: str, item_id: str, scheduled_at: datetime
) -> RelayIndexKey:
    require_identity_fields(work_kind, tenant_id, item_id)
    digest = sha256("\0".join((work_kind, tenant_id, item_id)).encode()).digest()
    bucket = int.from_bytes(digest[:8], "big") % RELAY_BUCKET_COUNT
    return RelayIndexKey(
        partition_key=f"NOTIFICATION_RELAY#V1#BUCKET#{bucket:02d}",
        sort_key="#".join(
            (
                work_kind,
                fixed_instant(scheduled_at),
                _encoded(tenant_id),
                _encoded(item_id),
            )
        ),
    )


def _encoded(value: str) -> str:
    return base64.urlsafe_b64encode(value.encode()).decode().rstrip("=")
