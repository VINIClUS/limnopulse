from hashlib import sha256


def notification_subscriber_id(tenant_id: str, recipient_id: str) -> str:
    for value in (tenant_id, recipient_id):
        if not value or "\0" in value:
            raise ValueError("subscriber identity fields must be non-empty and free of NUL")
    canonical = "\0".join(("limnopulse:subscriber:v1", tenant_id, recipient_id))
    return f"sub_{sha256(canonical.encode()).hexdigest()}"
