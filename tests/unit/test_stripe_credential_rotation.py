import json
from dataclasses import replace

import pytest
from pydantic import SecretStr

from limnopulse_api.adapters.stripe_composition import compose_billing
from limnopulse_api.core.config import Settings
from limnopulse_core.core.errors import AuthError
from tests.support.stripe_world import INVOICE_EVENT, StripeWorld, config, signed

OLD_KEY, NEW_KEY = "sk_test_old", "sk_test_new"
OLD, NEW = "whsec_old", "whsec_new"
STEPS = {
    "before": (OLD_KEY, (OLD,)),
    "webhook secret overlaps": (OLD_KEY, (NEW, OLD)),
    "webhook secret rotated": (OLD_KEY, (NEW,)),
    "webhook secret rolled back": (OLD_KEY, (OLD,)),
    "key rotated alone": (NEW_KEY, (OLD,)),
    "key rotated during the overlap": (NEW_KEY, (NEW, OLD)),
    "key rolled back": (OLD_KEY, (NEW, OLD)),
}


@pytest.mark.asyncio
async def test_each_credential_rotates_and_rolls_back_without_the_other() -> None:
    world = StripeWorld(config=config(secret_key=OLD_KEY, webhook_secrets=(OLD,)))
    customer = await world.provider.create_customer("tenant-1", idempotency_key="link")
    await world.seed_paid_subscription(customer)

    for name, (key, secrets) in STEPS.items():
        world.provider = world._provider(
            replace(world.config, secret_key=key, webhook_secrets=secrets)
        )
        world.stub.calls.clear()

        seen = await world.provider.retrieve_evidence(customer)

        assert len(seen.subscriptions) == 1, name
        assert {call.headers["Authorization"] for call in world.stub.calls} == {f"Bearer {key}"}
        for secret in (OLD, NEW):
            if secret in secrets:
                assert world.provider.verify_event(*signed(INVOICE_EVENT, secret)) == world.event
            else:
                with pytest.raises(AuthError):
                    world.provider.verify_event(*signed(INVOICE_EVENT, secret))


@pytest.mark.parametrize("step", STEPS)
def test_the_api_accepts_each_secret_that_it_was_given_during_a_rotation(step: str) -> None:
    key, secrets = STEPS[step]
    price = {
        "price_id": "price_1",
        "plan_version_id": "farm@1",
        "interval": "month",
        "currency": "BRL",
    }

    composed = compose_billing(
        Settings(
            _env_file=None,
            app_env="test",
            stripe_secret_key=SecretStr(key),
            stripe_webhook_secrets=SecretStr(",".join(secrets)),
            stripe_mode="test",
            stripe_portal_configuration_id="bpc_1",
            billing_price_catalog=json.dumps([price]),
            billing_web_base_url="https://app.example",
            billing_events_queue_url="https://queue",
        )
    )

    assert composed is not None
    for secret in secrets:
        assert composed.provider.verify_event(*signed(INVOICE_EVENT, secret)).event_id == "evt_1"
