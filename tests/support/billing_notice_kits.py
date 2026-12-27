from collections.abc import Awaitable, Callable
from datetime import timedelta

import pytest

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing_notices import BillingNoticeIntent, NoticeStep
from limnopulse_workers.services.billing_notices import NoticeHandoff, StoredIntent
from tests.support.billing_notice_stages import NoticeStage
from tests.support.billing_strategies import TENANT, day

OTHER = "tenant-2"


def stop_intent(round_: int = 1, tenant_id: str = TENANT) -> BillingNoticeIntent:
    return BillingNoticeIntent(
        tenant_id=tenant_id,
        step=NoticeStep.STOP_DUE,
        caused_at=day(28),
        round=round_,
        effective_at=day(29),
        send_until=day(29),
        created_at=day(26),
    )


async def _stored(stage: NoticeStage, intent: BillingNoticeIntent) -> StoredIntent:
    found = await stage.outbox.list_intents(intent.tenant_id)
    return next(item for item in found if item.intent.outbox_id == intent.outbox_id)


async def an_intent_is_written_once_under_its_account_version(stage: NoticeStage) -> None:
    stage.set_account_version(TENANT, 3)

    with pytest.raises(ConflictError):
        await stage.outbox.write_intent(stop_intent(), account_version=2)
    assert await stage.outbox.list_intents(TENANT) == ()

    assert await stage.outbox.write_intent(stop_intent(), account_version=3)
    changed = stop_intent().model_copy(update={"effective_at": day(40), "send_until": day(40)})
    assert not await stage.outbox.write_intent(changed, account_version=3)
    assert await stage.outbox.list_intents(TENANT) == (StoredIntent(stop_intent(), False),)


async def an_intent_without_its_account_is_refused(stage: NoticeStage) -> None:
    with pytest.raises(ConflictError):
        await stage.outbox.write_intent(stop_intent(), account_version=1)


async def the_intents_of_another_tenant_are_not_listed(stage: NoticeStage) -> None:
    for tenant_id in (TENANT, OTHER):
        stage.set_account_version(tenant_id, 1)
    for intent in (stop_intent(), stop_intent(2), stop_intent(tenant_id=OTHER)):
        assert await stage.outbox.write_intent(intent, account_version=1)

    listed = {found.intent for found in await stage.outbox.list_intents(TENANT)}

    assert listed == {stop_intent(), stop_intent(2)}


async def a_cancellation_keeps_the_progress_of_the_relay(stage: NoticeStage) -> None:
    stage.set_account_version(TENANT, 1)
    await stage.outbox.write_intent(stop_intent(), account_version=1)
    stage.expand(stop_intent(), ("ana",))

    await stage.outbox.cancel_intent(stop_intent(), day(27), account_version=1)

    cancelled = stop_intent().model_copy(update={"cancelled_at": day(27)})
    assert await stage.outbox.list_intents(TENANT) == (StoredIntent(cancelled, True),)


async def a_cancellation_is_fenced_by_the_account_version(stage: NoticeStage) -> None:
    stage.set_account_version(TENANT, 1)
    await stage.outbox.write_intent(stop_intent(), account_version=1)
    stage.set_account_version(TENANT, 2)

    with pytest.raises(ConflictError):
        await stage.outbox.cancel_intent(stop_intent(), day(27), account_version=1)
    assert await stage.outbox.list_intents(TENANT) == (StoredIntent(stop_intent(), False),)

    await stage.outbox.cancel_intent(stop_intent(), day(27), account_version=2)
    cancelled = stop_intent().model_copy(update={"cancelled_at": day(27)})
    assert await stage.outbox.list_intents(TENANT) == (StoredIntent(cancelled, False),)


async def a_handoff_counts_only_what_the_provider_accepted(stage: NoticeStage) -> None:
    stage.set_account_version(TENANT, 1)
    intent = stop_intent()
    await stage.outbox.write_intent(intent, account_version=1)
    unsent = NoticeHandoff(accepted_at=None, settled=False)
    assert await stage.outbox.read_handoff(await _stored(stage, intent)) == unsent

    stage.expand(intent, ("ana", "bia", "caio"), done=False)
    stage.set_delivery(intent, "ana", "failed", day(26))
    stage.set_delivery(intent, "bia", "unknown", day(26))
    stage.set_delivery(intent, "caio", "cancelled")
    assert await stage.outbox.read_handoff(await _stored(stage, intent)) == unsent

    stage.expand(intent, ("davi",))
    assert await stage.outbox.read_handoff(await _stored(stage, intent)) == unsent
    stage.set_delivery(intent, "davi", "failed")
    settled = NoticeHandoff(accepted_at=None, settled=True)
    assert await stage.outbox.read_handoff(await _stored(stage, intent)) == settled

    first, last = day(26) + timedelta(minutes=1), day(26) + timedelta(minutes=2)
    stage.set_delivery(intent, "ana", "confirmed", first)
    assert (await stage.outbox.read_handoff(await _stored(stage, intent))).accepted_at == first
    stage.set_delivery(intent, "bia", "accepted", last)
    accepted = NoticeHandoff(accepted_at=last, settled=False)
    assert await stage.outbox.read_handoff(await _stored(stage, intent)) == accepted


async def a_fan_out_without_deliveries_is_settled(stage: NoticeStage) -> None:
    stage.set_account_version(TENANT, 1)
    await stage.outbox.write_intent(stop_intent(), account_version=1)
    stage.expand(stop_intent(), ())

    handoff = await stage.outbox.read_handoff(await _stored(stage, stop_intent()))

    assert handoff == NoticeHandoff(accepted_at=None, settled=True)


async def only_an_active_member_of_the_tenant_counts(stage: NoticeStage) -> None:
    stage.set_member(TENANT, "ana", "inactive")
    stage.set_member(OTHER, "bia", "active")
    assert not await stage.outbox.has_active_member(TENANT)

    stage.set_member(TENANT, "caio", "active")
    assert await stage.outbox.has_active_member(TENANT)


NOTICE_OUTBOX_CONTRACT: tuple[Callable[[NoticeStage], Awaitable[None]], ...] = (
    an_intent_is_written_once_under_its_account_version,
    an_intent_without_its_account_is_refused,
    the_intents_of_another_tenant_are_not_listed,
    a_cancellation_keeps_the_progress_of_the_relay,
    a_cancellation_is_fenced_by_the_account_version,
    a_handoff_counts_only_what_the_provider_accepted,
    a_fan_out_without_deliveries_is_settled,
    only_an_active_member_of_the_tenant_counts,
)
