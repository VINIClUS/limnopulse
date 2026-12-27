import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from limnopulse_api.services.billing import (
    BillingAuthor,
    BillingDetail,
    BillingGateway,
    BillingRefused,
    BillingStore,
    ask_provider,
    provider_refusal,
    require_account,
)
from limnopulse_core.core.errors import (
    BillingProviderError,
    BillingProviderErrorCode,
    ConflictError,
    NotFoundError,
)
from limnopulse_core.domain.billing import (
    COUNTED_DIMENSIONS,
    InvoiceState,
    SubscriptionFacts,
    reconcile,
)
from limnopulse_core.domain.plan_change_requests import (
    ANSWER_RETENTION,
    SEND_LEASE,
    PlanChange,
    PlanChangeAnswer,
    PlanChangeFailure,
    PlanChangeState,
    PlanChangeTiming,
    PlanFit,
    answer_of,
    change_timing,
    end_without_answer,
    is_in_effect,
    is_quiet,
    is_running,
    is_settled_by_reading,
    plan_fit,
    settle,
    sold_plan,
    start_sending,
)
from limnopulse_core.domain.plans import PlanKey
from limnopulse_core.repositories.billing import PlanChangePreview, PlanChangeRequest, PlanState

OPEN_ATTEMPTS = 3
OWED_INVOICES = frozenset({InvoiceState.OPEN, InvoiceState.UNCOLLECTIBLE})
_PAYMENT_FAILURES = {
    BillingProviderErrorCode.PAYMENT_FAILED: PlanChangeFailure.PAYMENT_FAILED,
    BillingProviderErrorCode.PAYMENT_NEEDS_CUSTOMER: PlanChangeFailure.PAYMENT_NEEDS_CUSTOMER,
}

_LOGGER = logging.getLogger("limnopulse.billing")

type SendFailure = ConflictError | NotFoundError | BillingProviderError


@dataclass(frozen=True)
class PlanProposal:
    request: PlanChangeRequest
    timing: PlanChangeTiming
    subscription: SubscriptionFacts
    state: PlanState

    @property
    def in_effect(self) -> bool:
        return _shows(self.state, self.request.target_plan_version_id, self.timing)

    @property
    def owes(self) -> bool:
        return any(invoice.state in OWED_INVOICES for invoice in self.subscription.invoices)


@dataclass(frozen=True)
class PreviewedPlanChange:
    target_plan_version_id: str
    timing: PlanChangeTiming
    preview: PlanChangePreview
    fit: PlanFit


@dataclass(frozen=True)
class AnsweredPlanChange:
    target_plan_version_id: str
    timing: PlanChangeTiming
    effective_at: datetime
    fit: PlanFit


def _shows(state: PlanState, target: str, timing: PlanChangeTiming) -> bool:
    scheduled = None if state.scheduled is None else state.scheduled.plan_version_id
    return is_in_effect(target, timing, current=state.plan_version_id, scheduled=scheduled)


class BillingPlanChangeService:
    def __init__(
        self, store: BillingStore, gateway: BillingGateway, *, clock: Callable[[], datetime]
    ) -> None:
        self._store = store
        self._gateway = gateway
        self._provider = gateway.provider
        self._clock = clock

    async def preview(self, target: PlanKey, author: BillingAuthor) -> PreviewedPlanChange:
        await self._free_subscription(await self._store.get_plan_change(author.tenant_id), author)
        proposal = await self._proposal(author.tenant_id, target)
        if proposal.in_effect:
            raise BillingRefused(BillingDetail.PLAN_UNCHANGED)
        self._require_admissible(proposal)
        try:
            preview = await ask_provider(
                self._provider.preview_plan_change(proposal.request),
                missing=BillingDetail.NO_ACTIVE_SUBSCRIPTION,
            )
        except ConflictError:
            raise BillingRefused(BillingDetail.PROVIDER_REFUSED) from None
        plan_version_id = proposal.request.target_plan_version_id
        return PreviewedPlanChange(
            target_plan_version_id=plan_version_id,
            timing=proposal.timing,
            preview=preview,
            fit=await self._fit(author.tenant_id, plan_version_id),
        )

    async def read_subscription(self, tenant_id: str) -> PlanState:
        subscription, customer = await self._current_subscription(tenant_id)
        return await self._read_state(customer, subscription.subscription_id)

    async def change(
        self, target: PlanKey, timing: PlanChangeTiming, request_hash: str, author: BillingAuthor
    ) -> AnsweredPlanChange:
        answer = await self._store.get_plan_change_answer(author.tenant_id, request_hash)
        if answer is None:
            answer = await self._answer(target, timing, request_hash, author)
        if not answer.asks_for(target):
            raise BillingRefused(BillingDetail.IDEMPOTENCY_KEY_REUSED)
        if answer.failure is not None:
            raise BillingRefused(BillingDetail(answer.failure.value))
        return AnsweredPlanChange(
            target_plan_version_id=answer.target_plan_version_id,
            timing=answer.timing,
            effective_at=answer.effective_at,
            fit=await self._fit(author.tenant_id, answer.target_plan_version_id),
        )

    async def _answer(
        self, target: PlanKey, timing: PlanChangeTiming, request_hash: str, author: BillingAuthor
    ) -> PlanChangeAnswer:
        for _ in range(OPEN_ATTEMPTS):
            held = await self._store.get_plan_change(author.tenant_id)
            answered = await self._store.get_plan_change_answer(author.tenant_id, request_hash)
            if answered is not None:
                return answered
            if held is not None and held.request_hash == request_hash and not held.asks_for(target):
                raise BillingRefused(BillingDetail.IDEMPOTENCY_KEY_REUSED)
            if held is not None and held.request_hash == request_hash and held.settled_at:
                return answer_of(held, request_hash)
            if (
                held is not None
                and held.state is PlanChangeState.OPEN
                and held.asks_for(target)
                and held.timing is timing
            ):
                return await self._join(held, request_hash, author)
            held = await self._free_subscription(held, author)
            if held is not None and (
                held.state is PlanChangeState.OPEN or held.request_hash == request_hash
            ):
                continue
            proposal = await self._proposal(author.tenant_id, target)
            if proposal.timing is not timing:
                if await self._store.get_plan_change(author.tenant_id) != held:
                    continue
                answered = await self._store.get_plan_change_answer(author.tenant_id, request_hash)
                if answered is not None:
                    return answered
                raise BillingRefused(BillingDetail.PLAN_CHANGE_OUTDATED)
            if proposal.in_effect:
                return await self._already_in_effect(proposal, request_hash, author.tenant_id)
            self._require_admissible(proposal)
            change = self._new_change(proposal, request_hash, held, author.tenant_id)
            audit = author.event(
                "billing.plan_change_requested",
                self._clock(),
                before=proposal.state.plan_version_id,
                after=change.target_plan_version_id,
                evidence=(change.provider_customer_id, change.provider_subscription_id),
            )
            try:
                await self._store.open_plan_change(change, replaces=held, audit=audit)
            except ConflictError:
                continue
            return await self._send(change, author)
        raise BillingRefused(BillingDetail.PLAN_CHANGE_OPEN)

    async def _join(
        self, held: PlanChange, request_hash: str, author: BillingAuthor
    ) -> PlanChangeAnswer:
        at = self._clock()
        if is_running(held, at):
            raise BillingRefused(BillingDetail.PLAN_CHANGE_RUNNING)
        if is_settled_by_reading(held, at):
            answer = await self._settle_by_reading(held, author)
        else:
            sending = start_sending(held, at)
            try:
                await self._store.save_plan_change(sending)
            except ConflictError:
                raise BillingRefused(BillingDetail.PLAN_CHANGE_RUNNING) from None
            answer = await self._send(sending, author)
        if answer.request_hash == request_hash:
            return answer
        return await self._record_answer(answer.model_copy(update={"request_hash": request_hash}))

    async def _record_answer(self, answer: PlanChangeAnswer) -> PlanChangeAnswer:
        try:
            return await self._store.record_plan_change_answer(answer)
        except ConflictError:
            raise BillingRefused(BillingDetail.PLAN_CHANGE_RUNNING) from None

    async def _free_subscription(
        self, held: PlanChange | None, author: BillingAuthor
    ) -> PlanChange | None:
        if held is None or held.state is not PlanChangeState.OPEN:
            return held
        if not is_settled_by_reading(held, self._clock()):
            raise BillingRefused(BillingDetail.PLAN_CHANGE_OPEN)
        try:
            await self._settle_by_reading(held, author)
        except BillingRefused as refused:
            if refused.detail is BillingDetail.PLAN_CHANGE_UNCONFIRMED:
                raise BillingRefused(BillingDetail.PLAN_CHANGE_OPEN) from None
            raise
        return await self._store.get_plan_change(author.tenant_id)

    async def _proposal(self, tenant_id: str, target: PlanKey) -> PlanProposal:
        subscription, customer = await self._current_subscription(tenant_id)
        state = await self._read_state(customer, subscription.subscription_id)
        timing = change_timing(state.plan_version_id, target)
        plan = sold_plan(target)
        if timing is None or plan is None:
            raise BillingRefused(BillingDetail.PLAN_CHANGE_NOT_SUPPORTED)
        if timing is PlanChangeTiming.KEEP:
            plan_version_id = state.plan_version_id
        else:
            plan_version_id = plan.plan_version_id
            self._gateway.require_offer(plan_version_id, state.interval, state.currency)
        now = self._clock().replace(microsecond=0)
        if timing is PlanChangeTiming.NOW and now >= state.period_end:
            raise BillingRefused(BillingDetail.PLAN_CHANGE_OUTDATED)
        return PlanProposal(
            request=PlanChangeRequest(
                provider_customer_id=customer,
                provider_subscription_id=subscription.subscription_id,
                target_plan_version_id=plan_version_id,
                effective_at=now if timing is PlanChangeTiming.NOW else state.period_end,
            ),
            timing=timing,
            subscription=subscription,
            state=state,
        )

    async def _current_subscription(self, tenant_id: str) -> tuple[SubscriptionFacts, str]:
        account = await require_account(self._store, tenant_id)
        customer = account.provider_customer_id
        if customer is None:
            raise BillingRefused(BillingDetail.NO_ACTIVE_SUBSCRIPTION)
        evidence = await ask_provider(
            self._provider.retrieve_evidence(customer), missing=BillingDetail.CUSTOMER_MISSING
        )
        current = reconcile(account, evidence, self._clock()).provider_subscription_id
        for item in evidence.subscriptions:
            if item.subscription_id == current and item.live and item.first_paid_at is not None:
                return item, customer
        raise BillingRefused(BillingDetail.NO_ACTIVE_SUBSCRIPTION)

    async def _read_state(self, customer: str, subscription_id: str) -> PlanState:
        return await ask_provider(
            self._provider.read_plan_state(customer, subscription_id),
            missing=BillingDetail.NO_ACTIVE_SUBSCRIPTION,
        )

    def _require_admissible(self, proposal: PlanProposal) -> None:
        if self._clock().replace(microsecond=0) >= proposal.state.period_end:
            raise BillingRefused(BillingDetail.PLAN_CHANGE_OUTDATED)
        if proposal.state.ends_at is not None:
            raise BillingRefused(BillingDetail.SUBSCRIPTION_ENDING)
        if proposal.timing is not PlanChangeTiming.NOW:
            return
        if proposal.state.scheduled is not None:
            raise BillingRefused(BillingDetail.PLAN_CHANGE_SCHEDULED)
        if proposal.owes:
            raise BillingRefused(BillingDetail.SUBSCRIPTION_OWES)

    def _new_change(
        self, proposal: PlanProposal, request_hash: str, held: PlanChange | None, tenant_id: str
    ) -> PlanChange:
        at = self._clock()
        return PlanChange(
            tenant_id=tenant_id,
            provider_customer_id=proposal.request.provider_customer_id,
            provider_subscription_id=proposal.request.provider_subscription_id,
            request_hash=request_hash,
            target_plan_version_id=proposal.request.target_plan_version_id,
            timing=proposal.timing,
            effective_at=proposal.request.effective_at,
            attempt=1 if held is None else held.attempt + 1,
            state=PlanChangeState.OPEN,
            started_at=at,
            lease_until=at + SEND_LEASE,
            version=1 if held is None else held.version + 1,
        )

    async def _already_in_effect(
        self, proposal: PlanProposal, request_hash: str, tenant_id: str
    ) -> PlanChangeAnswer:
        at = self._clock()
        return await self._record_answer(
            PlanChangeAnswer(
                tenant_id=tenant_id,
                request_hash=request_hash,
                target_plan_version_id=proposal.request.target_plan_version_id,
                timing=proposal.timing,
                effective_at=proposal.request.effective_at,
                state=PlanChangeState.APPLIED,
                answered_at=at,
                expires_at=at + ANSWER_RETENTION,
            )
        )

    async def _send(self, change: PlanChange, author: BillingAuthor) -> PlanChangeAnswer:
        request = PlanChangeRequest(
            provider_customer_id=change.provider_customer_id,
            provider_subscription_id=change.provider_subscription_id,
            target_plan_version_id=change.target_plan_version_id,
            effective_at=change.effective_at,
        )
        try:
            if change.timing is not PlanChangeTiming.NOW and self._clock() >= change.effective_at:
                raise ConflictError("the billing period of the plan change has passed")
            await self._provider.schedule_plan_change(request, idempotency_key=change.provider_key)
        except (ConflictError, NotFoundError, BillingProviderError) as error:
            return await self._after_failure(change, error, author)
        return await self._settle(change, None, author)

    async def _after_failure(
        self, change: PlanChange, error: SendFailure, author: BillingAuthor
    ) -> PlanChangeAnswer:
        retryable = isinstance(error, BillingProviderError) and error.retryable
        if isinstance(error, BillingProviderError):
            provider_refusal(error)
        failure: PlanChangeFailure | None = None
        try:
            state = await self._provider.read_plan_state(
                change.provider_customer_id, change.provider_subscription_id
            )
        except NotFoundError:
            failure = PlanChangeFailure.SUBSCRIPTION_MISSING
        except BillingProviderError as unread:
            provider_refusal(unread)
            return await self._leave_open(change, None)
        else:
            if _shows(state, change.target_plan_version_id, change.timing):
                return await self._settle(change, None, author)
            if not retryable:
                failure = await self._named_failure(change, error, state)
        if retryable or change.failures > 0:
            return await self._leave_open(change, failure)
        return await self._settle(change, failure, author)

    async def _named_failure(
        self, change: PlanChange, error: SendFailure, state: PlanState
    ) -> PlanChangeFailure:
        if isinstance(error, NotFoundError):
            return PlanChangeFailure.SUBSCRIPTION_MISSING
        if isinstance(error, BillingProviderError):
            return _PAYMENT_FAILURES.get(error.code, PlanChangeFailure.PROVIDER_REFUSED)
        if state.ends_at is not None:
            return PlanChangeFailure.SUBSCRIPTION_ENDING
        if change.timing is PlanChangeTiming.NOW and state.scheduled is not None:
            return PlanChangeFailure.CHANGE_SCHEDULED
        if change.timing is PlanChangeTiming.NOW and await self._owes(change):
            return PlanChangeFailure.SUBSCRIPTION_OWES
        return PlanChangeFailure.PROVIDER_REFUSED

    async def _owes(self, change: PlanChange) -> bool:
        try:
            evidence = await self._provider.retrieve_evidence(change.provider_customer_id)
        except (BillingProviderError, NotFoundError):
            return False
        return any(
            invoice.state in OWED_INVOICES
            for item in evidence.subscriptions
            if item.subscription_id == change.provider_subscription_id
            for invoice in item.invoices
        )

    async def _leave_open(
        self, change: PlanChange, failure: PlanChangeFailure | None
    ) -> PlanChangeAnswer:
        try:
            await self._store.save_plan_change(end_without_answer(change, self._clock(), failure))
        except ConflictError:
            _LOGGER.warning("billing plan change moved while its answer was unknown")
        raise BillingRefused(BillingDetail.PLAN_CHANGE_UNCONFIRMED)

    async def _settle_by_reading(
        self, change: PlanChange, author: BillingAuthor
    ) -> PlanChangeAnswer:
        quiet = is_quiet(change, self._clock())
        failure = change.failure or PlanChangeFailure.NOT_APPLIED
        try:
            state = await self._provider.read_plan_state(
                change.provider_customer_id, change.provider_subscription_id
            )
        except NotFoundError:
            failure = PlanChangeFailure.SUBSCRIPTION_MISSING
        except BillingProviderError as error:
            raise provider_refusal(error) from None
        else:
            if _shows(state, change.target_plan_version_id, change.timing):
                return await self._settle(change, None, author)
        if not quiet:
            raise BillingRefused(BillingDetail.PLAN_CHANGE_UNCONFIRMED)
        return await self._settle(change, failure, author)

    async def _settle(
        self, change: PlanChange, failure: PlanChangeFailure | None, author: BillingAuthor
    ) -> PlanChangeAnswer:
        at = self._clock()
        settled = settle(change, failure, at)
        action = "applied" if failure is None else "closed"
        audit = author.event(
            f"billing.plan_change_{action}",
            at,
            after=change.target_plan_version_id if failure is None else None,
            evidence=(change.provider_customer_id, change.provider_subscription_id),
        )
        try:
            return await self._store.settle_plan_change(settled, audit=audit)
        except ConflictError:
            stored = await self._store.get_plan_change_answer(change.tenant_id, change.request_hash)
            if stored is None:
                raise BillingRefused(BillingDetail.PLAN_CHANGE_UNCONFIRMED) from None
            return stored

    async def _fit(self, tenant_id: str, plan_version_id: str) -> PlanFit:
        plan = await self._store.get_plan_version(plan_version_id)
        if plan is None:
            raise BillingRefused(BillingDetail.PLAN_NOT_OFFERED)
        return plan_fit(
            plan.entitlements,
            {
                dimension: await self._store.get_usage_counter(tenant_id, dimension)
                for dimension in COUNTED_DIMENSIONS
            },
        )
