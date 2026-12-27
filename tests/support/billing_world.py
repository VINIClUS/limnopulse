from dataclasses import dataclass, field
from datetime import datetime

from limnopulse_core.domain.billing import (
    BillingAccount,
    InvoiceFacts,
    InvoiceState,
    ProviderEvidence,
    SubscriptionEnd,
    SubscriptionFacts,
    assign_plan,
    notice_is_due,
    reconcile,
    record_notice,
)
from tests.support.billing_strategies import CUSTOMER, day, invoice, subscription, trial_account

PERIOD = 30


@dataclass(frozen=True)
class Step:
    wait: int
    operation: str
    target: int


@dataclass(frozen=True)
class Pass:
    before: BillingAccount
    after: BillingAccount
    at: datetime
    evidence: ProviderEvidence
    relieved: bool


@dataclass
class BillingWorld:
    account: BillingAccount = field(default_factory=trial_account)
    clock: int = 0
    subscriptions: list[SubscriptionFacts] = field(default_factory=list)
    passes: list[Pass] = field(default_factory=list)
    relieved: bool = False

    def evidence(self) -> ProviderEvidence:
        return ProviderEvidence(
            provider_customer_id=CUSTOMER,
            retrieved_at=day(self.clock),
            subscriptions=tuple(self.subscriptions),
        )

    def run(self, steps: list[Step]) -> None:
        operations = {
            "reconcile": self.reconcile,
            "wait": self.wait,
            "notify": self.notify,
            "assign": self.assign,
            "subscribe": self.subscribe,
            "renew": self.renew,
            "pay": self.pay,
            "void": self.void,
            "fail": self.fail,
            "process": self.process,
            "cancel": self.cancel,
            "terminate": self.terminate,
        }
        for step in steps:
            self.clock += step.wait
            operations[step.operation](step.target)

    def reconcile(self, _: int = 0) -> None:
        before, seen, at = self.account, self.evidence(), day(self.clock)
        self.account = reconcile(before, seen, at)
        self.passes.append(Pass(before, self.account, at, seen, self.relieved))
        self.relieved = False

    def wait(self, _: int) -> None:
        return None

    def notify(self, _: int) -> None:
        if notice_is_due(self.account.facts, day(self.clock)):
            self.account = record_notice(self.account, day(self.clock))

    def assign(self, _: int) -> None:
        self.account = assign_plan(self.account, "business@1", day(self.clock))

    def subscribe(self, _: int) -> None:
        if len(self.subscriptions) < 3:
            name = f"sub_{len(self.subscriptions)}"
            first = invoice(0, first=True, period_end=self.clock + PERIOD, subscription=name)
            self.subscriptions.append(subscription(first, name=name, created=self.clock))

    def renew(self, target: int) -> None:
        chosen = self._subscription(target)
        if chosen is not None and chosen.live and chosen.first_paid_at is not None:
            number = len(chosen.invoices)
            added = invoice(
                number,
                period_end=self.clock + PERIOD,
                due=self.clock + 5,
                subscription=chosen.subscription_id,
            )
            self._change(chosen, invoices=(*chosen.invoices, added))

    def pay(self, target: int) -> None:
        if self._settle(target, InvoiceState.PAID):
            self.relieved = True

    def void(self, target: int) -> None:
        if self._settle(target, InvoiceState.VOID):
            self.relieved = True

    def fail(self, target: int) -> None:
        self._change_invoice(target, attempt_failed=True, settling=False)

    def process(self, target: int) -> None:
        self._change_invoice(target, settling=True)
        unpaid_at = self.account.facts.unpaid_at
        if unpaid_at is not None and any(
            paid.state is InvoiceState.PAID
            and paid.settled_at is not None
            and paid.settled_at > unpaid_at
            for owner in self.subscriptions
            for paid in owner.invoices
        ):
            self.relieved = True

    def cancel(self, target: int) -> None:
        self._end(target, SubscriptionEnd.CUSTOMER)

    def terminate(self, target: int) -> None:
        chosen = self._subscription(target)
        owes = chosen is not None and chosen.unpaid(day(self.clock))
        self._end(target, SubscriptionEnd.NON_PAYMENT if owes else SubscriptionEnd.OTHER)

    def _settle(self, target: int, state: InvoiceState) -> bool:
        return self._change_invoice(target, state=state, settling=False, settled_at=day(self.clock))

    def _end(self, target: int, reason: SubscriptionEnd) -> None:
        chosen = self._subscription(target)
        if chosen is not None and chosen.live:
            self._change(chosen, ended_at=day(self.clock), end_reason=reason)

    def _subscription(self, target: int) -> SubscriptionFacts | None:
        return self.subscriptions[target % len(self.subscriptions)] if self.subscriptions else None

    def _open_invoices(self) -> list[tuple[SubscriptionFacts, InvoiceFacts]]:
        return [
            (owner, candidate)
            for owner in self.subscriptions
            for candidate in owner.invoices
            if candidate.state is InvoiceState.OPEN
        ]

    def _change_invoice(self, target: int, **changes: object) -> bool:
        candidates = self._open_invoices()
        if not candidates:
            return False
        owner, chosen = candidates[target % len(candidates)]
        changed = InvoiceFacts.model_validate({**dict(chosen), **changes})
        self._change(
            owner,
            invoices=tuple(changed if other is chosen else other for other in owner.invoices),
        )
        return True

    def _change(self, chosen: SubscriptionFacts, **changes: object) -> None:
        changed = SubscriptionFacts.model_validate({**dict(chosen), **changes})
        self.subscriptions = [changed if other is chosen else other for other in self.subscriptions]
