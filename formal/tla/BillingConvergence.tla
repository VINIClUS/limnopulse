-------------------------- MODULE BillingConvergence --------------------------
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    Handlers,
    MaxTime,
    MaxGenerations,
    MaxSettlements,
    MaxOutages,
    MaxEvents,
    TrialTicks,
    GraceTicks,
    RestrictedTicks,
    NoticeTicks,
    SettlingTicks,
    PeriodTicks,
    MaxCharges,
    FirstPaidGuard,
    SamePassGuard,
    DueGuard,
    NoticeGuard,
    NoticeResetGuard,
    SettlingGuard,
    VersionGuard,
    RecordedInstantGuard,
    EarlierStepGuard,
    PeriodicGuard,
    OnlyAPaymentGuard,
    LaterPaymentGuard,
    RecordedDebtGuard,
    EarnedRestrictionGuard

Never == 1000
Subscriptions == {"none", "live", "ended"}
Reasons == {"none", "customer", "non_payment", "other"}
Debts == {"none", "overdue", "settling", "failed", "retrying"}
UnpaidDebts == {"overdue", "failed", "retrying"}
SettlingDebts == {"settling", "retrying"}
FirstPayments == {"none", "declined", "settling"}
NewCharges == {"overdue", "settling", "failed"}
ChargeFields == {"debt", "second"}
Statuses == {"trial", "active", "grace", "restricted", "suspended", "canceled"}

VARIABLES
    now,
    provider,
    account,
    noticeFor,
    up,
    outages,
    events,
    step,
    seen,
    valid

workerVars == <<step, seen, valid>>
vars == <<now, provider, account, noticeFor, up, outages, events, workerVars>>

Charges(s) == {s.debt, s.second}

Max(x, y) == IF x > y THEN x ELSE y
Lower(x, y) == IF x < y THEN x ELSE y

RestrictedFrom(a) ==
    IF a.unpaidAt # Never THEN a.unpaidAt + GraceTicks
    ELSE IF a.basis = "trial" THEN a.trialStartedAt + TrialTicks
    ELSE IF a.endedAt = Never THEN Never
    ELSE IF a.settledAt # Never THEN Max(a.paidThrough, a.settledAt)
    ELSE IF a.endReason = "customer" THEN Never
    ELSE a.paidThrough

Status(a, t) ==
    IF a.stoppedAt # Never THEN a.stopKind
    ELSE IF RestrictedFrom(a) # Never /\ t >= RestrictedFrom(a) THEN "restricted"
    ELSE IF a.unpaidAt # Never THEN "grace"
    ELSE IF a.basis = "trial" THEN "trial"
    ELSE "active"

StopDue(a) ==
    IF a.stoppedAt # Never THEN Never
    ELSE IF RestrictedFrom(a) # Never THEN RestrictedFrom(a) + RestrictedTicks
    ELSE IF a.endedAt # Never THEN Max(a.paidThrough, a.endedAt)
    ELSE Never

StopKind(a) ==
    IF RestrictedFrom(a) # Never THEN "suspended"
    ELSE "canceled"

NoticeDue(a, t) ==
    /\ StopDue(a) # Never
    /\ RestrictedFrom(a) # Never
    /\ a.noticeAt = Never
    /\ t >= StopDue(a) - NoticeTicks

StopAllowed(a, observed, t, settling) ==
    /\ StopDue(a) # Never
    /\ DueGuard => observed >= StopDue(a)
    /\ SettlingGuard => (~settling \/ observed >= StopDue(a) + SettlingTicks)
    /\ NoticeGuard => (RestrictedFrom(a) = Never \/ (a.noticeAt # Never /\ t >= a.noticeAt + NoticeTicks))

Trial == [
    basis |-> "trial", trialStartedAt |-> 0, generation |-> 0, payments |-> 0, settlements |-> 0,
    paidThrough |-> Never, endedAt |-> Never, endReason |-> "none", unpaidAt |-> Never,
    settledAt |-> Never, noticeAt |-> Never, stoppedAt |-> Never, stopKind |-> "none"]

Observed(s) == [
    Trial EXCEPT !.basis = "subscription", !.generation = s.generation, !.payments = s.payments,
                 !.settlements = s.settlements, !.paidThrough = s.paidThrough,
                 !.endedAt = s.endedAt, !.endReason = s.endReason]

Before(a, s) ==
    IF s.generation > a.generation
    THEN [Observed(s) EXCEPT !.endedAt = Never, !.endReason = "none"]
    ELSE a

PaymentThatCounts(s) == IF OnlyAPaymentGuard THEN s.paidAt ELSE s.closedAt

PaidSince(a, s) ==
    IF LaterPaymentGuard THEN PaymentThatCounts(s) > a.unpaidAt
    ELSE PaymentThatCounts(s) # Never

Owes(a, s) ==
    \/ \E charge \in Charges(s) : charge \in UnpaidDebts
    \/ /\ RecordedDebtGuard => a.unpaidAt # Never
       /\ "settling" \in Charges(s)
       /\ ~PaidSince(a, s)

FoldDebt(b, s, observed, t) ==
    LET extended == IF b.stoppedAt # Never THEN b
                    ELSE [b EXCEPT
                             !.paidThrough = s.paidThrough, !.payments = s.payments,
                             !.settlements = s.settlements]
    IN
    IF b.unpaidAt # Never
    THEN [Observed(s) EXCEPT
              !.unpaidAt = b.unpaidAt, !.noticeAt = b.noticeAt, !.stoppedAt = b.stoppedAt, !.stopKind = b.stopKind,
              !.payments = IF b.stoppedAt = Never THEN @ ELSE b.payments]
    ELSE IF EarlierStepGuard /\ Status(extended, t) # "active"
    THEN extended
    ELSE [Observed(s) EXCEPT !.unpaidAt = IF RecordedInstantGuard THEN observed ELSE s.paidThrough]

FoldEnd(b, s, t, first) ==
    LET paidAgain == s.payments > b.payments
        news == first \/ b.endedAt = Never \/ b.unpaidAt # Never \/ paidAgain
        restored == [Observed(s) EXCEPT
                         !.settledAt = IF s.settledLate /\ news THEN t ELSE b.settledAt, !.noticeAt = b.noticeAt]
        earned == /\ EarnedRestrictionGuard
                  /\ ~first
                  /\ b.endedAt # Never
                  /\ b.stoppedAt = Never
                  /\ Status(b, t) \in {"grace", "restricted"}
                  /\ StopDue(restored) # Never
                  /\ StopKind(restored) = "canceled"
    IN
    IF b.stoppedAt # Never /\ ~paidAgain
    THEN [Observed(s) EXCEPT
              !.payments = b.payments, !.settledAt = b.settledAt, !.noticeAt = b.noticeAt,
              !.stoppedAt = b.stoppedAt, !.stopKind = b.stopKind]
    ELSE IF earned THEN [restored EXCEPT !.settledAt = Lower(t, RestrictedFrom(b))]
    ELSE restored

Fold(a, s, observed, t) ==
    LET b == Before(a, s)
        folded == IF Owes(b, s) THEN FoldDebt(b, s, observed, t)
                  ELSE IF s.sub = "live" THEN Observed(s)
                  ELSE FoldEnd(b, s, t, s.generation > a.generation)
        kept == /\ StopDue(folded) = StopDue(b)
                /\ StopDue(folded) = Never \/ StopKind(folded) = StopKind(b)
    IN
    IF s.generation = 0
    THEN IF ~FirstPaidGuard /\ s.first # "none"
         THEN [Observed(s) EXCEPT !.paidThrough = t + PeriodTicks]
         ELSE a
    ELSE IF NoticeResetGuard /\ ~kept
    THEN [folded EXCEPT !.noticeAt = Never]
    ELSE folded

Settling(s) == s.first = "settling" \/ \E charge \in Charges(s) : charge \in SettlingDebts
Covered(a, s) == s.sub = "live" /\ ~Owes(Before(a, s), s)

Stop(a, s, observed, t) ==
    IF StopAllowed(a, observed, t, Settling(s))
    THEN [a EXCEPT !.stoppedAt = t, !.stopKind = StopKind(a)]
    ELSE a

Pass(a, s, observed, t) ==
    IF SamePassGuard
    THEN Stop(Fold(a, s, observed, t), s, observed, t)
    ELSE LET stopped == Stop(a, s, observed, t)
         IN IF stopped.stoppedAt # a.stoppedAt THEN stopped ELSE Fold(a, s, observed, t)

NoProvider == [
    sub |-> "none", endReason |-> "none", endedAt |-> Never, debt |-> "none", first |-> "none",
    paidThrough |-> Never, generation |-> 0, payments |-> 0, settlements |-> 0, settledLate |-> FALSE,
    second |-> "none", paidAt |-> Never, closedAt |-> Never]
NoEvidence == [state |-> NoProvider, at |-> 0]

Init ==
    /\ now = 0
    /\ provider = NoProvider
    /\ account = Trial
    /\ noticeFor = Never
    /\ up = TRUE
    /\ outages = 0
    /\ events = 0
    /\ step = [h \in Handlers |-> "idle"]
    /\ seen = [h \in Handlers |-> NoEvidence]
    /\ valid = [h \in Handlers |-> FALSE]

Change(next) ==
    /\ provider' = next
    /\ events' = Lower(events + 1, MaxEvents)
    /\ UNCHANGED <<now, account, noticeFor, up, outages, workerVars>>

AttemptFirstPayment(result) ==
    /\ provider.sub # "live"
    /\ provider.generation < MaxGenerations
    /\ provider.first = "none"
    /\ Change([provider EXCEPT !.first = result])

ConfirmFirstPayment ==
    /\ provider.sub # "live"
    /\ provider.generation < MaxGenerations
    /\ provider.settlements < MaxSettlements
    /\ Change([NoProvider EXCEPT
           !.sub = "live", !.paidThrough = now + PeriodTicks, !.generation = provider.generation + 1,
           !.payments = provider.payments + 1, !.settlements = provider.settlements + 1,
           !.paidAt = now, !.closedAt = now])

Renew(result) ==
    /\ provider.sub = "live"
    /\ provider.debt = "none"
    /\ now >= provider.paidThrough
    /\ Change([provider EXCEPT !.debt = result])

AddSecondCharge(result) ==
    /\ MaxCharges = 2
    /\ provider.sub = "live"
    /\ provider.debt # "none"
    /\ provider.second = "none"
    /\ Change([provider EXCEPT !.second = result])

Advance(charge, from, to) ==
    /\ provider[charge] \in from
    /\ Change([provider EXCEPT ![charge] = to])

StartTheCharge(charge) == Advance(charge, {"overdue"}, "settling")
FailTheCharge(charge) == Advance(charge, {"overdue", "settling"}, "failed")
RetryTheCharge(charge) == Advance(charge, {"failed"}, "retrying")

Without(charge) ==
    IF charge = "debt" THEN [provider EXCEPT !.debt = provider.second, !.second = "none"]
    ELSE [provider EXCEPT !.second = "none"]

PayTheCharge(charge) ==
    /\ provider[charge] # "none"
    /\ provider.settlements < MaxSettlements
    /\ Change([Without(charge) EXCEPT
           !.paidThrough = @ + PeriodTicks, !.payments = @ + 1, !.settlements = @ + 1,
           !.settledLate = provider.sub = "ended", !.paidAt = now, !.closedAt = now])

VoidTheCharge(charge) ==
    /\ provider[charge] # "none"
    /\ provider.settlements < MaxSettlements
    /\ Change([Without(charge) EXCEPT
           !.settlements = @ + 1, !.settledLate = provider.sub = "ended", !.closedAt = now])

EndSubscription(reason) ==
    /\ provider.sub = "live"
    /\ reason = "non_payment" => \E charge \in Charges(provider) : charge \in UnpaidDebts
    /\ Change([provider EXCEPT !.sub = "ended", !.endReason = reason, !.endedAt = now])

ProviderStep ==
    \/ \E result \in {"declined", "settling"} : AttemptFirstPayment(result)
    \/ ConfirmFirstPayment
    \/ \E result \in NewCharges : Renew(result) \/ AddSecondCharge(result)
    \/ \E charge \in ChargeFields :
        \/ StartTheCharge(charge)
        \/ FailTheCharge(charge)
        \/ RetryTheCharge(charge)
        \/ PayTheCharge(charge)
        \/ VoidTheCharge(charge)
    \/ \E reason \in Reasons \ {"none"} : EndSubscription(reason)

LoseEvent ==
    /\ events > 0
    /\ events' = events - 1
    /\ UNCHANGED <<now, provider, account, noticeFor, up, outages, workerVars>>

Retrieve(h) ==
    /\ up
    /\ step[h] = "idle"
    /\ step' = [step EXCEPT ![h] = "retrieved"]
    /\ seen' = [seen EXCEPT ![h] = [state |-> provider, at |-> now]]
    /\ valid' = [valid EXCEPT ![h] = TRUE]
    /\ UNCHANGED <<now, provider, account, noticeFor, up, outages>>

HandleEvent(h) == events > 0 /\ Retrieve(h) /\ events' \in {events - 1, events}
Reconcile(h) == PeriodicGuard /\ Retrieve(h) /\ UNCHANGED events

Finish(h) ==
    /\ step' = [step EXCEPT ![h] = "idle"]
    /\ seen' = [seen EXCEPT ![h] = NoEvidence]

Write(h) ==
    /\ up
    /\ step[h] = "retrieved"
    /\ VersionGuard => valid[h]
    /\ account' = Pass(account, seen[h].state, seen[h].at, now)
    /\ noticeFor' = IF account'.noticeAt = Never THEN Never ELSE noticeFor
    /\ Finish(h)
    /\ valid' = [k \in Handlers |-> FALSE]
    /\ UNCHANGED <<now, provider, up, outages, events>>

LoseTheVersion(h) ==
    /\ up
    /\ step[h] = "retrieved"
    /\ ~valid[h]
    /\ Finish(h)
    /\ UNCHANGED <<now, provider, account, noticeFor, up, outages, events, valid>>

IssueNotice ==
    /\ up
    /\ NoticeDue(account, now)
    /\ account' = [account EXCEPT !.noticeAt = now]
    /\ noticeFor' = StopDue(account)
    /\ valid' = [h \in Handlers |-> FALSE]
    /\ UNCHANGED <<now, provider, up, outages, events, step, seen>>

GoDown ==
    /\ up
    /\ outages < MaxOutages
    /\ up' = FALSE
    /\ outages' = outages + 1
    /\ step' = [h \in Handlers |-> "idle"]
    /\ seen' = [h \in Handlers |-> NoEvidence]
    /\ valid' = [h \in Handlers |-> FALSE]
    /\ UNCHANGED <<now, provider, account, noticeFor, events>>

ComeBack ==
    /\ ~up
    /\ up' = TRUE
    /\ UNCHANGED <<now, provider, account, noticeFor, outages, events, workerVars>>

Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<provider, account, noticeFor, up, outages, events, workerVars>>

Next ==
    \/ ProviderStep
    \/ LoseEvent
    \/ \E h \in Handlers : HandleEvent(h) \/ Reconcile(h) \/ Write(h) \/ LoseTheVersion(h)
    \/ IssueNotice
    \/ GoDown
    \/ ComeBack
    \/ Tick

Spec == Init /\ [][Next]_vars

FairSpec ==
    /\ Spec
    /\ WF_vars(ComeBack)
    /\ \A h \in Handlers : SF_vars(Reconcile(h)) /\ SF_vars(Write(h)) /\ WF_vars(LoseTheVersion(h))

Symmetry == Permutations(Handlers)

Rank(status) ==
    IF status \in {"trial", "active"} THEN 0
    ELSE IF status = "grace" THEN 1
    ELSE IF status = "restricted" THEN 2
    ELSE 3

TypeOK ==
    /\ now \in 0..MaxTime
    /\ provider.sub \in Subscriptions
    /\ provider.endReason \in Reasons
    /\ provider.debt \in Debts
    /\ provider.second \in Debts
    /\ provider.debt = "none" => provider.second = "none"
    /\ provider.first \in FirstPayments
    /\ Status(account, now) \in Statuses
    /\ step \in [Handlers -> {"idle", "retrieved"}]

ATrialWithoutAPaymentKeepsItsFacts == provider.generation = 0 => account.basis = "trial"
ARecordedStopHasItsKind == (account.stoppedAt # Never) = (account.stopKind \in {"suspended", "canceled"})

StopRecorded == account.stoppedAt = Never /\ account'.stoppedAt # Never
RecordedBy(h) == step[h] = "retrieved" /\ step'[h] = "idle"
Unstopped(a) == [a EXCEPT !.stoppedAt = Never, !.stopKind = "none"]

NoStopAfterAConfirmedPayment ==
    [][StopRecorded => \A h \in Handlers : RecordedBy(h) => ~Covered(account, seen[h].state)]_vars
TheEvidenceIsFromAfterTheDueInstant ==
    [][StopRecorded => \A h \in Handlers : RecordedBy(h) => seen[h].at >= StopDue(Unstopped(account'))]_vars
EveryStopWasAnnounced ==
    [][StopRecorded /\ account'.stopKind = "suspended" =>
        /\ account'.noticeAt # Never
        /\ now >= account'.noticeAt + NoticeTicks
        /\ noticeFor' = StopDue(Unstopped(account'))]_vars
ASettlingPaymentPostponesTheStop ==
    [][StopRecorded => \A h \in Handlers :
        RecordedBy(h) /\ Settling(seen[h].state) =>
            seen[h].at >= StopDue(Unstopped(account')) + SettlingTicks]_vars
MovesBack == Rank(Status(account', now')) < Rank(Status(account, now))

OnlyASettlementMovesATenantBack ==
    [][MovesBack => \E h \in Handlers :
        /\ RecordedBy(h)
        /\ IF account.unpaidAt # Never THEN seen[h].state.closedAt >= account.unpaidAt
            ELSE account'.settlements > account.settlements]_vars
AChargeInProcessIsClearedOnlyByALaterPayment ==
    [][MovesBack => \A h \in Handlers :
        RecordedBy(h) /\ "settling" \in Charges(seen[h].state) /\ Before(account, seen[h].state).unpaidAt # Never =>
            seen[h].state.paidAt > Before(account, seen[h].state).unpaidAt]_vars
OlderEvidenceNeverOverwritesNewer == [][account'.settlements >= account.settlements]_vars
NoDebtIsRecordedWithoutAChargeDue ==
    [][\A h \in Handlers :
        /\ RecordedBy(h)
        /\ seen[h].state.sub = "live"
        /\ Charges(seen[h].state) \cap UnpaidDebts = {}
        /\ account.unpaidAt = Never
        => account'.unpaidAt = Never]_vars
AnEndedAccountInArrearsIsNeverCanceled ==
    [][/\ account.endedAt # Never
       /\ account.stoppedAt = Never
       /\ Status(account, now) \in {"grace", "restricted"}
       /\ account'.generation = account.generation
       => /\ account'.stopKind # "canceled"
          /\ StopDue(account') = Never \/ StopKind(account') # "canceled"]_vars
TheGraceIsWhole ==
    [][account'.unpaidAt # account.unpaidAt /\ account'.unpaidAt # Never =>
        \E h \in Handlers : RecordedBy(h) /\ account'.unpaidAt = seen[h].at]_vars

APaidTenantIsServed ==
    Covered(account, provider) ~> (~Covered(account, provider) \/ Status(account, now) = "active")
ALiveDebtIsDue == provider.sub = "live" /\ \E charge \in Charges(provider) : charge \in {"overdue", "failed"}
AnUnpaidTenantIsRecorded == ALiveDebtIsDue ~> (~ALiveDebtIsDue \/ account.unpaidAt # Never)

NeverSuspended == account.stopKind # "suspended"
NeverCanceled == account.stopKind # "canceled"
NeverPaidInTheWindow == [][~(StopRecorded /\ Covered(account, provider))]_vars
NeverRestored == [][~(account.stoppedAt # Never /\ account'.stoppedAt = Never)]_vars
NeverRestrictedAgain == ~(account.settledAt # Never /\ Status(account, now) = "restricted")
NeverPostponed ==
    ~\E h \in Handlers :
        /\ step[h] = "retrieved"
        /\ Settling(seen[h].state)
        /\ StopDue(account) # Never
        /\ seen[h].at >= StopDue(account)
NeverLostTheVersion == ~\E h \in Handlers : step[h] = "retrieved" /\ ~valid[h]
NeverPaidAfterTheDueInstant ==
    [][~(StopDue(account) # Never /\ now > StopDue(account) /\ account'.settlements > account.settlements)]_vars
NeverSettledWhileDown ==
    [][~(~up /\ provider.debt # "none" /\ provider'.settlements > provider.settlements)]_vars
NeverSuspendedForARecordedDebt == ~(account.stopKind = "suspended" /\ account.unpaidAt # Never)
NeverClearedWithoutANewSettlement ==
    [][~\E h \in Handlers :
        /\ RecordedBy(h)
        /\ account.unpaidAt # Never
        /\ account'.unpaidAt = Never
        /\ account'.settlements = account.settlements
        /\ "settling" \in Charges(seen[h].state)
        /\ seen[h].at < seen[h].state.paidThrough]_vars
=============================================================================
