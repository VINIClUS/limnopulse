------------------------- MODULE NotificationHandoff -------------------------
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Relays,
    Deliveries,
    MaxAttempts,
    MaxCrashes,
    WorldChanges,
    PromptRelay,
    CallTicks,
    LeaseTicks,
    SpacingTicks,
    HorizonTicks,
    LeaseGuard,
    FenceGuard,
    LeaseCoversCallGuard,
    CallDeadlineGuard,
    RecordBeforeCallGuard,
    LookupGuard,
    SpacingGuard,
    HorizonGuard,
    MembershipGuard,
    ResolvedGuard,
    OpeningGuard,
    WithdrawnGuard,
    ExpiredGuard,
    RoundGuard,
    NoticeGuard

DeliveryStates == {"pending", "accepted", "confirmed", "failed", "cancelled", "unknown"}
DeliveryTransitions == {
    <<"pending", "accepted">>, <<"pending", "failed">>, <<"pending", "cancelled">>, <<"pending", "unknown">>,
    <<"accepted", "confirmed">>, <<"accepted", "failed">>, <<"accepted", "unknown">>}
TerminalStates == {"confirmed", "failed", "cancelled", "unknown"}
ReachedStates == {"accepted", "confirmed"}
UnreachedStates == {"failed", "cancelled", "unknown"}
Rounds == {"billing", "retry"}
Outcomes == {"started", "rejected"}
RunStates == {"none", "processing", "confirmed", "failed"}
Steps == {"idle", "claimed", "cleared", "planned", "started", "calling", "answered"}
Answers == {"none", "accepted", "rejected", "permanent", "ambiguous"}
RequestStates == {"none", "open", "echo", "landed", "lost", "refused"}
InFlight == {"open", "echo"}

Nobody == "nobody"
MaxSends == MaxAttempts + 1
RequestTicks == 2 * CallTicks

VARIABLES
    state,
    attempts,
    outcome,
    sinceFirst,
    sinceLast,
    sinceAccepted,
    wait,
    owner,
    leaseLeft,
    step,
    target,
    callLeft,
    answer,
    sent,
    request,
    sends,
    lookedUp,
    runs,
    run,
    member,
    resolved,
    old,
    recoveryDue,
    withdrawn,
    expired,
    retryDue,
    recorded,
    crashes

deliveryVars == <<state, attempts, outcome, sinceFirst, sinceLast, sinceAccepted, wait, owner, leaseLeft>>
relayVars == <<step, target, callLeft, answer, sent>>
providerVars == <<request, sends, runs, run>>
incidentVars == <<resolved, old, recoveryDue>>
noticeVars == <<withdrawn, expired, retryDue, recorded>>
worldVars == <<member, incidentVars, noticeVars>>
vars == <<deliveryVars, relayVars, providerVars, lookedUp, worldVars, crashes>>

Lower(a, b) == IF a < b THEN a ELSE b
Less(a) == IF a = 0 THEN 0 ELSE a - 1
Notices == Rounds \cap Deliveries
FirstRoundIsOver ==
    \/ "billing" \in withdrawn
    \/ state["billing"] \in UnreachedStates
    \/ "billing" \in expired /\ state["billing"] \notin ReachedStates
Due(d) ==
    CASE d = "recovery" -> recoveryDue
      [] d = "retry" -> retryDue
      [] OTHER -> TRUE
Holds(p) == owner[target[p]] = p
CallsTo(d) == {p \in Relays : step[p] = "calling" /\ target[p] = d}
OpenRequests(d) == {n \in 1..MaxSends : request[d][n] \in InFlight}
Remaining(d) == IF sinceLast[d] >= SpacingTicks THEN 0 ELSE SpacingTicks - sinceLast[d]
MayResend(d) == attempts[d] < MaxAttempts /\ sinceFirst[d] < HorizonTicks

Init ==
    /\ state = [d \in Deliveries |-> "pending"]
    /\ attempts = [d \in Deliveries |-> 0]
    /\ outcome = [d \in Deliveries |-> "started"]
    /\ sinceFirst = [d \in Deliveries |-> 0]
    /\ sinceLast = [d \in Deliveries |-> 0]
    /\ sinceAccepted = [d \in Deliveries |-> 0]
    /\ wait = [d \in Deliveries |-> 0]
    /\ owner = [d \in Deliveries |-> Nobody]
    /\ leaseLeft = [d \in Deliveries |-> 0]
    /\ step = [p \in Relays |-> "idle"]
    /\ target = [p \in Relays |-> "opening"]
    /\ callLeft = [p \in Relays |-> 0]
    /\ answer = [p \in Relays |-> "none"]
    /\ sent = [p \in Relays |-> 0]
    /\ request = [d \in Deliveries |-> [n \in 1..MaxSends |-> "none"]]
    /\ sends = [d \in Deliveries |-> 0]
    /\ runs = [d \in Deliveries |-> 0]
    /\ run = [d \in Deliveries |-> "none"]
    /\ lookedUp = [d \in Deliveries |-> FALSE]
    /\ member = TRUE
    /\ resolved = FALSE
    /\ old = FALSE
    /\ recoveryDue = FALSE
    /\ withdrawn = {}
    /\ expired = {}
    /\ retryDue = FALSE
    /\ recorded = FALSE
    /\ crashes = 0

Idle(p) ==
    /\ step' = [step EXCEPT ![p] = "idle"]
    /\ target' = [target EXCEPT ![p] = "opening"]
    /\ callLeft' = [callLeft EXCEPT ![p] = 0]
    /\ answer' = [answer EXCEPT ![p] = "none"]
    /\ sent' = [sent EXCEPT ![p] = 0]

Enter(p, s) ==
    /\ step' = [step EXCEPT ![p] = s]
    /\ UNCHANGED <<target, callLeft, answer, sent>>

Save(p, next, delay) ==
    LET d == target[p] IN
    /\ IF Holds(p)
       THEN /\ state' = [state EXCEPT ![d] = next]
            /\ wait' = [wait EXCEPT ![d] = IF next \in TerminalStates THEN 0 ELSE delay]
            /\ owner' = [owner EXCEPT ![d] = Nobody]
            /\ leaseLeft' = [leaseLeft EXCEPT ![d] = 0]
            /\ sinceAccepted' = [sinceAccepted EXCEPT ![d] = IF state[d] = "accepted" THEN @ ELSE 0]
       ELSE UNCHANGED <<state, wait, owner, leaseLeft, sinceAccepted>>
    /\ UNCHANGED <<attempts, sinceFirst, sinceLast>>
    /\ Idle(p)

Claim(p, d) ==
    /\ step[p] = "idle"
    /\ Due(d)
    /\ state[d] \notin TerminalStates
    /\ wait[d] = 0
    /\ LeaseGuard => leaseLeft[d] = 0
    /\ owner' = [owner EXCEPT ![d] = p]
    /\ leaseLeft' = [leaseLeft EXCEPT ![d] = LeaseTicks]
    /\ step' = [step EXCEPT ![p] = "claimed"]
    /\ target' = [target EXCEPT ![p] = d]
    /\ UNCHANGED <<state, attempts, outcome, sinceFirst, sinceLast, sinceAccepted, wait, callLeft, answer, sent,
                   providerVars, lookedUp, worldVars, crashes>>

LookupBeforeSending(p) ==
    LET d == target[p] IN
    /\ step[p] = "claimed"
    /\ state[d] = "pending"
    /\ attempts[d] > 0
    /\ UNCHANGED <<outcome, providerVars, worldVars, crashes>>
    /\ IF LookupGuard /\ runs[d] > 0
       THEN Save(p, "accepted", SpacingTicks) /\ UNCHANGED lookedUp
       ELSE IF ~MayResend(d)
       THEN /\ Save(p, IF outcome[d] = "rejected" THEN "failed" ELSE "unknown", 0)
            /\ UNCHANGED lookedUp
       ELSE /\ Enter(p, "cleared")
            /\ lookedUp' = [lookedUp EXCEPT ![d] = LookupGuard]
            /\ UNCHANGED deliveryVars

LookupUnavailable(p) ==
    LET d == target[p]
        since == IF state[d] = "accepted" THEN sinceAccepted[d] ELSE sinceFirst[d]
    IN
    /\ step[p] = "claimed"
    /\ state[d] = "accepted" \/ attempts[d] > 0
    /\ IF HorizonGuard /\ since >= HorizonTicks
       THEN Save(p, "unknown", 0)
       ELSE Save(p, state[d], 1)
    /\ UNCHANGED <<outcome, providerVars, lookedUp, worldVars, crashes>>

Confirm(p) ==
    LET d == target[p] IN
    /\ step[p] = "claimed"
    /\ state[d] = "accepted"
    /\ IF run[d] \in {"confirmed", "failed"}
       THEN Save(p, run[d], 0)
       ELSE IF HorizonGuard /\ sinceAccepted[d] >= HorizonTicks
       THEN Save(p, "unknown", 0)
       ELSE Save(p, "accepted", 1)
    /\ UNCHANGED <<outcome, providerVars, lookedUp, worldVars, crashes>>

Plan(p) ==
    LET d == target[p] IN
    /\ step[p] = "cleared" \/ (step[p] = "claimed" /\ state[d] = "pending" /\ attempts[d] = 0)
    /\ UNCHANGED <<outcome, providerVars, lookedUp, worldVars, crashes>>
    /\ IF OpeningGuard /\ d = "recovery" /\ state["opening"] = "pending"
       THEN Save(p, "pending", 1)
       ELSE IF OpeningGuard /\ d = "recovery" /\ state["opening"] \notin ReachedStates
       THEN Save(p, "cancelled", 0)
       ELSE IF ResolvedGuard /\ d = "opening" /\ attempts[d] = 0 /\ resolved /\ old
       THEN Save(p, "cancelled", 0)
       ELSE IF (WithdrawnGuard /\ d \in withdrawn) \/ (ExpiredGuard /\ d \in expired)
       THEN Save(p, "cancelled", 0)
       ELSE IF MembershipGuard /\ ~member
       THEN Save(p, "cancelled", 0)
       ELSE Enter(p, "planned") /\ UNCHANGED deliveryVars

StartAttempt(p) ==
    LET d == target[p] IN
    /\ step[p] = "planned"
    /\ LeaseCoversCallGuard => leaseLeft[d] > CallTicks
    /\ FenceGuard => (Holds(p) /\ leaseLeft[d] > 0)
    /\ step' = [step EXCEPT ![p] = "started"]
    /\ callLeft' = [callLeft EXCEPT ![p] = CallTicks]
    /\ IF RecordBeforeCallGuard
       THEN /\ attempts' = [attempts EXCEPT ![d] = Lower(@ + 1, MaxSends)]
            /\ outcome' = [outcome EXCEPT ![d] = "started"]
            /\ sinceFirst' = [sinceFirst EXCEPT ![d] = IF attempts[d] = 0 THEN 0 ELSE @]
            /\ sinceLast' = [sinceLast EXCEPT ![d] = 0]
            /\ wait' = [wait EXCEPT ![d] = IF SpacingGuard THEN SpacingTicks ELSE 0]
       ELSE UNCHANGED <<attempts, outcome, sinceFirst, sinceLast, wait>>
    /\ UNCHANGED <<state, sinceAccepted, owner, leaseLeft, target, answer, sent, providerVars, lookedUp, worldVars, crashes>>

GiveUpPlanning(p) ==
    /\ step[p] = "planned"
    /\ ~Holds(p) \/ leaseLeft[target[p]] <= CallTicks
    /\ Idle(p)
    /\ UNCHANGED <<deliveryVars, providerVars, lookedUp, worldVars, crashes>>

Call(p) ==
    LET d == target[p]
        n == sends[d] + 1
    IN
    /\ step[p] = "started"
    /\ CallDeadlineGuard => callLeft[p] > 0
    /\ n <= MaxSends
    /\ step' = [step EXCEPT ![p] = "calling"]
    /\ callLeft' = [callLeft EXCEPT ![p] = CallTicks]
    /\ sent' = [sent EXCEPT ![p] = n]
    /\ sends' = [sends EXCEPT ![d] = n]
    /\ request' = [request EXCEPT ![d][n] = IF runs[d] = 0 THEN "open" ELSE "echo"]
    /\ lookedUp' = [lookedUp EXCEPT ![d] = FALSE]
    /\ UNCHANGED <<deliveryVars, target, answer, runs, run, worldVars, crashes>>

MissTheCallDeadline(p) ==
    /\ step[p] = "started"
    /\ callLeft[p] = 0
    /\ step' = [step EXCEPT ![p] = "answered"]
    /\ answer' = [answer EXCEPT ![p] = "ambiguous"]
    /\ UNCHANGED <<deliveryVars, target, callLeft, sent, providerVars, lookedUp, worldVars, crashes>>

Land(d, n) ==
    /\ request[d][n] \in InFlight
    /\ request' = [request EXCEPT ![d][n] = "landed"]
    /\ runs' = [runs EXCEPT ![d] = IF request[d][n] = "open" THEN @ + 1 ELSE @]
    /\ run' = [run EXCEPT ![d] = IF @ = "none" THEN "processing" ELSE @]
    /\ UNCHANGED <<deliveryVars, relayVars, sends, lookedUp, worldVars, crashes>>

NotLand(d, n, result) ==
    /\ request[d][n] \in InFlight
    /\ request' = [request EXCEPT ![d][n] = result]
    /\ UNCHANGED <<deliveryVars, relayVars, sends, runs, run, lookedUp, worldVars, crashes>>

FinishRun(d, result) ==
    /\ run[d] = "processing"
    /\ run' = [run EXCEPT ![d] = result]
    /\ UNCHANGED <<deliveryVars, relayVars, request, sends, runs, lookedUp, worldVars, crashes>>

Answer(p, a) ==
    LET status == request[target[p]][sent[p]] IN
    /\ step[p] = "calling"
    /\ a = "accepted" => status = "landed"
    /\ a \in {"rejected", "permanent"} => status = "refused"
    /\ step' = [step EXCEPT ![p] = "answered"]
    /\ answer' = [answer EXCEPT ![p] = a]
    /\ UNCHANGED <<deliveryVars, target, callLeft, sent, providerVars, lookedUp, worldVars, crashes>>

Record(p) ==
    LET d == target[p] IN
    /\ step[p] = "answered"
    /\ UNCHANGED <<providerVars, lookedUp, worldVars, crashes>>
    /\ CASE answer[p] = "accepted" -> Save(p, "accepted", SpacingTicks) /\ UNCHANGED outcome
         [] answer[p] = "permanent" -> Save(p, "failed", 0) /\ UNCHANGED outcome
         [] answer[p] = "rejected" ->
              /\ Save(p, IF MayResend(d) THEN "pending" ELSE "failed", Remaining(d))
              /\ outcome' = IF Holds(p) THEN [outcome EXCEPT ![d] = "rejected"] ELSE outcome
         [] OTHER -> Save(p, "pending", IF SpacingGuard THEN Remaining(d) ELSE 0) /\ UNCHANGED outcome

Crash(p) ==
    /\ step[p] # "idle"
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ Idle(p)
    /\ UNCHANGED <<deliveryVars, providerVars, lookedUp, worldVars>>

Leave ==
    /\ member
    /\ member' = FALSE
    /\ UNCHANGED <<deliveryVars, relayVars, providerVars, lookedUp, incidentVars, noticeVars, crashes>>

Resolve ==
    /\ "opening" \in Deliveries
    /\ ~resolved
    /\ resolved' = TRUE
    /\ UNCHANGED <<deliveryVars, relayVars, providerVars, lookedUp, member, old, recoveryDue, noticeVars, crashes>>

AgeIntent ==
    /\ "opening" \in Deliveries
    /\ ~old
    /\ old' = TRUE
    /\ UNCHANGED <<deliveryVars, relayVars, providerVars, lookedUp, member, resolved, recoveryDue, noticeVars, crashes>>

ScheduleRecovery ==
    /\ resolved
    /\ ~recoveryDue
    /\ "recovery" \in Deliveries
    /\ recoveryDue' = TRUE
    /\ UNCHANGED <<deliveryVars, relayVars, providerVars, lookedUp, member, resolved, old, noticeVars, crashes>>

Withdraw(d) ==
    /\ d \in Notices \ withdrawn
    /\ Due(d)
    /\ withdrawn' = withdrawn \cup {d}
    /\ UNCHANGED <<deliveryVars, relayVars, providerVars, lookedUp, member, incidentVars, expired, retryDue, recorded, crashes>>

Expire(d) ==
    /\ d \in Notices \ expired
    /\ Due(d)
    /\ expired' = expired \cup {d}
    /\ UNCHANGED <<deliveryVars, relayVars, providerVars, lookedUp, member, incidentVars, withdrawn, retryDue, recorded, crashes>>

OpenRetry ==
    /\ "retry" \in Deliveries
    /\ ~retryDue
    /\ ~recorded
    /\ RoundGuard => FirstRoundIsOver
    /\ retryDue' = TRUE
    /\ UNCHANGED <<deliveryVars, relayVars, providerVars, lookedUp, member, incidentVars, withdrawn, expired, recorded, crashes>>

RecordNotice(d) ==
    /\ d \in Notices
    /\ ~recorded
    /\ d = "retry" \/ ~retryDue
    /\ NoticeGuard => state[d] \in ReachedStates /\ d \notin withdrawn
    /\ recorded' = TRUE
    /\ UNCHANGED <<deliveryVars, relayVars, providerVars, lookedUp, member, incidentVars, withdrawn, expired, retryDue, crashes>>

ChangeNotice == OpenRetry \/ \E d \in Notices : Withdraw(d) \/ Expire(d) \/ RecordNotice(d)

Tick ==
    /\ PromptRelay => \A p \in Relays : step[p] \in {"idle", "calling"}
    /\ \A p \in Relays : step[p] = "calling" => callLeft[p] > 0
    /\ \A d \in Deliveries : OpenRequests(d) # {} => sinceLast[d] < RequestTicks
    /\ sinceFirst' = [d \in Deliveries |->
           IF attempts[d] > 0 /\ state[d] = "pending" THEN Lower(sinceFirst[d] + 1, HorizonTicks) ELSE 0]
    /\ sinceLast' = [d \in Deliveries |->
           IF OpenRequests(d) # {} \/ (state[d] = "pending" /\ attempts[d] > 0)
           THEN Lower(sinceLast[d] + 1, SpacingTicks) ELSE 0]
    /\ sinceAccepted' = [d \in Deliveries |->
           IF state[d] = "accepted" THEN Lower(sinceAccepted[d] + 1, HorizonTicks) ELSE 0]
    /\ wait' = [d \in Deliveries |-> Less(wait[d])]
    /\ leaseLeft' = [d \in Deliveries |-> Less(leaseLeft[d])]
    /\ callLeft' = [p \in Relays |-> Less(callLeft[p])]
    /\ UNCHANGED <<state, attempts, outcome, owner, step, target, answer, sent, providerVars, lookedUp, worldVars, crashes>>

RelayStep(p) ==
    \/ \E d \in Deliveries : Claim(p, d)
    \/ LookupBeforeSending(p)
    \/ LookupUnavailable(p)
    \/ Confirm(p)
    \/ Plan(p)
    \/ StartAttempt(p)
    \/ GiveUpPlanning(p)
    \/ Call(p)
    \/ MissTheCallDeadline(p)
    \/ \E a \in Answers \ {"none"} : Answer(p, a)
    \/ Record(p)

SettleRequest(d, n) == Land(d, n) \/ NotLand(d, n, "lost") \/ NotLand(d, n, "refused")

RelaySymmetry == Permutations(Relays)

Next ==
    \/ \E p \in Relays : RelayStep(p) \/ Crash(p)
    \/ \E d \in Deliveries, n \in 1..MaxSends : SettleRequest(d, n)
    \/ \E d \in Deliveries, result \in {"confirmed", "failed"} : FinishRun(d, result)
    \/ WorldChanges /\ (Leave \/ Resolve \/ AgeIntent \/ ScheduleRecovery \/ ChangeNotice)
    \/ Tick

Spec == Init /\ [][Next]_vars

Busy(p) == step[p] # "idle" /\ RelayStep(p)
ClaimSome(d) == \E p \in Relays : Claim(p, d)

FairSpec ==
    /\ Spec
    /\ WF_vars(Tick)
    /\ \A p \in Relays : WF_vars(Busy(p)) /\ SF_vars(StartAttempt(p)) /\ SF_vars(Call(p))
    /\ \A d \in Deliveries : SF_vars(ClaimSome(d))
    /\ \A d \in Deliveries, n \in 1..MaxSends : WF_vars(SettleRequest(d, n))

TypeOK ==
    /\ state \in [Deliveries -> DeliveryStates]
    /\ attempts \in [Deliveries -> 0..MaxSends]
    /\ outcome \in [Deliveries -> Outcomes]
    /\ owner \in [Deliveries -> Relays \cup {Nobody}]
    /\ step \in [Relays -> Steps]
    /\ answer \in [Relays -> Answers]
    /\ request \in [Deliveries -> [1..MaxSends -> RequestStates]]
    /\ run \in [Deliveries -> RunStates]
    /\ withdrawn \in SUBSET Notices
    /\ expired \in SUBSET Notices
    /\ retryDue \in BOOLEAN
    /\ recorded \in BOOLEAN

NoConcurrentCalls == \A d \in Deliveries : Cardinality(CallsTo(d)) <= 1
NoDuplicateRun == \A d \in Deliveries : runs[d] <= 1
AttemptsAreBounded == \A d \in Deliveries : attempts[d] <= MaxAttempts /\ sends[d] <= MaxAttempts
CallsRunUnderTheirLease == \A p \in Relays : step[p] = "calling" => Holds(p) /\ leaseLeft[target[p]] > 0
AcceptedMeansARunExists == \A d \in Deliveries : state[d] \in ReachedStates => runs[d] > 0
RecoveryFollowsAnAnnouncedOpening ==
    \A d \in Deliveries \cap {"recovery"} : sends[d] > 0 => runs["opening"] > 0

NoResendWithoutLookup ==
    [][\A d \in Deliveries : sends'[d] # sends[d] /\ sends[d] > 0 => lookedUp[d]]_vars
ResendsRespectTheSpacing ==
    [][\A d \in Deliveries : attempts'[d] # attempts[d] /\ attempts[d] > 0 => sinceLast[d] >= SpacingTicks]_vars
LeasesAreTakenOnlyAfterExpiry ==
    [][\A d \in Deliveries : owner'[d] # owner[d] /\ owner'[d] # Nobody => leaseLeft[d] = 0]_vars
OnlyMembersAreNotified ==
    [][\A p \in Relays : step'[p] = "planned" /\ step[p] # "planned" => member]_vars
StaleResolvedIncidentsStaySilent ==
    [][\A p \in Relays :
        step'[p] = "planned" /\ step[p] # "planned" /\ target[p] = "opening" /\ attempts["opening"] = 0
            => ~(resolved /\ old)]_vars
ActiveIncidentsAreNeverSilenced ==
    [][state'["opening"] = "cancelled" /\ state["opening"] # "cancelled" => ~member \/ (resolved /\ old)]_vars
WithdrawnNoticesStaySilent ==
    [][\A p \in Relays : step'[p] = "planned" /\ step[p] # "planned" => target[p] \notin withdrawn]_vars
ExpiredNoticesStaySilent ==
    [][\A p \in Relays : step'[p] = "planned" /\ step[p] # "planned" => target[p] \notin expired]_vars
OpenNoticesAreNeverSilenced ==
    [][\A d \in Notices :
        state'[d] = "cancelled" /\ state[d] # "cancelled" => ~member \/ d \in withdrawn \/ d \in expired]_vars
ANewRoundFollowsAnUnreachedOne ==
    [][retryDue' /\ ~retryDue =>
        \/ "billing" \in withdrawn
        \/ state["billing"] \in UnreachedStates
        \/ "billing" \in expired /\ state["billing"] = "pending"]_vars
OnlyAnAcceptedNoticeIsRecorded ==
    [][recorded' /\ ~recorded =>
        \E d \in Notices \ withdrawn : state[d] \in ReachedStates /\ runs[d] > 0]_vars
TransitionsFollowTheTable ==
    [][\A d \in Deliveries : state'[d] # state[d] => <<state[d], state'[d]>> \in DeliveryTransitions]_vars

EveryDeliverySettles == \A d \in Deliveries : Due(d) ~> state[d] \in TerminalStates

NeverConfirmed == state["recovery"] # "confirmed"
NeverUnknown == state["opening"] # "unknown"
NeverResent == sends["opening"] < 2
NeverAcceptedByLookup == ~(state["opening"] = "accepted" /\ crashes > 0 /\ sends["opening"] = 1)
NeverSilenced == ~(state["opening"] = "cancelled" /\ member)
NeverRecoveredAfterCancellation == ~(state["opening"] = "cancelled" /\ state["recovery"] = "cancelled" /\ member)
NeverRecordedInTheSecondRound == ~(recorded /\ state["retry"] = "accepted" /\ sends["billing"] = 1)
NeverWithdrawnBetweenAttempts ==
    ~(state["billing"] = "cancelled" /\ sends["billing"] = 1 /\ member /\ expired = {})
=============================================================================
