------------------------------ MODULE SmsBudget ------------------------------
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    Workers,
    Reservations,
    CallLimit,
    MoneyLimit,
    Price,
    MaxCrashes,
    PeriodGuard,
    IdentityGuard,
    StartGuard,
    CallCountGuard,
    AmbiguousGuard,
    MaxPriceGuard

ReservationStates == {"none", "reserved", "released", "provider_call_started", "accepted", "ambiguous", "not_charged", "settled"}
ReservationTransitions == {
    <<"reserved", "released">>, <<"reserved", "provider_call_started">>,
    <<"provider_call_started", "accepted">>, <<"provider_call_started", "ambiguous">>,
    <<"provider_call_started", "not_charged">>, <<"provider_call_started", "settled">>,
    <<"accepted", "settled">>,
    <<"ambiguous", "accepted">>, <<"ambiguous", "not_charged">>, <<"ambiguous", "settled">>}
HoldingStates == {"reserved", "provider_call_started", "accepted", "ambiguous"}
StartedStates == {"provider_call_started", "accepted", "ambiguous", "not_charged", "settled"}
Outcomes == {"none", "charged", "refused"}
Steps == {"idle", "checked", "holding", "started", "answered"}
Answers == {"none", "accepted", "ambiguous", "not_charged"}

VARIABLES
    state,
    callsReserved,
    callsStarted,
    moneyReserved,
    moneySettled,
    moneyReleased,
    step,
    target,
    fits,
    answer,
    outcome,
    calls,
    cost,
    crashes

periodVars == <<callsReserved, callsStarted, moneyReserved, moneySettled, moneyReleased>>
workerVars == <<step, target, fits, answer>>
providerVars == <<outcome, calls, cost>>
vars == <<state, periodVars, workerVars, providerVars, crashes>>

RECURSIVE Sum(_, _)
Sum(f, S) == IF S = {} THEN 0 ELSE LET r == CHOOSE x \in S : TRUE IN f[r] + Sum(f, S \ {r})
InStates(S) == {r \in Reservations : state[r] \in S}
Fits ==
    /\ callsReserved + callsStarted < CallLimit
    /\ moneyReserved + moneySettled + Price <= MoneyLimit

Init ==
    /\ state = [r \in Reservations |-> "none"]
    /\ callsReserved = 0
    /\ callsStarted = 0
    /\ moneyReserved = 0
    /\ moneySettled = 0
    /\ moneyReleased = 0
    /\ step = [w \in Workers |-> "idle"]
    /\ target = [w \in Workers |-> CHOOSE r \in Reservations : TRUE]
    /\ fits = [w \in Workers |-> FALSE]
    /\ answer = [w \in Workers |-> "none"]
    /\ outcome = [r \in Reservations |-> "none"]
    /\ calls = [r \in Reservations |-> 0]
    /\ cost = [r \in Reservations |-> 0]
    /\ crashes = 0

Enter(w, next) == step' = [step EXCEPT ![w] = next] /\ UNCHANGED <<target, fits, answer>>
Idle(w) ==
    /\ step' = [step EXCEPT ![w] = "idle"]
    /\ target' = [target EXCEPT ![w] = CHOOSE r \in Reservations : TRUE]
    /\ fits' = [fits EXCEPT ![w] = FALSE]
    /\ answer' = [answer EXCEPT ![w] = "none"]

Check(w, r) ==
    /\ step[w] = "idle"
    /\ state[r] = "none"
    /\ Fits
    /\ step' = [step EXCEPT ![w] = "checked"]
    /\ target' = [target EXCEPT ![w] = r]
    /\ fits' = [fits EXCEPT ![w] = TRUE]
    /\ UNCHANGED <<state, periodVars, answer, providerVars, crashes>>

Reserve(w) ==
    LET r == target[w] IN
    /\ step[w] = "checked"
    /\ PeriodGuard => fits[w]
    /\ IdentityGuard => state[r] = "none"
    /\ state' = [state EXCEPT ![r] = "reserved"]
    /\ callsReserved' = callsReserved + 1
    /\ moneyReserved' = moneyReserved + Price
    /\ step' = [step EXCEPT ![w] = "holding"]
    /\ fits' = [v \in Workers |-> FALSE]
    /\ UNCHANGED <<callsStarted, moneySettled, moneyReleased, target, answer, providerVars, crashes>>

LoseTheReservation(w) ==
    /\ step[w] = "checked"
    /\ ~fits[w] \/ state[target[w]] # "none"
    /\ Idle(w)
    /\ UNCHANGED <<state, periodVars, providerVars, crashes>>

Resume(w, r) ==
    /\ step[w] = "idle"
    /\ state[r] = "reserved"
    /\ step' = [step EXCEPT ![w] = "holding"]
    /\ target' = [target EXCEPT ![w] = r]
    /\ UNCHANGED <<state, periodVars, fits, answer, providerVars, crashes>>

Start(w) ==
    LET r == target[w] IN
    /\ step[w] = "holding"
    /\ StartGuard => state[r] = "reserved"
    /\ state' = [state EXCEPT ![r] = "provider_call_started"]
    /\ callsReserved' = callsReserved - 1
    /\ callsStarted' = callsStarted + 1
    /\ fits' = [v \in Workers |-> FALSE]
    /\ step' = [step EXCEPT ![w] = "started"]
    /\ UNCHANGED <<moneyReserved, moneySettled, moneyReleased, target, answer, providerVars, crashes>>

Release(w) ==
    LET r == target[w] IN
    /\ step[w] = "holding"
    /\ state[r] = "reserved"
    /\ state' = [state EXCEPT ![r] = "released"]
    /\ callsReserved' = callsReserved - 1
    /\ moneyReserved' = moneyReserved - Price
    /\ moneyReleased' = moneyReleased + Price
    /\ Idle(w)
    /\ UNCHANGED <<callsStarted, moneySettled, providerVars, crashes>>

LoseTheHold(w) ==
    /\ step[w] = "holding"
    /\ state[target[w]] # "reserved"
    /\ Idle(w)
    /\ UNCHANGED <<state, periodVars, providerVars, crashes>>

Call(w, charged, a) ==
    LET r == target[w] IN
    /\ step[w] = "started"
    /\ a = "accepted" => charged
    /\ a = "not_charged" => ~charged
    /\ calls' = [calls EXCEPT ![r] = @ + 1]
    /\ outcome' = [outcome EXCEPT ![r] = IF charged THEN "charged" ELSE "refused"]
    /\ \E c \in (IF charged THEN 0..(IF MaxPriceGuard THEN Price ELSE Price + 1) ELSE {0}) :
           cost' = [cost EXCEPT ![r] = @ + c]
    /\ answer' = [answer EXCEPT ![w] = a]
    /\ step' = [step EXCEPT ![w] = "answered"]
    /\ UNCHANGED <<state, periodVars, target, fits, crashes>>

FreesMoney(next) == next = "not_charged" \/ (next = "ambiguous" /\ ~AmbiguousGuard)

Record(w) ==
    LET r == target[w]
        next == answer[w]
    IN
    /\ step[w] = "answered"
    /\ IF state[r] = "provider_call_started"
       THEN /\ state' = [state EXCEPT ![r] = next]
            /\ callsStarted' = IF next = "not_charged" /\ ~CallCountGuard THEN callsStarted - 1 ELSE callsStarted
            /\ moneyReserved' = IF FreesMoney(next) THEN moneyReserved - Price ELSE moneyReserved
            /\ moneyReleased' = IF FreesMoney(next) THEN moneyReleased + Price ELSE moneyReleased
       ELSE UNCHANGED <<state, callsStarted, moneyReserved, moneyReleased>>
    /\ step' = [step EXCEPT ![w] = "idle"]
    /\ target' = [target EXCEPT ![w] = CHOOSE x \in Reservations : TRUE]
    /\ answer' = [answer EXCEPT ![w] = "none"]
    /\ fits' = [v \in Workers |-> FALSE]
    /\ UNCHANGED <<callsReserved, moneySettled, providerVars, crashes>>

Settle(r) ==
    /\ outcome[r] = "charged"
    /\ state[r] \in {"provider_call_started", "accepted", "ambiguous"}
    /\ state' = [state EXCEPT ![r] = "settled"]
    /\ moneyReserved' = moneyReserved - Price
    /\ moneySettled' = moneySettled + cost[r]
    /\ moneyReleased' = moneyReleased + (IF cost[r] < Price THEN Price - cost[r] ELSE 0)
    /\ fits' = [v \in Workers |-> FALSE]
    /\ UNCHANGED <<callsReserved, callsStarted, step, target, answer, providerVars, crashes>>

Crash(w) ==
    /\ step[w] # "idle"
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ Idle(w)
    /\ UNCHANGED <<state, periodVars, providerVars>>

Advance(w) ==
    \/ Reserve(w)
    \/ LoseTheReservation(w)
    \/ Start(w)
    \/ LoseTheHold(w)
    \/ \E charged \in BOOLEAN, a \in Answers \ {"none"} : Call(w, charged, a)
    \/ Record(w)

Next ==
    \/ \E w \in Workers, r \in Reservations : Check(w, r) \/ Resume(w, r)
    \/ \E w \in Workers : Advance(w) \/ Release(w) \/ Crash(w)
    \/ \E r \in Reservations : Settle(r)

Spec == Init /\ [][Next]_vars

FairSpec ==
    /\ Spec
    /\ \A w \in Workers : WF_vars(Advance(w))
    /\ \A r \in Reservations : SF_vars(\E w \in Workers : Resume(w, r))

Symmetry == Permutations(Workers)

TypeOK ==
    /\ state \in [Reservations -> ReservationStates]
    /\ step \in [Workers -> Steps]
    /\ answer \in [Workers -> Answers]
    /\ outcome \in [Reservations -> Outcomes]
    /\ {callsReserved, callsStarted, moneyReserved, moneySettled, moneyReleased} \subseteq Nat

CallsStayWithinTheLimit == Sum(calls, Reservations) <= CallLimit
ChargesStayWithinTheBudget == Sum(cost, Reservations) <= MoneyLimit
EachReservationCallsOnce == \A r \in Reservations : calls[r] <= 1
NoCallWithoutAStartedReservation == \A r \in Reservations : calls[r] > 0 => state[r] \in StartedStates
TotalsMatchTheReservations ==
    /\ callsReserved = Cardinality(InStates({"reserved"}))
    /\ callsStarted = Cardinality(InStates(StartedStates))
    /\ moneyReserved = Price * Cardinality(InStates(HoldingStates))

StartedCallsAreNeverGivenBack == [][callsStarted' >= callsStarted]_vars
TransitionsFollowTheTable ==
    [][\A r \in Reservations :
        state'[r] # state[r] /\ state[r] # "none" => <<state[r], state'[r]>> \in ReservationTransitions]_vars

EveryReservationLeavesReserved == \A r \in Reservations : state[r] = "reserved" ~> state[r] # "reserved"

NeverCrashedAfterTheStart ==
    ~\E r \in Reservations : state[r] = "provider_call_started" /\ \A w \in Workers : step[w] = "idle"
NeverOutOfCalls == callsReserved + callsStarted < CallLimit
NeverOutOfMoney == moneyReserved + moneySettled + Price <= MoneyLimit
NeverLostTheRace == ~\E w \in Workers : step[w] = "checked" /\ ~fits[w]
NeverResumed == ~(crashes > 0 /\ \E w \in Workers : step[w] = "holding")
NeverSettledAnAmbiguousCall ==
    [][~\E r \in Reservations : state[r] = "ambiguous" /\ state'[r] = "settled"]_vars
=============================================================================
