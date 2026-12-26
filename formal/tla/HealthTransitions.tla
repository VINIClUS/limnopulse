---- MODULE HealthTransitions ----
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    WindowSlots,
    FreshSlots,
    EnterRun,
    ExitRun,
    RegainReceipts,
    LagSlots,
    HysteresisGuard,
    RegainGuard,
    ReplayGuard,
    MissingEvidenceGuard,
    ReceiptClockGuard

HealthStates == {"unknown", "healthy", "warning", "degraded", "unreliable", "failed"}
ReachedStates == {"unknown", "healthy", "degraded", "unreliable", "failed"}
SlotKinds == {"none", "good", "bad", "replayed"}
LiveKinds == {"good", "bad"}

TransitionExamples ==
    { <<<<"none", "none", "none", "good", "good", "good", "good">>, TRUE, 0, TRUE, "healthy">>,
      <<<<"none", "none", "none", "none", "good", "good", "good">>, TRUE, 0, TRUE, "healthy">>,
      <<<<"none", "none", "none", "none", "none", "good", "good">>, TRUE, 0, TRUE, "unknown">>,
      <<<<"none", "none", "none", "none", "none", "none", "good">>, TRUE, 0, TRUE, "unknown">>,
      <<<<"good", "good", "good", "good", "bad", "bad", "bad">>, TRUE, 0, TRUE, "unreliable">>,
      <<<<"good", "good", "good", "good", "good", "bad", "bad">>, TRUE, 0, TRUE, "healthy">>,
      <<<<"good", "good", "good", "bad", "good", "bad", "good">>, TRUE, 0, TRUE, "healthy">>,
      <<<<"bad", "bad", "bad", "good", "bad", "good", "good">>, TRUE, 0, TRUE, "unreliable">>,
      <<<<"bad", "bad", "bad", "good", "good", "good", "bad">>, TRUE, 0, TRUE, "healthy">>,
      <<<<"good", "bad", "good", "bad", "good", "bad", "good">>, TRUE, 0, TRUE, "unknown">>,
      <<<<"good", "good", "good", "none", "none", "none", "none">>, TRUE, 0, TRUE, "degraded">>,
      <<<<"good", "good", "good", "good", "none", "none", "none">>, TRUE, 0, TRUE, "healthy">>,
      <<<<"good", "none", "none", "none", "good", "good", "good">>, TRUE, 0, TRUE, "healthy">>,
      <<<<"good", "none", "none", "none", "none", "good", "good">>, TRUE, 0, TRUE, "degraded">>,
      <<<<"bad", "bad", "bad", "none", "none", "none", "none">>, TRUE, 0, TRUE, "unreliable">>,
      <<<<"good", "good", "replayed", "none", "none", "none", "none">>, TRUE, 0, TRUE, "degraded">>,
      <<<<"none", "none", "none", "none", "replayed", "replayed", "replayed">>, TRUE, 0, TRUE, "failed">>,
      <<<<"none", "none", "none", "none", "none", "none", "none">>, TRUE, 0, TRUE, "failed">>,
      <<<<"good", "good", "good", "good", "good", "good", "good">>, FALSE, 0, TRUE, "unknown">>,
      <<<<"bad", "bad", "bad", "bad", "bad", "bad", "bad">>, FALSE, 0, TRUE, "unknown">>,
      <<<<"good", "good", "good", "good", "none", "none", "none">>, FALSE, 0, TRUE, "unknown">>,
      <<<<"good", "good", "good", "none", "none", "none", "none">>, FALSE, 0, TRUE, "degraded">>,
      <<<<"bad", "bad", "bad", "none", "none", "none", "none">>, FALSE, 0, TRUE, "degraded">>,
      <<<<"none", "none", "none", "none", "none", "none", "none">>, FALSE, 0, TRUE, "failed">>,
      <<<<"none", "none", "none", "none", "none", "none", "none">>, FALSE, 0, FALSE, "unknown">>,
      <<<<"none", "none", "none", "none", "none", "none", "none">>, TRUE, 0, FALSE, "unknown">>,
      <<<<"none", "none", "none", "none", "replayed", "replayed", "replayed">>, TRUE, 0, FALSE, "unknown">>,
      <<<<"good", "good", "good", "good", "good", "good", "good">>, TRUE, 4, TRUE, "degraded">>,
      <<<<"bad", "bad", "bad", "bad", "bad", "bad", "bad">>, TRUE, 4, TRUE, "unreliable">>,
      <<<<"good", "good", "good", "good", "good", "good", "good">>, FALSE, 4, TRUE, "degraded">>,
      <<<<"none", "none", "none", "good", "good", "good", "good">>, TRUE, 4, FALSE, "unknown">>,
      <<<<"none", "none", "none", "good", "good", "good", "good">>, TRUE, 4, TRUE, "failed">>,
      <<<<"none", "none", "none", "good", "good", "good", "good">>, FALSE, 4, FALSE, "unknown">> }

VARIABLES
    slots,
    available,
    lag,
    seen,
    state

vars == <<slots, available, lag, seen, state>>

Slots == 1..WindowSlots
Histories == [Slots -> SlotKinds]
Largest(S) == CHOOSE n \in S : \A m \in S : m <= n
Index == [i \in Slots |-> i]

Counted(kind) == kind \in LiveKinds \/ (~ReplayGuard /\ kind = "replayed")
Visible(w, delay) ==
    LET Seen(i) == Counted(w[i]) /\ i + delay <= WindowSlots
    IN SelectSeq(Index, Seen)
Arrival(i, delay) == IF ReceiptClockGuard THEN i ELSE i + delay

RunEnds(q, value, length) ==
    {k \in length..Len(q) : \A j \in (k - length + 1)..k : q[j] = value}

Fold(q, enter, exit) ==
    LET entered == RunEnds(q, "bad", enter)
        cleared == RunEnds(q, "good", exit)
    IN IF entered = {} /\ cleared = {} THEN "undecided"
       ELSE IF cleared = {} THEN "entered"
       ELSE IF entered = {} THEN "clear"
       ELSE IF Largest(entered) > Largest(cleared) THEN "entered" ELSE "clear"

Run(length) == IF HysteresisGuard THEN length ELSE 1

Values(w, delay) ==
    LET visible == Visible(w, delay)
    IN [k \in 1..Len(visible) |-> IF w[visible[k]] = "bad" THEN "bad" ELSE "good"]

Gaps(w, delay) ==
    LET visible == Visible(w, delay)
    IN [k \in 1..(IF visible = <<>> THEN 0 ELSE Len(visible) - 1) |->
            IF visible[k + 1] - visible[k] <= FreshSlots THEN "good" ELSE "bad"]

Silent(w, delay) ==
    LET visible == Visible(w, delay)
    IN WindowSlots - Arrival(visible[Len(visible)], delay) > FreshSlots

Freshness(w, delay) ==
    IF Silent(w, delay) THEN "entered" ELSE Fold(Gaps(w, delay), 1, IF RegainGuard THEN RegainReceipts ELSE 1)

Missing == IF MissingEvidenceGuard THEN "unknown" ELSE "healthy"

Assess(w, stored, delay, reported) ==
    IF Visible(w, delay) = <<>> THEN (IF reported THEN "failed" ELSE Missing)
    ELSE IF ~stored THEN (IF Silent(w, delay) THEN "degraded" ELSE Missing)
    ELSE LET value == Fold(Values(w, delay), Run(EnterRun), Run(ExitRun))
             fresh == Freshness(w, delay)
         IN IF value = "entered" THEN "unreliable"
            ELSE IF fresh = "entered" THEN "degraded"
            ELSE IF value = "undecided" \/ fresh = "undecided" THEN Missing
            ELSE "healthy"

ASSUME
    /\ {WindowSlots, FreshSlots, EnterRun, ExitRun, RegainReceipts, LagSlots} \subseteq Nat \ {0}
    /\ {HysteresisGuard, RegainGuard, ReplayGuard, MissingEvidenceGuard, ReceiptClockGuard} \subseteq BOOLEAN
    /\ FreshSlots < LagSlots
    /\ LagSlots + ExitRun <= WindowSlots
    /\ (HysteresisGuard /\ RegainGuard /\ ReplayGuard /\ MissingEvidenceGuard /\ ReceiptClockGuard) =>
        \A row \in TransitionExamples : Assess(row[1], row[2], row[3], row[4]) = row[5]

Reported(w, delay) == \E i \in Slots : w[i] \in LiveKinds /\ i + delay <= WindowSlots

TypeOK ==
    /\ slots \in Histories
    /\ available \in BOOLEAN
    /\ lag \in {0, LagSlots}
    /\ seen \in BOOLEAN
    /\ state \in ReachedStates

Init ==
    /\ slots = [i \in Slots |-> "none"]
    /\ available = TRUE
    /\ lag \in {0, LagSlots}
    /\ seen = FALSE
    /\ state = Assess(slots, available, lag, seen)

Tick ==
    /\ \E kind \in {"none"} \cup LiveKinds :
        slots' = [i \in Slots |-> IF i = WindowSlots THEN kind ELSE slots[i + 1]]
    /\ seen' = (seen \/ Reported(slots', lag))
    /\ state' = Assess(slots', available, lag, seen')
    /\ UNCHANGED <<available, lag>>

Replay ==
    /\ \E i \in Slots :
        /\ slots[i] = "none"
        /\ slots' = [slots EXCEPT ![i] = "replayed"]
    /\ state' = Assess(slots', available, lag, seen)
    /\ UNCHANGED <<available, lag, seen>>

ToggleStore ==
    /\ available' = ~available
    /\ state' = Assess(slots, available', lag, seen)
    /\ UNCHANGED <<slots, lag, seen>>

Next == Tick \/ Replay \/ ToggleStore

Spec == Init /\ [][Next]_vars /\ WF_vars(Tick)

LiveSlots == {i \in Slots : slots[i] \in LiveKinds /\ i + lag <= WindowSlots}

LivePositions(w) ==
    LET Live(i) == w[i] \in LiveKinds /\ i + lag <= WindowSlots
    IN SelectSeq(Index, Live)

LiveValues(w) ==
    LET found == LivePositions(w)
    IN [k \in 1..Len(found) |-> w[found[k]]]

EndsWithCloseReceipts(p, gaps) ==
    /\ Len(p) > gaps
    /\ WindowSlots - p[Len(p)] <= FreshSlots
    /\ \A k \in (Len(p) - gaps + 1)..Len(p) : p[k] - p[k - 1] <= FreshSlots

EndsWithRun(q, value, length) ==
    Len(q) >= length /\ \A k \in (Len(q) - length + 1)..Len(q) : q[k] = value

MissingEvidenceIsNeverHealthy == (~available \/ LiveSlots = {}) => state # "healthy"

RunlessWindowIsNeverHealthy ==
    RunEnds(LiveValues(slots), "good", ExitRun) = {} => state # "healthy"

HealthyNeedsARecentReceipt ==
    state = "healthy" => \E i \in LiveSlots : WindowSlots - i <= FreshSlots

ReplayIsNeutral ==
    state = Assess([i \in Slots |-> IF slots[i] = "replayed" THEN "none" ELSE slots[i]],
                   available, lag, seen)

EnteringNeedsABadRun ==
    [][(state = "healthy" /\ state' = "unreliable") =>
        EndsWithRun(LiveValues(slots'), "bad", EnterRun)]_vars

LeavingNeedsAGoodRun ==
    [][(state = "unreliable" /\ state' = "healthy") =>
        EndsWithRun(LiveValues(slots'), "good", ExitRun)]_vars

StaleNeedsReceiptsToRecover ==
    [][(state \in {"degraded", "failed"} /\ state' = "healthy") =>
        EndsWithCloseReceipts(LivePositions(slots'), RegainReceipts)]_vars

SteadyReadings(kind) == lag = 0 /\ <>[](slots[WindowSlots] = kind /\ available)

SteadyGoodReadingsBecomeHealthy == SteadyReadings("good") => <>[](state = "healthy")

SteadyBadReadingsBecomeUnreliable == SteadyReadings("bad") => <>[](state = "unreliable")

LastingSilenceIsNeverHealthy ==
    <>[](slots[WindowSlots] \notin LiveKinds) => <>[](state \in {"unknown", "failed"})

NeverHealthy == state # "healthy"
NeverDegraded == state # "degraded"
NeverUnreliable == state # "unreliable"
NeverFailed == state # "failed"
NeverLeavesUnreliable == [][~(state = "unreliable" /\ state' = "healthy")]_vars
====
