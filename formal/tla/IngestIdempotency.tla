---- MODULE IngestIdempotency ----
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Requests,
    Attempts,
    RuleCopies,
    MaxFaults,
    MaxTrims,
    MaxReplays,
    Poisoned,
    Permanent,
    CompletionLedger,
    ResolutionHorizon,
    ConditionalMarks,
    CheckpointAfterDurable,
    ArchiveBeforeTrim,
    AttemptBudget,
    KeyOrdering,
    DeterministicIngressId,
    MaxStops,
    DropKeepsLedger,
    FailedReadRetries,
    StopSparesEarlier

SequenceTruthTable ==
    { <<"none", "none", "first">>,
      <<"after", "next", "contiguous">>,
      <<"after", "skip", "gap">>,
      <<"after", "same", "regression">>,
      <<"after", "back", "regression">>,
      <<"same", "same", "duplicate">>,
      <<"same", "next", "late">>,
      <<"same", "skip", "late">>,
      <<"same", "back", "late">>,
      <<"before", "next", "late">>,
      <<"before", "skip", "late">>,
      <<"before", "same", "late">>,
      <<"before", "back", "late">> }

Components == {"c1", "c2"}
Observations == {"o1", "o2", "o3"}
Component == [o1 |-> "c1", o2 |-> "c1", o3 |-> "c2"]
ObservedAt == [o1 |-> 1, o2 |-> 2, o3 |-> 1]
SequenceOf == [o1 |-> 1, o2 |-> 2, o3 |-> 1]
Body == [rA |-> {"o2", "o3"}, rB |-> {"o1"}]
FirstReceivedAt == [rA |-> 2, rB |-> 1]
MaxCopies == [rA |-> RuleCopies, rB |-> 1]
Redeployed == "c1"
RedeployAt == 2
StopInstant == 2

Keys == {"k1"}
Key == [rA |-> "k1", rB |-> "k1"]
RecordActions == {"done", "retry", "dead_letter"}

Slots == UNION {{r} \X (1..MaxCopies[r]) : r \in Requests}
Ingresses == Slots
IngressOf(s) == IF DeterministicIngressId THEN <<s[1], 1>> ELSE s
KeyOf(s) == Key[s[1]]
NoSlot == <<"none", 0>>
NoPair == <<0, 0>>
Pair(o) == <<ObservedAt[o], SequenceOf[o]>>
ReceivedAt(i) == FirstReceivedAt[i[1]] + i[2] - 1
SequenceEvents == {row[3] : row \in SequenceTruthTable}
PhaseStates == {"idle", "resolving", "written", "durable"}
Sources == {"none", "stream", "queue"}
DeploymentStates == {"d1Open", "d1Ended", "d2Open"}
MaxLog == Cardinality(Slots) * (1 + MaxStops) + MaxTrims + MaxReplays

ASSUME
    /\ Requests \subseteq {"rA", "rB"}
    /\ Requests # {}
    /\ Poisoned \subseteq Requests
    /\ Permanent \subseteq Requests
    /\ Attempts \in Nat \ {0}
    /\ RuleCopies \in Nat \ {0}
    /\ MaxFaults \in Nat
    /\ MaxTrims \in Nat
    /\ MaxReplays \in Nat
    /\ MaxStops \in 0..1
    /\ {CompletionLedger, ResolutionHorizon, ConditionalMarks, CheckpointAfterDurable,
        ArchiveBeforeTrim, AttemptBudget, KeyOrdering, DeterministicIngressId,
        DropKeepsLedger, FailedReadRetries, StopSparesEarlier} \subseteq BOOLEAN
    /\ \A r \in Requests : \A p, q \in Body[r] : Component[p] = Component[q] => p = q

LexLess(a, b) == a[1] < b[1] \/ (a[1] = b[1] /\ a[2] < b[2])
Larger(a, b) == IF a < b THEN b ELSE a
Min(a, b) == IF a < b THEN a ELSE b

TimeRelation(previous, p) ==
    IF previous = NoPair THEN "none"
    ELSE IF p[1] > previous[1] THEN "after"
    ELSE IF p[1] = previous[1] THEN "same"
    ELSE "before"

SequenceRelation(previous, p) ==
    IF previous = NoPair THEN "none"
    ELSE IF p[2] = previous[2] + 1 THEN "next"
    ELSE IF p[2] > previous[2] + 1 THEN "skip"
    ELSE IF p[2] = previous[2] THEN "same"
    ELSE "back"

Classify(previous, p) ==
    (CHOOSE row \in SequenceTruthTable :
        /\ row[1] = TimeRelation(previous, p)
        /\ row[2] = SequenceRelation(previous, p))[3]

ASSUME
    /\ \A a, b \in SequenceTruthTable : (a[1] = b[1] /\ a[2] = b[2]) => a = b
    /\ \A previous \in {NoPair} \cup ((1..4) \X (1..4)), p \in (1..4) \X (1..4) :
        \E row \in SequenceTruthTable :
            row[1] = TimeRelation(previous, p) /\ row[2] = SequenceRelation(previous, p)

Raise(mark, value) == IF ConditionalMarks THEN Larger(mark, value) ELSE value
RaisePair(mark, value) ==
    IF ConditionalMarks THEN (IF LexLess(mark, value) THEN value ELSE mark) ELSE value

Resolve(o, d) ==
    IF Component[o] # Redeployed THEN "d3"
    ELSE IF ObservedAt[o] < RedeployAt THEN "d1"
    ELSE CASE d = "d1Open" -> "d1"
           [] d = "d1Ended" -> "none"
           [] d = "d2Open" -> "d2"

VARIABLES
    log,
    trimmed,
    archive,
    trims,
    cursor,
    queues,
    attempts,
    snapshot,
    pc,
    cslot,
    csrc,
    creprocess,
    coutcome,
    cquar,
    cevents,
    dead,
    replays,
    restores,
    influx,
    quarantineRows,
    fencedRows,
    componentObserved,
    deviceReceived,
    connectorFenced,
    horizon,
    completed,
    integrationStatus,
    deployment,
    faults,
    stoppedAt,
    stops,
    dropped

stream == <<log, trimmed, archive, trims>>
position == <<cursor, queues, attempts>>
current == <<pc, cslot, csrc, creprocess, coutcome, cquar, cevents>>
outcomes == <<dead, replays>>
marks == <<componentObserved, deviceReceived, connectorFenced, horizon>>
durable == <<influx, quarantineRows, fencedRows, marks>>
billing == <<stoppedAt, stops, dropped>>
world == <<integrationStatus, deployment, faults, billing>>
vars == <<stream, position, snapshot, current, outcomes, restores, durable, completed, world>>

SeqRange(q) == {q[i] : i \in 1..Len(q)}
QueuedSlots(qs) == UNION {SeqRange(qs[k]) : k \in Keys}
InFlight(s) == pc # "idle" /\ cslot = s
Settled(s) == IngressOf(s) \in completed \/ s \in dead
Logged(s) == s \in SeqRange(log)
Queues == [Keys -> Seq(Slots)]
Budgets == [Keys -> 0..Attempts]

TypeOK ==
    /\ log \in Seq(Slots)
    /\ Len(log) <= MaxLog
    /\ trimmed \in 0..Len(log)
    /\ archive \subseteq Slots
    /\ trims \in 0..MaxTrims
    /\ cursor \in 0..Len(log)
    /\ queues \in Queues
    /\ attempts \in Budgets
    /\ snapshot \in [cursor : 0..MaxLog, queues : Queues, attempts : Budgets]
    /\ pc \in PhaseStates
    /\ cslot \in Slots \cup {NoSlot}
    /\ csrc \in Sources
    /\ creprocess \in BOOLEAN
    /\ coutcome \in {"none", "trusted", "fenced"}
    /\ cquar \subseteq Observations
    /\ cevents \subseteq SequenceEvents
    /\ dead \subseteq Slots
    /\ replays \in 0..MaxReplays
    /\ restores \in 0..MaxFaults
    /\ influx \in [Observations -> SUBSET {"d1", "d2", "d3"}]
    /\ quarantineRows \subseteq Ingresses \X Observations
    /\ fencedRows \subseteq Ingresses
    /\ componentObserved \in [Components -> {NoPair} \cup {Pair(o) : o \in Observations}]
    /\ deviceReceived \in Nat
    /\ connectorFenced \in Nat
    /\ horizon \in Nat
    /\ completed \subseteq Ingresses
    /\ integrationStatus \in {"active", "decommissioned"}
    /\ deployment \in DeploymentStates
    /\ faults \in 0..MaxFaults
    /\ stoppedAt \in {0, StopInstant}
    /\ stops \in 0..MaxStops
    /\ dropped \subseteq Slots

Init ==
    /\ log = <<>>
    /\ trimmed = 0
    /\ archive = {}
    /\ trims = 0
    /\ cursor = 0
    /\ queues = [k \in Keys |-> <<>>]
    /\ attempts = [k \in Keys |-> 0]
    /\ snapshot = [cursor |-> 0, queues |-> [k \in Keys |-> <<>>], attempts |-> [k \in Keys |-> 0]]
    /\ pc = "idle"
    /\ cslot = NoSlot
    /\ csrc = "none"
    /\ creprocess = FALSE
    /\ coutcome = "none"
    /\ cquar = {}
    /\ cevents = {}
    /\ dead = {}
    /\ replays = 0
    /\ restores = 0
    /\ influx = [o \in Observations |-> {}]
    /\ quarantineRows = {}
    /\ fencedRows = {}
    /\ componentObserved = [c \in Components |-> NoPair]
    /\ deviceReceived = 0
    /\ connectorFenced = 0
    /\ horizon = 0
    /\ completed = {}
    /\ integrationStatus = "active"
    /\ deployment = "d1Open"
    /\ faults = 0
    /\ stoppedAt = 0
    /\ stops = 0
    /\ dropped = {}

Fault == faults < MaxFaults /\ faults' = faults + 1

ClearCurrent ==
    /\ pc' = "idle"
    /\ cslot' = NoSlot
    /\ csrc' = "none"
    /\ creprocess' = FALSE
    /\ coutcome' = "none"
    /\ cquar' = {}
    /\ cevents' = {}

Publish(s) ==
    /\ ~Logged(s)
    /\ s[2] = 1 \/ Logged(<<s[1], s[2] - 1>>)
    /\ log' = Append(log, s)
    /\ UNCHANGED <<trimmed, archive, trims, position, snapshot, current, outcomes, restores,
                   durable, completed, world>>

ArchiveCopy(s) ==
    /\ s \notin archive
    /\ \E i \in 1..Len(log) : log[i] = s /\ i > trimmed
    /\ archive' = archive \cup {s}
    /\ UNCHANGED <<log, trimmed, trims, position, snapshot, current, outcomes, restores,
                   durable, completed, world>>

Trim ==
    /\ trims < MaxTrims
    /\ trimmed < Len(log)
    /\ ArchiveBeforeTrim => log[trimmed + 1] \in archive
    /\ trimmed' = trimmed + 1
    /\ trims' = trims + 1
    /\ UNCHANGED <<log, archive, position, snapshot, current, outcomes, restores, durable,
                   completed, world>>

ReplayTrimmed(s) ==
    /\ s \in archive
    /\ \A i \in 1..Len(log) : log[i] = s => i <= trimmed
    /\ ~Settled(s)
    /\ s \notin QueuedSlots(queues)
    /\ ~InFlight(s)
    /\ Len(log) < MaxLog
    /\ log' = Append(log, s)
    /\ UNCHANGED <<trimmed, archive, trims, position, snapshot, current, outcomes, restores,
                   durable, completed, world>>

ReplayDead(s) ==
    /\ s \in dead
    /\ replays < MaxReplays
    /\ Len(log) < MaxLog
    /\ log' = Append(log, s)
    /\ replays' = replays + 1
    /\ UNCHANGED <<trimmed, archive, trims, position, snapshot, current, dead,
                   restores, durable, completed, world>>

AdvancedHorizon(i) ==
    IF ResolutionHorizon /\ Redeployed \in {Component[o] : o \in Body[i[1]]}
    THEN Raise(horizon,
               ObservedAt[CHOOSE o \in Body[i[1]] : Component[o] = Redeployed])
    ELSE horizon

Leave(s, src) ==
    /\ queues' = IF src = "queue" THEN [queues EXCEPT ![KeyOf(s)] = Tail(@)] ELSE queues
    /\ attempts' = IF src = "queue" THEN [attempts EXCEPT ![KeyOf(s)] = 0] ELSE attempts
    /\ ClearCurrent

DeadLetter(s, src) ==
    /\ dead' = dead \cup {s}
    /\ Leave(s, src)
    /\ UNCHANGED replays

Retry(s, src, consume) ==
    LET k == KeyOf(s)
        headed == src = "queue" \/ queues[k] = <<>>
        base == IF src = "queue" THEN attempts[k] ELSE 0
        used == IF consume THEN base + 1 ELSE base
    IN IF headed /\ consume /\ used >= Attempts /\ AttemptBudget
       THEN DeadLetter(s, src)
       ELSE /\ queues' = IF src = "queue" THEN queues ELSE [queues EXCEPT ![k] = Append(@, s)]
            /\ attempts' = IF headed THEN [attempts EXCEPT ![k] = Min(used, Attempts)] ELSE attempts
            /\ ClearCurrent
            /\ UNCHANGED outcomes

Stopped(s) == stoppedAt # 0 /\ (StopSparesEarlier => ReceivedAt(s) >= stoppedAt)

Drop(s, src) ==
    /\ dropped' = dropped \cup {s}
    /\ completed' = IF DropKeepsLedger THEN completed ELSE completed \cup {IngressOf(s)}
    /\ Leave(s, src)
    /\ UNCHANGED outcomes

Begin(s, src) ==
    LET i == IngressOf(s)
        reprocess == i \in completed
        Take(state, outcome) ==
            /\ pc' = state
            /\ cslot' = s
            /\ csrc' = src
            /\ creprocess' = reprocess
            /\ coutcome' = outcome
            /\ cquar' = {}
            /\ cevents' = {}
    IN \/ /\ s[1] \in Permanent
          /\ DeadLetter(s, src)
          /\ UNCHANGED <<horizon, faults, completed, dropped>>
       \/ /\ s[1] \in Poisoned \ Permanent
          /\ Retry(s, src, TRUE)
          /\ UNCHANGED <<horizon, faults, completed, dropped>>
       \/ /\ s[1] \notin Poisoned \cup Permanent
          /\ \/ /\ CompletionLedger /\ reprocess
                /\ Take("durable", "none")
                /\ UNCHANGED horizon
             \/ /\ ~(CompletionLedger /\ reprocess)
                /\ integrationStatus = "active"
                /\ ~Stopped(s)
                /\ Take("resolving", "trusted")
                /\ horizon' = AdvancedHorizon(i)
             \/ /\ ~(CompletionLedger /\ reprocess)
                /\ integrationStatus = "decommissioned"
                /\ Take("written", "fenced")
                /\ UNCHANGED horizon
          /\ UNCHANGED <<queues, attempts, outcomes, faults, completed, dropped>>
       \/ /\ s[1] \notin Poisoned \cup Permanent
          /\ ~(CompletionLedger /\ reprocess)
          /\ integrationStatus = "active"
          /\ \/ Stopped(s) /\ UNCHANGED faults
             \/ ~FailedReadRetries /\ Fault
          /\ Drop(s, src)
          /\ UNCHANGED horizon
       \/ /\ s[1] \notin Poisoned \cup Permanent
          /\ \/ Fault /\ Retry(s, src, FALSE)
             \/ Fault /\ Retry(s, src, TRUE)
          /\ UNCHANGED <<horizon, completed, dropped>>

Read ==
    /\ pc = "idle"
    /\ cursor < Len(log)
    /\ cursor >= trimmed
    /\ LET s == log[cursor + 1] IN
       /\ cursor' = cursor + 1
       /\ IF KeyOrdering /\ queues[KeyOf(s)] # <<>>
          THEN /\ queues' = [queues EXCEPT ![KeyOf(s)] = Append(@, s)]
               /\ UNCHANGED <<attempts, current, outcomes, horizon, faults, completed, dropped>>
          ELSE Begin(s, "stream")
    /\ UNCHANGED <<stream, snapshot, restores, influx, quarantineRows, fencedRows,
                   componentObserved, deviceReceived, connectorFenced, integrationStatus,
                   deployment, stoppedAt, stops>>

SkipTrimmed ==
    /\ pc = "idle"
    /\ cursor < trimmed
    /\ cursor' = trimmed
    /\ UNCHANGED <<stream, queues, attempts, snapshot, current, outcomes, restores, durable,
                   completed, world>>

RetryDue ==
    /\ pc = "idle"
    /\ \E k \in Keys :
        /\ queues[k] # <<>>
        /\ Begin(Head(queues[k]), "queue")
    /\ UNCHANGED <<stream, cursor, snapshot, restores, influx, quarantineRows, fencedRows,
                   componentObserved, deviceReceived, connectorFenced, integrationStatus,
                   deployment, stoppedAt, stops>>

Written(value, part) ==
    [o \in Observations |-> IF o \in part THEN influx[o] \cup {value[o]} ELSE influx[o]]

Pipeline ==
    /\ pc = "resolving"
    /\ LET value == [o \in Body[cslot[1]] |-> Resolve(o, deployment)]
           resolved == {o \in Body[cslot[1]] : value[o] # "none"}
       IN \/ /\ influx' = Written(value, resolved)
             /\ cquar' = Body[cslot[1]] \ resolved
             /\ pc' = "written"
             /\ UNCHANGED <<cslot, csrc, creprocess, coutcome, cevents, queues, attempts,
                            outcomes, faults>>
          \/ /\ Fault
             /\ Retry(cslot, csrc, TRUE)
             /\ UNCHANGED influx
    /\ UNCHANGED <<stream, cursor, snapshot, restores, quarantineRows, fencedRows, marks,
                   completed, integrationStatus, deployment, billing>>

Persist ==
    /\ pc = "written"
    /\ LET i == IngressOf(cslot)
           accepted == Body[cslot[1]] \ cquar
           touched == {Component[o] : o \in accepted}
           pairOf(c) == Pair(CHOOSE o \in accepted : Component[o] = c)
       IN \/ /\ IF coutcome = "trusted"
                THEN /\ quarantineRows' = quarantineRows \cup {<<i, o>> : o \in cquar}
                     /\ componentObserved' =
                            [c \in Components |->
                                IF c \in touched
                                THEN RaisePair(componentObserved[c], pairOf(c))
                                ELSE componentObserved[c]]
                     /\ deviceReceived' = Raise(deviceReceived, ReceivedAt(i))
                     /\ cevents' = {Classify(componentObserved[Component[o]], Pair(o)) :
                                       o \in accepted}
                     /\ UNCHANGED <<fencedRows, connectorFenced>>
                ELSE /\ fencedRows' = fencedRows \cup {i}
                     /\ connectorFenced' = Raise(connectorFenced, ReceivedAt(i))
                     /\ UNCHANGED <<quarantineRows, componentObserved, deviceReceived,
                                    cevents>>
             /\ completed' = completed \cup {i}
             /\ pc' = "durable"
             /\ UNCHANGED <<cslot, csrc, creprocess, coutcome, cquar, queues, attempts,
                            outcomes, faults>>
          \/ /\ \/ /\ coutcome = "trusted"
                   /\ \E rows \in SUBSET {<<i, o>> : o \in cquar} :
                        quarantineRows' = quarantineRows \cup rows
                   /\ UNCHANGED fencedRows
                \/ /\ coutcome = "fenced"
                   /\ fencedRows' \in {fencedRows, fencedRows \cup {i}}
                   /\ UNCHANGED quarantineRows
             /\ Fault
             /\ Retry(cslot, csrc, TRUE)
             /\ UNCHANGED <<componentObserved, deviceReceived, connectorFenced, completed>>
    /\ UNCHANGED <<stream, cursor, snapshot, restores, influx, horizon, integrationStatus,
                   deployment, billing>>

Finish ==
    /\ pc = "durable"
    /\ queues' = IF csrc = "queue" THEN [queues EXCEPT ![KeyOf(cslot)] = Tail(@)] ELSE queues
    /\ attempts' = IF csrc = "queue" THEN [attempts EXCEPT ![KeyOf(cslot)] = 0] ELSE attempts
    /\ ClearCurrent
    /\ UNCHANGED <<stream, cursor, snapshot, dead, replays, restores, durable, completed, world>>

Checkpoint ==
    /\ CheckpointAfterDurable => ~(pc \in {"resolving", "written"} /\ csrc = "stream")
    /\ snapshot' = [cursor |-> cursor, queues |-> queues, attempts |-> attempts]
    /\ snapshot' # snapshot
    /\ UNCHANGED <<stream, position, current, outcomes, restores, durable, completed, world>>

Crash ==
    /\ pc # "idle" \/ [cursor |-> cursor, queues |-> queues, attempts |-> attempts] # snapshot
    /\ Fault
    /\ cursor' = snapshot.cursor
    /\ queues' = snapshot.queues
    /\ attempts' = snapshot.attempts
    /\ restores' = IF snapshot.cursor > 0 \/ QueuedSlots(snapshot.queues) # {}
                   THEN restores + 1
                   ELSE restores
    /\ ClearCurrent
    /\ UNCHANGED <<stream, snapshot, outcomes, durable, completed, integrationStatus,
                   deployment, billing>>

Decommission ==
    /\ integrationStatus = "active"
    /\ integrationStatus' = "decommissioned"
    /\ UNCHANGED <<stream, position, snapshot, current, outcomes, restores, durable, completed,
                   deployment, faults, billing>>

EndDeployment ==
    /\ deployment = "d1Open"
    /\ ~ResolutionHorizon \/ horizon < RedeployAt
    /\ deployment' = "d1Ended"
    /\ UNCHANGED <<stream, position, snapshot, current, outcomes, restores, durable, completed,
                   integrationStatus, faults, billing>>

StartDeployment ==
    /\ deployment = "d1Ended"
    /\ deployment' = "d2Open"
    /\ UNCHANGED <<stream, position, snapshot, current, outcomes, restores, durable, completed,
                   integrationStatus, faults, billing>>

Stop ==
    /\ stoppedAt = 0
    /\ stops < MaxStops
    /\ stoppedAt' = StopInstant
    /\ stops' = stops + 1
    /\ UNCHANGED <<stream, position, snapshot, current, outcomes, restores, durable, completed,
                   integrationStatus, deployment, faults, dropped>>

Return ==
    /\ stoppedAt # 0
    /\ stoppedAt' = 0
    /\ UNCHANGED <<stream, position, snapshot, current, outcomes, restores, durable, completed,
                   integrationStatus, deployment, faults, stops, dropped>>

ReplayDropped(s) ==
    /\ s \in dropped \cap archive
    /\ stoppedAt = 0
    /\ ~Settled(s)
    /\ s \notin QueuedSlots(queues)
    /\ ~InFlight(s)
    /\ \A i \in (cursor + 1)..Len(log) : log[i] # s
    /\ Len(log) < MaxLog
    /\ log' = Append(log, s)
    /\ UNCHANGED <<trimmed, archive, trims, position, snapshot, current, outcomes, restores,
                   durable, completed, world>>

Quiescent ==
    /\ pc = "idle"
    /\ cursor = Len(log)
    /\ \A k \in Keys : queues[k] = <<>>
    /\ UNCHANGED vars

Process == Read \/ SkipTrimmed \/ RetryDue \/ Pipeline \/ Persist \/ Finish

Next ==
    \/ \E s \in Slots :
        Publish(s) \/ ArchiveCopy(s) \/ ReplayTrimmed(s) \/ ReplayDead(s) \/ ReplayDropped(s)
    \/ Trim
    \/ Process
    \/ Checkpoint
    \/ Crash
    \/ Decommission
    \/ EndDeployment
    \/ StartDeployment
    \/ Stop
    \/ Return
    \/ Quiescent

Fairness ==
    /\ WF_vars(Process)
    /\ \A s \in Slots : WF_vars(ReplayTrimmed(s))

Spec == Init /\ [][Next]_vars /\ Fairness

SuspensionFairness ==
    /\ WF_vars(Return)
    /\ \A s \in Slots : WF_vars(ArchiveCopy(s)) /\ WF_vars(ReplayDropped(s))

SuspensionSpec == Spec /\ SuspensionFairness

AtMostOnceEffect == \A o \in Observations : Cardinality(influx[o]) <= 1

SingleIngressPerPublish == \A i, j \in completed : i[1] = j[1] => i = j

MonotoneIngestState ==
    [][/\ \A c \in Components : ~LexLess(componentObserved'[c], componentObserved[c])
       /\ horizon <= horizon'
       /\ deviceReceived <= deviceReceived'
       /\ connectorFenced <= connectorFenced']_vars

PhaseStep == pc' # pc

ReplayNoop ==
    [][(PhaseStep /\ (creprocess \/ creprocess')) => UNCHANGED durable]_vars

MarkStep == pc = "written" /\ pc' = "durable" /\ coutcome = "trusted"

OlderObservation(c) ==
    \E o \in Body[cslot[1]] \ cquar :
        Component[o] = c /\ ~LexLess(componentObserved[c], Pair(o))

OlderReceipt == ReceivedAt(IngressOf(cslot)) <= deviceReceived

OutOfOrderNoRegression ==
    [][/\ \A c \in Components : (MarkStep /\ OlderObservation(c)) => UNCHANGED componentObserved[c]
       /\ (MarkStep /\ OlderReceipt) => UNCHANGED deviceReceived]_vars

NoCheckpointBeforeDurable ==
    [][snapshot' # snapshot =>
        \A i \in 1..snapshot'.cursor :
            LET s == log[i] IN
            \/ i <= trimmed /\ s \in archive
            \/ Settled(s)
            \/ s \in QueuedSlots(snapshot'.queues)
            \/ s \in dropped /\ ~InFlight(s)
            \/ pc = "durable" /\ cslot = s]_vars

HasEffect(i) ==
    \/ i \in fencedRows
    \/ \A o \in Body[i[1]] : influx[o] # {} \/ <<i, o>> \in quarantineRows

CompletedHasEffect == \A i \in completed : HasEffect(i)

NewlyDropped == dropped' \ dropped

DropNeedsStop == [][NewlyDropped # {} => stoppedAt # 0]_vars

DropSparesEarlier ==
    [][stoppedAt # 0 => \A s \in NewlyDropped : ReceivedAt(s) >= stoppedAt]_vars

DropLeavesNoTrace == [][NewlyDropped # {} => UNCHANGED <<durable, completed, outcomes>>]_vars

NoSilentTrim ==
    \A i \in 1..trimmed :
        LET s == log[i] IN
        s \in archive \/ Settled(s) \/ s \in QueuedSlots(queues) \/ InFlight(s)

PerKeyOrder ==
    /\ (pc # "idle" /\ csrc = "stream") => queues[KeyOf(cslot)] = <<>>
    /\ (pc # "idle" /\ csrc = "queue") => cslot = Head(queues[KeyOf(cslot)])

NoAcceptAfterDecommission ==
    [][\A s \in Slots :
        (~Logged(s) /\ s \in SeqRange(log')) => integrationStatus # "decommissioned"]_vars

NoWriteAfterDecommission ==
    [][(influx' # influx) => integrationStatus # "decommissioned"]_vars

EveryAppendedRecordSettles == \A s \in Slots : Logged(s) ~> Settled(s)

PoisonLeavesTheQueue ==
    \A s \in Slots :
        (s[1] \in Poisoned /\ s \in QueuedSlots(queues)) ~> s \notin QueuedSlots(queues)

DroppedReadingReturns ==
    \A s \in Slots :
        s \in dropped ~> s \in dead \/ (IngressOf(s) \in completed /\ HasEffect(IngressOf(s)))

NeverAppended == log = <<>>
NeverTrimmed == trimmed = 0
NeverDeadLettered == dead = {}
NeverRetried == \A k \in Keys : queues[k] = <<>>
NeverRateLimited == \A k \in Keys : queues[k] = <<>> \/ attempts[k] > 0
NeverQueuedBehind == \A k \in Keys : Len(queues[k]) < 2
NeverRestored == restores = 0
NeverReprocessed == ~creprocess
NeverDeadReplayed == replays = 0
NeverFenced == fencedRows = {}
NeverQuarantined == quarantineRows = {}
NeverLate == "late" \notin cevents
NeverDuplicated == \A s \in Slots : s[2] > 1 => ~Logged(s)
NeverRedeployedWrite == "d2" \notin influx["o2"]

NeverDropped == dropped = {}
NeverAcceptedAfterDrop == \A s \in dropped : IngressOf(s) \notin completed
NeverAcceptedWhileStopped == ~(stoppedAt # 0 /\ pc = "resolving")

NeverReplayedAfterTrim ==
    \A s \in Slots :
        ~(s \notin dead /\ \E i, j \in 1..Len(log) : i < j /\ log[i] = s /\ log[j] = s /\ i <= trimmed)
====
