---- MODULE IngestIdempotency ----
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Workers,
    Requests,
    MaxReceive,
    FirstRequestClaims,
    CompletionLedger,
    ResolutionHorizon,
    ConditionalMarks,
    DeleteAfterDurable,
    DeadLetterQueue,
    MaxFaults

ReceiptTransitions ==
    { <<"absent", "pending">>,
      <<"pending", "pending">>,
      <<"enqueued", "pending">>,
      <<"pending", "enqueued">> }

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
MaxClaims == [rA |-> FirstRequestClaims, rB |-> 1]
Redeployed == "c1"
RedeployAt == 2

Ingresses == UNION {{r} \X (1..MaxClaims[r]) : r \in Requests}
Slots == Ingresses
NoSlot == <<"none", 0>>
NoPair == <<0, 0>>
Pair(o) == <<ObservedAt[o], SequenceOf[o]>>
ReceivedAt(i) == FirstReceivedAt[i[1]] + i[2] - 1
ReceiptStates == {t[2] : t \in ReceiptTransitions}
SequenceEvents == {row[3] : row \in SequenceTruthTable}
SlotStates == {"unsent", "visible", "inflight", "deleted", "dead"}
WorkerStates == {"idle", "resolving", "written", "deleting"}
DeploymentStates == {"d1Open", "d1Ended", "d2Open"}
WorkerSymmetry == Permutations(Workers)

ASSUME
    /\ Requests \subseteq {"rA", "rB"}
    /\ Requests # {}
    /\ MaxReceive \in Nat \ {0}
    /\ FirstRequestClaims \in Nat \ {0}
    /\ MaxFaults \in Nat
    /\ {CompletionLedger, ResolutionHorizon, ConditionalMarks, DeleteAfterDurable,
        DeadLetterQueue} \subseteq BOOLEAN
    /\ \A r \in Requests : \A p, q \in Body[r] : Component[p] = Component[q] => p = q

LexLess(a, b) == a[1] < b[1] \/ (a[1] = b[1] /\ a[2] < b[2])
Larger(a, b) == IF a < b THEN b ELSE a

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
    receipt,
    client,
    sqs,
    wpc,
    wslot,
    whandle,
    wreprocess,
    woutcome,
    wquar,
    wevents,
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
    faults

http == <<receipt, client>>
worker == <<wpc, wslot, whandle, wreprocess, woutcome, wquar, wevents>>
marks == <<componentObserved, deviceReceived, connectorFenced, horizon>>
durable == <<influx, quarantineRows, fencedRows, marks>>
world == <<integrationStatus, deployment, faults>>
vars == <<http, sqs, worker, durable, completed, world>>

TypeOK ==
    /\ receipt \in [Requests -> [state : {"absent"} \cup ReceiptStates,
                                 gen : 0..FirstRequestClaims, live : BOOLEAN]]
    /\ client \in [Requests -> {"idle", "admitted"}]
    /\ sqs \in [Slots -> [st : SlotStates, rc : 0..MaxReceive]]
    /\ wpc \in [Workers -> WorkerStates]
    /\ wslot \in [Workers -> Slots \cup {NoSlot}]
    /\ whandle \in [Workers -> 0..MaxReceive]
    /\ wreprocess \in [Workers -> BOOLEAN]
    /\ woutcome \in [Workers -> {"none", "trusted", "fenced"}]
    /\ wquar \in [Workers -> SUBSET Observations]
    /\ wevents \in [Workers -> SUBSET SequenceEvents]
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

Init ==
    /\ receipt = [r \in Requests |-> [state |-> "absent", gen |-> 0, live |-> TRUE]]
    /\ client = [r \in Requests |-> "idle"]
    /\ sqs = [s \in Slots |-> [st |-> "unsent", rc |-> 0]]
    /\ wpc = [w \in Workers |-> "idle"]
    /\ wslot = [w \in Workers |-> NoSlot]
    /\ whandle = [w \in Workers |-> 0]
    /\ wreprocess = [w \in Workers |-> FALSE]
    /\ woutcome = [w \in Workers |-> "none"]
    /\ wquar = [w \in Workers |-> {}]
    /\ wevents = [w \in Workers |-> {}]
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

Claimable(r) == receipt[r].state = "absent" \/ ~receipt[r].live

Current(r) == <<r, receipt[r].gen>>

HttpAdmit(r) ==
    /\ client[r] = "idle"
    /\ integrationStatus = "active"
    /\ \/ /\ Claimable(r)
          /\ receipt[r].gen < MaxClaims[r]
          /\ <<receipt[r].state, "pending">> \in ReceiptTransitions
          /\ receipt' = [receipt EXCEPT
                ![r] = [state |-> "pending", gen |-> @.gen + 1, live |-> TRUE]]
       \/ /\ receipt[r].state = "pending"
          /\ receipt[r].live
          /\ sqs[Current(r)].st = "unsent"
          /\ UNCHANGED receipt
    /\ client' = [client EXCEPT ![r] = "admitted"]
    /\ UNCHANGED <<sqs, worker, durable, completed, world>>

MarkEnqueued(r) ==
    IF receipt[r].state = "pending" /\ <<"pending", "enqueued">> \in ReceiptTransitions
    THEN [receipt EXCEPT ![r].state = "enqueued"]
    ELSE receipt

HttpSend(r) ==
    /\ client[r] = "admitted"
    /\ client' = [client EXCEPT ![r] = "idle"]
    /\ \/ /\ sqs' = [sqs EXCEPT ![Current(r)].st = "visible"]
          /\ receipt' \in {MarkEnqueued(r), receipt}
       \/ UNCHANGED <<sqs, receipt>>
    /\ UNCHANGED <<worker, durable, completed, world>>

ReceiptExpires(r) ==
    /\ receipt[r].state # "absent"
    /\ receipt[r].live
    /\ receipt[r].gen < MaxClaims[r]
    /\ receipt' = [receipt EXCEPT ![r].live = FALSE]
    /\ UNCHANGED <<client, sqs, worker, durable, completed, world>>

Working(w) == wslot[w]
Latest(w) == sqs[wslot[w]].rc = whandle[w]
Holds(w, s) == wpc[w] # "idle" /\ wslot[w] = s /\ whandle[w] = sqs[s].rc
Accepted(w) == Body[Working(w)[1]] \ wquar[w]
BodyComponents(i) == {Component[o] : o \in Body[i[1]]}
LatestObserved(i, c) == ObservedAt[CHOOSE o \in Body[i[1]] : Component[o] = c]

AdvancedHorizon(i) ==
    IF ResolutionHorizon /\ Redeployed \in BodyComponents(i)
    THEN Raise(horizon, LatestObserved(i, Redeployed))
    ELSE horizon

Release(w) ==
    /\ wpc' = [wpc EXCEPT ![w] = "idle"]
    /\ wslot' = [wslot EXCEPT ![w] = NoSlot]
    /\ whandle' = [whandle EXCEPT ![w] = 0]
    /\ wreprocess' = [wreprocess EXCEPT ![w] = FALSE]
    /\ woutcome' = [woutcome EXCEPT ![w] = "none"]
    /\ wquar' = [wquar EXCEPT ![w] = {}]
    /\ wevents' = [wevents EXCEPT ![w] = {}]

BackOff(w) ==
    /\ sqs' = IF Latest(w) /\ sqs[wslot[w]].st = "inflight"
              THEN [sqs EXCEPT ![wslot[w]].st = "visible"]
              ELSE sqs
    /\ Release(w)

Receive(w, s) ==
    /\ wpc[w] = "idle"
    /\ sqs[s].st = "visible"
    /\ IF sqs[s].rc = MaxReceive /\ DeadLetterQueue
       THEN /\ sqs' = [sqs EXCEPT ![s].st = "dead"]
            /\ UNCHANGED <<worker, horizon>>
       ELSE LET handle == IF sqs[s].rc = MaxReceive THEN MaxReceive ELSE sqs[s].rc + 1
                i == s
                reprocess == i \in completed
                taken == [sqs EXCEPT ![s].st = "inflight", ![s].rc = handle]
                Take(state, outcome) ==
                    /\ sqs' = taken
                    /\ wpc' = [wpc EXCEPT ![w] = state]
                    /\ wslot' = [wslot EXCEPT ![w] = s]
                    /\ whandle' = [whandle EXCEPT ![w] = handle]
                    /\ wreprocess' = [wreprocess EXCEPT ![w] = reprocess]
                    /\ woutcome' = [woutcome EXCEPT ![w] = outcome]
                    /\ UNCHANGED <<wquar, wevents>>
            IN \/ /\ CompletionLedger /\ reprocess
                  /\ Take("deleting", "none")
                  /\ UNCHANGED horizon
               \/ /\ ~(CompletionLedger /\ reprocess)
                  /\ integrationStatus = "active"
                  /\ Take("resolving", "trusted")
                  /\ horizon' = AdvancedHorizon(i)
               \/ /\ ~(CompletionLedger /\ reprocess)
                  /\ integrationStatus = "decommissioned"
                  /\ Take("written", "fenced")
                  /\ UNCHANGED horizon
               \/ /\ ~(CompletionLedger /\ reprocess)
                  /\ sqs' = [sqs EXCEPT ![s].rc = handle]
                  /\ UNCHANGED <<worker, horizon>>
    /\ UNCHANGED <<http, influx, quarantineRows, fencedRows, componentObserved,
                   deviceReceived, connectorFenced, completed, world>>

Written(value, part) ==
    [o \in Observations |-> IF o \in part THEN influx[o] \cup {value[o]} ELSE influx[o]]

Pipeline(w) ==
    /\ wpc[w] = "resolving"
    /\ LET i == Working(w)
           value == [o \in Body[i[1]] |-> Resolve(o, deployment)]
           resolved == {o \in Body[i[1]] : value[o] # "none"}
       IN \/ /\ influx' = Written(value, resolved)
             /\ wquar' = [wquar EXCEPT ![w] = Body[i[1]] \ resolved]
             /\ IF DeleteAfterDurable
                THEN /\ wpc' = [wpc EXCEPT ![w] = "written"]
                     /\ UNCHANGED completed
                ELSE /\ wpc' = [wpc EXCEPT ![w] = "deleting"]
                     /\ completed' = completed \cup {i}
             /\ UNCHANGED <<sqs, wslot, whandle, wreprocess, woutcome, wevents>>
          \/ /\ BackOff(w)
             /\ UNCHANGED <<influx, completed>>
    /\ UNCHANGED <<http, quarantineRows, fencedRows, marks, world>>

Persist(w) ==
    /\ wpc[w] = "written"
    /\ LET i == Working(w)
           accepted == Accepted(w)
           touched == {Component[o] : o \in accepted}
           pairOf(c) == Pair(CHOOSE o \in accepted : Component[o] = c)
       IN \/ /\ IF woutcome[w] = "trusted"
                THEN /\ quarantineRows' = quarantineRows \cup {<<i, o>> : o \in wquar[w]}
                     /\ componentObserved' =
                            [c \in Components |->
                                IF c \in touched
                                THEN RaisePair(componentObserved[c], pairOf(c))
                                ELSE componentObserved[c]]
                     /\ deviceReceived' = Raise(deviceReceived, ReceivedAt(i))
                     /\ wevents' =
                            [wevents EXCEPT ![w] =
                                IF whandle[w] = 1
                                THEN {Classify(componentObserved[Component[o]], Pair(o)) :
                                         o \in accepted}
                                ELSE {}]
                     /\ UNCHANGED <<fencedRows, connectorFenced>>
                ELSE /\ fencedRows' = fencedRows \cup {i}
                     /\ connectorFenced' = Raise(connectorFenced, ReceivedAt(i))
                     /\ UNCHANGED <<quarantineRows, componentObserved, deviceReceived,
                                    wevents>>
             /\ completed' = completed \cup {i}
             /\ wpc' = [wpc EXCEPT ![w] = "deleting"]
             /\ UNCHANGED <<sqs, wslot, whandle, wreprocess, woutcome, wquar>>
          \/ /\ \/ /\ woutcome[w] = "trusted"
                   /\ \E rows \in SUBSET {<<i, o>> : o \in wquar[w]} :
                        quarantineRows' = quarantineRows \cup rows
                   /\ UNCHANGED fencedRows
                \/ /\ woutcome[w] = "fenced"
                   /\ fencedRows' \in {fencedRows, fencedRows \cup {i}}
                   /\ UNCHANGED quarantineRows
             /\ BackOff(w)
             /\ UNCHANGED <<componentObserved, deviceReceived, connectorFenced, completed>>
    /\ UNCHANGED <<http, influx, horizon, world>>

Fault == faults < MaxFaults /\ faults' = faults + 1

Delete(w) ==
    /\ wpc[w] = "deleting"
    /\ LET s == wslot[w] IN
       IF sqs[s].st \in {"visible", "inflight"}
       THEN \/ /\ sqs' = [sqs EXCEPT ![s].st = "deleted"]
               /\ UNCHANGED faults
            \/ /\ Fault
               /\ UNCHANGED sqs
       ELSE UNCHANGED <<sqs, faults>>
    /\ Release(w)
    /\ UNCHANGED <<http, durable, completed, integrationStatus, deployment>>

Crash(w) ==
    /\ wpc[w] # "idle"
    /\ Fault
    /\ Release(w)
    /\ UNCHANGED <<http, sqs, durable, completed, integrationStatus, deployment>>

Held(s) == \E w \in Workers : Holds(w, s)

VisibilityLapse(s) ==
    /\ sqs[s].st = "inflight"
    /\ IF Held(s) THEN Fault ELSE UNCHANGED faults
    /\ sqs' = [sqs EXCEPT ![s].st = "visible"]
    /\ UNCHANGED <<http, worker, durable, completed, integrationStatus, deployment>>

Redeliver(s) ==
    /\ ~Held(s)
    /\ VisibilityLapse(s)

Decommission ==
    /\ integrationStatus = "active"
    /\ integrationStatus' = "decommissioned"
    /\ UNCHANGED <<http, sqs, worker, durable, completed, deployment, faults>>

EndDeployment ==
    /\ deployment = "d1Open"
    /\ ~ResolutionHorizon \/ horizon < RedeployAt
    /\ deployment' = "d1Ended"
    /\ UNCHANGED <<http, sqs, worker, durable, completed, integrationStatus, faults>>

StartDeployment ==
    /\ deployment = "d1Ended"
    /\ deployment' = "d2Open"
    /\ UNCHANGED <<http, sqs, worker, durable, completed, integrationStatus, faults>>

Settled(s) == sqs[s].st \in {"deleted", "dead"}
Enqueued(s) == sqs[s].st \in {"visible", "inflight"}

Quiescent ==
    /\ \A w \in Workers : wpc[w] = "idle"
    /\ \A r \in Requests : client[r] = "idle"
    /\ \A s \in Slots : ~Enqueued(s)
    /\ UNCHANGED vars

Process(w) ==
    \/ \E s \in Slots : Receive(w, s)
    \/ Pipeline(w)
    \/ Persist(w)
    \/ Delete(w)

Next ==
    \/ \E r \in Requests : HttpAdmit(r) \/ HttpSend(r) \/ ReceiptExpires(r)
    \/ \E w \in Workers : Process(w) \/ Crash(w)
    \/ \E s \in Slots : VisibilityLapse(s)
    \/ Decommission
    \/ EndDeployment
    \/ StartDeployment
    \/ Quiescent

Fairness ==
    /\ \A w \in Workers : WF_vars(Process(w))
    /\ \A s \in Slots : WF_vars(Redeliver(s))

Spec == Init /\ [][Next]_vars /\ Fairness

AtMostOnceEffect == \A o \in Observations : Cardinality(influx[o]) <= 1

MonotoneIngestState ==
    [][/\ \A c \in Components : ~LexLess(componentObserved'[c], componentObserved[c])
       /\ horizon <= horizon'
       /\ deviceReceived <= deviceReceived'
       /\ connectorFenced <= connectorFenced']_vars

WorkerStep(w) == wpc'[w] # wpc[w]

ReplayNoop ==
    [][\A w \in Workers :
        (WorkerStep(w) /\ (wreprocess[w] \/ wreprocess'[w])) => UNCHANGED durable]_vars

MarkStep(w) == wpc[w] = "written" /\ wpc'[w] = "deleting" /\ woutcome[w] = "trusted"

OlderObservation(w, c) ==
    \E o \in Accepted(w) : Component[o] = c /\ ~LexLess(componentObserved[c], Pair(o))

OlderReceipt(w) == ReceivedAt(Working(w)) <= deviceReceived

OutOfOrderNoRegression ==
    [][\A w \in Workers :
        /\ \A c \in Components :
            (MarkStep(w) /\ OlderObservation(w, c)) => UNCHANGED componentObserved[c]
        /\ (MarkStep(w) /\ OlderReceipt(w)) => UNCHANGED deviceReceived]_vars

ProcessedDurably(i) ==
    /\ \A o \in Body[i[1]] :
        \/ <<i, o>> \in quarantineRows
        \/ influx[o] # {} /\ ~LexLess(componentObserved[Component[o]], Pair(o))
    /\ ReceivedAt(i) <= deviceReceived

FencedDurably(i) == i \in fencedRows /\ ReceivedAt(i) <= connectorFenced

NoDeleteBeforeDurable ==
    [][\A s \in Slots :
        (sqs[s].st # "deleted" /\ sqs'[s].st = "deleted")
            => (ProcessedDurably(s) \/ FencedDurably(s))]_vars

EveryAcceptedMessageSettles == \A s \in Slots : Enqueued(s) ~> Settled(s)

NoAcceptAfterDecommission ==
    [][\A s \in Slots :
        (sqs[s].st = "unsent" /\ sqs'[s].st # "unsent")
            => integrationStatus # "decommissioned"]_vars

NoWriteAfterDecommission ==
    [][(influx' # influx) => integrationStatus # "decommissioned"]_vars

NeverAccepted == \A s \in Slots : sqs[s].st = "unsent"
NeverDeleted == \A s \in Slots : sqs[s].st # "deleted"
NeverDeadLettered == \A s \in Slots : sqs[s].st # "dead"
NeverFenced == fencedRows = {}
NeverQuarantined == quarantineRows = {}
NeverLate == \A w \in Workers : "late" \notin wevents[w]
NeverReclaimed == \A s \in Slots : s[2] > 1 => sqs[s].st = "unsent"
NeverReprocessed == \A w \in Workers : ~wreprocess[w]
NeverRedeployedWrite == "d2" \notin influx["o2"]

NeverConcurrent ==
    \A v, w \in Workers :
        (v # w /\ wpc[v] # "idle" /\ wpc[w] # "idle") => wslot[v] # wslot[w]

NeverExpiredMidProcessing ==
    \A w \in Workers :
        wpc[w] \in {"resolving", "written"} => sqs[wslot[w]].st # "visible"

NeverStaleDelete ==
    \A w \in Workers :
        (wpc[w] = "deleting" /\ Enqueued(wslot[w])) => Latest(w)

NeverStrandedAfterWrites ==
    \A s \in Slots :
        (s \in completed /\ sqs[s].st = "inflight") => \E w \in Workers : Holds(w, s)
====
