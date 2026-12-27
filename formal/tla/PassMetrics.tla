----------------------------- MODULE PassMetrics -----------------------------
EXTENDS Integers

CONSTANTS
    MaxFaults,
    MaxRefusals,
    MaxLostReplies,
    MaxRestarts,
    ResetGuard,
    CarryGuard,
    KeepGuard,
    AgeGuard,
    RecoveryGuard

VARIABLE run

Ages == {"none", "current", "old"}

Idle == [flying |-> FALSE, faults |-> 0, age |-> "none"]

Start ==
    [
        recorded |-> 0,
        pending |-> 0,
        age |-> "none",
        first |-> Idle,
        second |-> Idle,
        received |-> 0,
        duplicated |-> 0,
        dropped |-> 0,
        refusals |-> 0,
        lost |-> 0,
        restarts |-> 0
    ]

Counted(r) == [r EXCEPT !.recorded = @ + 1, !.pending = @ + 1]

RoundDone(r) == [r EXCEPT !.age = "current"]

Call(r) == [flying |-> TRUE, faults |-> r.pending, age |-> r.age]

Emptied(r) == [r EXCEPT !.pending = IF ResetGuard THEN 0 ELSE @, !.age = "none"]

PublishedFirst(r) == [Emptied(r) EXCEPT !.first = Call(r)]
PublishedSecond(r) == [Emptied(r) EXCEPT !.second = Call(r)]

Published(r) == IF r.first.flying THEN PublishedSecond(r) ELSE PublishedFirst(r)

Kept(pending) == IF KeepGuard THEN pending ELSE 0

Returned(call) == IF CarryGuard THEN call.faults ELSE 0

AgeAfter(age, call) ==
    IF AgeGuard \/ age # "none" \/ call.age = "none" THEN age ELSE "old"

Carried(r, call) ==
    [r EXCEPT !.pending = Kept(@) + Returned(call), !.age = AgeAfter(@, call)]

Accepted(r, call) == [r EXCEPT !.received = @ + call.faults]

Refused(r, call) ==
    [Carried(r, call) EXCEPT !.refusals = IF RecoveryGuard THEN @ + 1 ELSE @]

ReplyLost(r, call) ==
    [Carried(Accepted(r, call), call) EXCEPT !.duplicated = @ + call.faults, !.lost = @ + 1]

FirstEnded(r) == [r EXCEPT !.first = Idle]
SecondEnded(r) == [r EXCEPT !.second = Idle]

Restarted(r) ==
    [r EXCEPT
        !.dropped = @ + r.pending + r.first.faults + r.second.faults,
        !.pending = 0,
        !.age = "none",
        !.first = Idle,
        !.second = Idle,
        !.restarts = @ + 1
    ]

HasRoom(r) == ~r.first.flying \/ ~r.second.flying

Init == run = Start

Fault ==
    /\ run.recorded < MaxFaults
    /\ run' = Counted(run)

PassCompletes ==
    /\ HasRoom(run)
    /\ run' = Published(RoundDone(run))

PassFails ==
    /\ HasRoom(run)
    /\ run.recorded < MaxFaults
    /\ run' = Published(Counted(run))

FirstAccepted ==
    /\ run.first.flying
    /\ run' = FirstEnded(Accepted(run, run.first))

SecondAccepted ==
    /\ run.second.flying
    /\ run' = SecondEnded(Accepted(run, run.second))

MayRefuse == run.refusals < MaxRefusals

FirstFails ==
    /\ run.first.flying
    /\ \/ MayRefuse /\ run' = FirstEnded(Refused(run, run.first))
       \/ run.lost < MaxLostReplies /\ run' = FirstEnded(ReplyLost(run, run.first))

SecondFails ==
    /\ run.second.flying
    /\ \/ MayRefuse /\ run' = SecondEnded(Refused(run, run.second))
       \/ run.lost < MaxLostReplies /\ run' = SecondEnded(ReplyLost(run, run.second))

Restart ==
    /\ run.restarts < MaxRestarts
    /\ run' = Restarted(run)

FirstEnds == FirstAccepted \/ FirstFails
SecondEnds == SecondAccepted \/ SecondFails

Next == Fault \/ PassCompletes \/ PassFails \/ FirstEnds \/ SecondEnds \/ Restart

Spec == Init /\ [][Next]_run

FairSpec ==
    /\ Spec
    /\ WF_run(PassCompletes)
    /\ WF_run(FirstEnds)
    /\ WF_run(SecondEnds)

InFlight == run.first.faults + run.second.faults

TypeOK ==
    /\ run.recorded \in 0..MaxFaults
    /\ run.pending \in Nat
    /\ run.received \in Nat
    /\ run.duplicated \in Nat
    /\ run.dropped \in Nat
    /\ run.refusals \in 0..MaxRefusals
    /\ run.lost \in 0..MaxLostReplies
    /\ run.restarts \in 0..MaxRestarts
    /\ {run.age, run.first.age, run.second.age} \subseteq Ages

EveryFaultIsAccounted ==
    run.received + run.pending + InFlight + run.dropped = run.recorded + run.duplicated

OnlyALostReplyCountsTwice == run.lost = 0 => run.duplicated = 0
OnlyARestartDrops == run.restarts = 0 => run.dropped = 0
NoCallCarriesAnOldAge == run.first.age # "old" /\ run.second.age # "old"

EveryFaultIsSent == <>[](run.pending = 0 /\ InFlight = 0)

NeverTwoCalls == ~(run.first.flying /\ run.second.flying)
NeverCountsTwice == run.duplicated = 0
NeverDrops == run.dropped = 0
=============================================================================
