---------------------------- MODULE ConflictRetry ----------------------------
EXTENDS Integers

CONSTANTS
    Attempts,
    BaseWait,
    CapWait,
    MaxWait,
    AttemptsGuard,
    CapGuard,
    RefusalGuard,
    ReplyGuard

VARIABLE write

Ended == {"done", "conflict", "refused", "unknown"}
Phases == Ended \cup {"sending", "waiting"}

Start ==
    [
        phase |-> "sending",
        attempt |-> 1,
        delay |-> BaseWait,
        waited |-> 0,
        applied |-> 0,
        refusals |-> 0
    ]

Committed(w) == [w EXCEPT !.phase = "done", !.applied = @ + 1]

ReplyLost(w) ==
    [w EXCEPT !.phase = IF ReplyGuard THEN "unknown" ELSE "waiting", !.applied = @ + 1]

Refused(w) ==
    [w EXCEPT !.phase = IF RefusalGuard THEN "refused" ELSE "waiting", !.refusals = @ + 1]

Conflicted(w) ==
    [w EXCEPT !.phase = IF AttemptsGuard => w.attempt < Attempts THEN "waiting" ELSE "conflict"]

NextDelay(delay) == IF CapGuard => delay + delay < CapWait THEN delay + delay ELSE CapWait

Waited(w) ==
    IF w.attempt > Attempts
    THEN [w EXCEPT !.phase = "sending"]
    ELSE [w EXCEPT
        !.phase = "sending",
        !.attempt = @ + 1,
        !.waited = @ + w.delay,
        !.delay = NextDelay(w.delay)
    ]

Init == write = Start

Send ==
    /\ write.phase = "sending"
    /\ write' \in {Committed(write), ReplyLost(write), Refused(write), Conflicted(write)}

Wait ==
    /\ write.phase = "waiting"
    /\ write' = Waited(write)

Next == Send \/ Wait

Spec == Init /\ [][Next]_write

FairSpec == Spec /\ WF_write(Next)

TypeOK ==
    /\ write.phase \in Phases
    /\ write.attempt \in Nat
    /\ write.delay \in Nat
    /\ write.waited \in Nat
    /\ write.applied \in Nat
    /\ write.refusals \in Nat

AppliedAtMostOnce == write.applied <= 1
DoneMeansApplied == write.phase = "done" => write.applied = 1
AConflictAppliedNothing == write.phase = "conflict" => write.applied = 0
ARefusalIsFinal == write.refusals > 0 => write.phase = "refused"
AttemptsAreBounded == write.attempt <= Attempts
TheWaitIsBounded == write.waited <= MaxWait

EveryWriteEnds == <>(write.phase \in Ended)

NeverGivesUp == write.phase # "conflict"
NeverDoneOnTheLastAttempt == ~(write.phase = "done" /\ write.attempt = Attempts)
NeverWaitsTheLongest == write.waited < MaxWait
=============================================================================
