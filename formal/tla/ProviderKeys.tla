----------------------------- MODULE ProviderKeys -----------------------------
EXTENDS Naturals

CONSTANTS
    Workers,
    MaxFaults,
    MaxObjects,
    KeepGuard,
    AdvanceGuard,
    CompareGuard,
    DropGuard,
    StoreGuard,
    ExpireGuard

Steps == {"idle", "send", "advance", "store", "drop", "done"}
Failures == {
    <<"connection_failed", "keep">>,
    <<"rate_limited", "keep">>,
    <<"request_in_progress", "keep">>,
    <<"provider_unavailable", "advance">>,
    <<"request_refused", "advance">>
}
Order(w) == IF w = "other" THEN "b" ELSE "a"
Orders == {Order(w) : w \in Workers}
Objects == 1..MaxObjects

VARIABLES
    attempt,
    saved,
    created,
    open,
    stored,
    step,
    key,
    replaced,
    object,
    handed,
    faults,
    dropped

vars == <<
    attempt, saved, created, open, stored, step, key, replaced, object, handed, faults, dropped
>>

Unsent == [state |-> "none", object |-> 0]
Attempts == 1..(MaxObjects + MaxFaults + 1)
Keys == Attempts \X (0..MaxObjects) \X Orders

Init ==
    /\ attempt = 1
    /\ saved = [k \in Keys |-> Unsent]
    /\ created = [o \in Objects |-> "none"]
    /\ open = {}
    /\ stored = 0
    /\ step = [w \in Workers |-> "idle"]
    /\ key = [w \in Workers |-> 1]
    /\ replaced = [w \in Workers |-> 0]
    /\ object = [w \in Workers |-> 0]
    /\ handed = {}
    /\ faults = 0
    /\ dropped = FALSE

Go(w, next) == step' = [step EXCEPT ![w] = next]
Name(w) == <<key[w], replaced[w], Order(w)>>
Fault == faults < MaxFaults /\ faults' = faults + 1
After(failure) == (CHOOSE pair \in Failures : pair[1] = failure)[2]

Read(w) ==
    /\ step[w] = "idle"
    /\ IF stored \in open /\ created[stored] = Order(w)
       THEN /\ Go(w, "done")
            /\ handed' = handed \cup {stored}
            /\ UNCHANGED <<open, key, replaced>>
       ELSE /\ Go(w, "send")
            /\ open' = IF ExpireGuard THEN open \ {stored} ELSE open
            /\ key' = [key EXCEPT ![w] = attempt]
            /\ replaced' = [replaced EXCEPT ![w] = stored]
            /\ UNCHANGED handed
    /\ UNCHANGED <<attempt, saved, created, stored, object, faults, dropped>>

Create(w) ==
    /\ step[w] = "send"
    /\ saved[Name(w)] = Unsent
    /\ \E o \in Objects :
        /\ created[o] = "none"
        /\ \A earlier \in 1..(o - 1) : created[earlier] # "none"
        /\ created' = [created EXCEPT ![o] = Order(w)]
        /\ open' = open \cup {o}
        /\ saved' = [saved EXCEPT ![Name(w)] = [state |-> "created", object |-> o]]
        /\ \/ /\ object' = [object EXCEPT ![w] = o]
              /\ Go(w, "store")
              /\ UNCHANGED faults
           \/ /\ Fault
              /\ Go(w, IF KeepGuard THEN "idle" ELSE "advance")
              /\ UNCHANGED object
    /\ UNCHANGED <<attempt, stored, key, replaced, handed, dropped>>

Fail(w) ==
    /\ step[w] = "send"
    /\ saved[Name(w)] = Unsent
    /\ Fault
    /\ saved' = [saved EXCEPT ![Name(w)] = [state |-> "failed", object |-> 0]]
    /\ Go(w, IF AdvanceGuard THEN After("provider_unavailable") ELSE "idle")
    /\ UNCHANGED <<attempt, created, open, stored, key, replaced, object, handed, dropped>>

Replay(w) ==
    LET answer == saved[Name(w)] IN
    /\ step[w] = "send"
    /\ answer # Unsent
    /\ IF answer.state = "created" /\ answer.object \in open
       THEN /\ object' = [object EXCEPT ![w] = answer.object]
            /\ Go(w, "store")
       ELSE /\ Go(w, IF AdvanceGuard THEN "advance" ELSE "idle")
            /\ UNCHANGED object
    /\ UNCHANGED <<attempt, saved, created, open, stored, key, replaced, handed, faults, dropped>>

Advance(w) ==
    /\ step[w] = "advance"
    /\ attempt' = IF CompareGuard /\ attempt # key[w] THEN attempt ELSE attempt + 1
    /\ Go(w, "idle")
    /\ UNCHANGED <<saved, created, open, stored, key, replaced, object, handed, faults, dropped>>

Store(w) ==
    /\ step[w] = "store"
    /\ IF ~StoreGuard \/ stored = replaced[w]
       THEN /\ stored' = object[w]
            /\ handed' = handed \cup {object[w]}
            /\ Go(w, "done")
       ELSE /\ Go(w, "drop")
            /\ UNCHANGED <<stored, handed>>
    /\ UNCHANGED <<attempt, saved, created, open, key, replaced, object, faults, dropped>>

Drop(w) ==
    /\ step[w] = "drop"
    /\ IF DropGuard /\ stored = object[w]
       THEN UNCHANGED <<open, dropped>>
       ELSE /\ open' = open \ {object[w]}
            /\ dropped' = (dropped \/ stored = object[w])
    /\ Go(w, "idle")
    /\ UNCHANGED <<attempt, saved, created, stored, key, replaced, object, handed, faults>>

Crash(w) ==
    /\ step[w] \in {"send", "advance", "store", "drop"}
    /\ Fault
    /\ Go(w, "idle")
    /\ UNCHANGED <<attempt, saved, created, open, stored, key, replaced, object, handed, dropped>>

Expires ==
    /\ stored \in open
    /\ Fault
    /\ open' = open \ {stored}
    /\ UNCHANGED <<attempt, saved, created, stored, step, key, replaced, object, handed, dropped>>

Work(w) ==
    Read(w) \/ Create(w) \/ Replay(w) \/ Advance(w) \/ Store(w) \/ Drop(w)
Next == Expires \/ \E w \in Workers : Work(w) \/ Fail(w) \/ Crash(w)

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ \A w \in Workers : WF_vars(Work(w))

TypeOK ==
    /\ attempt \in Attempts
    /\ created \in [Objects -> Orders \cup {"none"}]
    /\ open \subseteq Objects
    /\ stored \in 0..MaxObjects
    /\ step \in [Workers -> Steps]
    /\ key \in [Workers -> Attempts]
    /\ replaced \in [Workers -> 0..MaxObjects]
    /\ object \in [Workers -> 0..MaxObjects]
    /\ handed \subseteq Objects
    /\ faults \in 0..MaxFaults
    /\ dropped \in BOOLEAN

Quiet == \A w \in Workers : step[w] = "done"
NoSessionIsForgotten == Quiet => open \subseteq {stored}
OnlyTheStoredSessionIsUsable == open \cap handed \subseteq {stored}
TheStoredSessionIsNeverDropped == ~dropped
EveryRequestIsAnswered == \A w \in Workers : <>(step[w] = "done")

NeverReplayed ==
    ~\E w, twin \in Workers :
        w # twin /\ step[w] = "store" /\ step[twin] = "store" /\ object[w] = object[twin]
NeverAdvancedTwice == attempt < 3
=============================================================================
