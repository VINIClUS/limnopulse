----------------------------- MODULE QuotaCounter -----------------------------
EXTENDS Integers, FiniteSets, Sequences, TLC

CONSTANTS
    Writers,
    Items,
    FirstPage,
    Limits,
    MaxOperations,
    MaxSnapshots,
    MaxRecounts,
    NewTenant,
    Enforced,
    PredicateGuard,
    LimitGuard,
    SnapshotGuard,
    NetChangeGuard,
    InitializedGuard,
    RecountGuard,
    VersionGuard

Steps == {"idle", "ready"}
Pages == <<FirstPage, Items \ FirstPage>>

VARIABLES
    present,
    used,
    version,
    initialized,
    limit,
    open,
    snapshot,
    step,
    removed,
    added,
    readLimit,
    readOpen,
    readSnapshot,
    page,
    counted,
    readVersion,
    recounts,
    operations

counterVars == <<present, used, version, initialized>>
snapshotVars == <<limit, open, snapshot>>
writerVars == <<step, removed, added, readLimit, readOpen, readSnapshot>>
recountVars == <<page, counted, readVersion, recounts>>
vars == <<counterVars, snapshotVars, writerVars, recountVars, operations>>

Net(w) == Cardinality(added[w]) - Cardinality(removed[w])
Fenced(w) == removed[w] \subseteq present /\ added[w] \cap present = {}
Checked(w) == Enforced /\ (NetChangeGuard => Net(w) > 0)
Admitted(w) ==
    Checked(w) =>
        /\ readOpen[w]
        /\ SnapshotGuard => readSnapshot[w] = snapshot
        /\ LimitGuard => (InitializedGuard /\ ~initialized) \/ used + Net(w) <= readLimit[w]

Init ==
    /\ IF NewTenant
       THEN present = {} /\ used = 0 /\ initialized = TRUE
       ELSE present \in SUBSET Items /\ used \in {-1, Cardinality(Items)} /\ initialized = FALSE
    /\ version = 0
    /\ limit \in Limits
    /\ open = TRUE
    /\ snapshot = 0
    /\ step = [w \in Writers |-> "idle"]
    /\ removed = [w \in Writers |-> {}]
    /\ added = [w \in Writers |-> {}]
    /\ readLimit = [w \in Writers |-> 0]
    /\ readOpen = [w \in Writers |-> FALSE]
    /\ readSnapshot = [w \in Writers |-> 0]
    /\ page = 0
    /\ counted = 0
    /\ readVersion = 0
    /\ recounts = 0
    /\ operations = 0

Prepare(w, out, in) ==
    /\ step[w] = "idle"
    /\ operations < MaxOperations
    /\ out \subseteq present
    /\ in \cap present = {}
    /\ step' = [step EXCEPT ![w] = "ready"]
    /\ removed' = [removed EXCEPT ![w] = out]
    /\ added' = [added EXCEPT ![w] = in]
    /\ readLimit' = [readLimit EXCEPT ![w] = limit]
    /\ readOpen' = [readOpen EXCEPT ![w] = open]
    /\ readSnapshot' = [readSnapshot EXCEPT ![w] = snapshot]
    /\ operations' = operations + 1
    /\ UNCHANGED <<counterVars, snapshotVars, recountVars>>

PrepareSome(w) ==
    \/ \E i \in Items : Prepare(w, {}, {i})
    \/ \E i \in Items : Prepare(w, {i}, {})
    \/ \E i, j \in Items : i # j /\ Prepare(w, {i}, {j})

Forget(w) ==
    /\ step' = [step EXCEPT ![w] = "idle"]
    /\ removed' = [removed EXCEPT ![w] = {}]
    /\ added' = [added EXCEPT ![w] = {}]
    /\ readLimit' = [readLimit EXCEPT ![w] = 0]
    /\ readOpen' = [readOpen EXCEPT ![w] = FALSE]
    /\ readSnapshot' = [readSnapshot EXCEPT ![w] = 0]

Commit(w) ==
    /\ step[w] = "ready"
    /\ PredicateGuard => Fenced(w)
    /\ Admitted(w)
    /\ present' = (present \ removed[w]) \cup added[w]
    /\ used' = used + Net(w)
    /\ version' = IF VersionGuard \/ Net(w) # 0 THEN version + 1 ELSE version
    /\ Forget(w)
    /\ UNCHANGED <<initialized, snapshotVars, recountVars, operations>>

Refuse(w) ==
    /\ step[w] = "ready"
    /\ ~((PredicateGuard => Fenced(w)) /\ Admitted(w))
    /\ Forget(w)
    /\ UNCHANGED <<counterVars, snapshotVars, recountVars, operations>>

ChangeSnapshot(newLimit, newOpen) ==
    /\ snapshot < MaxSnapshots
    /\ <<newLimit, newOpen>> # <<limit, open>>
    /\ limit' = newLimit
    /\ open' = newOpen
    /\ snapshot' = snapshot + 1
    /\ UNCHANGED <<counterVars, writerVars, recountVars, operations>>

StartRecount ==
    /\ page = 0
    /\ recounts < MaxRecounts
    /\ page' = 1
    /\ counted' = 0
    /\ readVersion' = version
    /\ UNCHANGED <<counterVars, snapshotVars, writerVars, recounts, operations>>

CountPage ==
    /\ page \in 1..Len(Pages)
    /\ counted' = counted + Cardinality(present \cap Pages[page])
    /\ page' = page + 1
    /\ UNCHANGED <<counterVars, snapshotVars, writerVars, readVersion, recounts, operations>>

EndRecount ==
    /\ page = Len(Pages) + 1
    /\ IF RecountGuard => version = readVersion
       THEN /\ used' = counted
            /\ initialized' = TRUE
            /\ version' = version + 1
            /\ recounts' = recounts + 1
       ELSE UNCHANGED <<used, initialized, version, recounts>>
    /\ page' = 0
    /\ counted' = 0
    /\ readVersion' = 0
    /\ UNCHANGED <<present, snapshotVars, writerVars, operations>>

Recount == StartRecount \/ CountPage \/ EndRecount

Next ==
    \/ \E w \in Writers : PrepareSome(w) \/ Commit(w) \/ Refuse(w)
    \/ \E newLimit \in Limits, newOpen \in BOOLEAN : ChangeSnapshot(newLimit, newOpen)
    \/ Recount

Spec == Init /\ [][Next]_vars

FairSpec ==
    /\ Spec
    /\ WF_vars(Recount)
    /\ \A w \in Writers : WF_vars(Commit(w) \/ Refuse(w))

WriterSymmetry == Permutations(Writers)

TypeOK ==
    /\ present \subseteq Items
    /\ used \in Int
    /\ version \in 0..(MaxOperations + MaxRecounts)
    /\ initialized \in BOOLEAN
    /\ limit \in Limits
    /\ step \in [Writers -> Steps]
    /\ page \in 0..(Len(Pages) + 1)

InitializedCountIsExact == initialized => used = Cardinality(present)

ChangesWithoutNetIncreaseAreNeverDenied ==
    \A w \in Writers : step[w] = "ready" /\ Net(w) <= 0 => Admitted(w)
AuditDeniesNothing == ~Enforced => \A w \in Writers : step[w] = "ready" => Admitted(w)
AnUninitializedCounterDeniesNothing ==
    \A w \in Writers :
        step[w] = "ready" /\ ~initialized /\ readOpen[w] /\ readSnapshot[w] = snapshot => Admitted(w)

Increases == Cardinality(present') > Cardinality(present)
NoIncreaseAboveTheLimit ==
    [][Enforced /\ initialized /\ Increases => Cardinality(present') <= limit]_vars
NoIncreaseWithoutService == [][Enforced /\ Increases => open]_vars

EveryCounterIsInitialized == <>[]initialized
EveryWriteEnds == \A w \in Writers : step[w] = "ready" ~> step[w] = "idle"

NeverAboveALoweredLimit == ~(initialized /\ Cardinality(present) > limit)
NeverReleasedBelowZero == [][~(used' < used /\ used' < 0)]_vars
NeverRecountedAgain == ~(page = Len(Pages) + 1 /\ version # readVersion)
NeverRefusedBySnapshot ==
    ~\E w \in Writers : step[w] = "ready" /\ Net(w) > 0 /\ readSnapshot[w] # snapshot
NeverFull == ~\E w \in Writers : step[w] = "ready" /\ Fenced(w) /\ initialized /\ used + Net(w) > limit
=============================================================================
