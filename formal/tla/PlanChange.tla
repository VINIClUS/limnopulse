------------------------------ MODULE PlanChange ------------------------------
EXTENDS Naturals

CONSTANTS
    Requests,
    MaxLosses,
    Serialized,
    DebtGuard,
    UpcomingGuard,
    DeclineGuard,
    ReplayGuard,
    Rollover,
    RunningGuard,
    EffectGuard,
    KeepGuard,
    PassedGuard,
    Recovery

Plans == {"base", "cheap", "middle", "dear"}
Steps == {
    "idle", "lost", "create", "update", "read", "compare", "release", "check", "charge",
    "done", "refuse"
}
FirstSteps == {
    <<"later, nothing attached", "create">>,
    <<"later, attached", "update">>,
    <<"keep, nothing attached", "done">>,
    <<"keep, attached", "release">>,
    <<"now, owes", "refuse">>,
    <<"now, change upcoming", "refuse">>,
    <<"now, nothing upcoming", "release">>,
    <<"now, nothing attached", "charge">>,
    <<"late, date of the last period", "refuse">>,
    <<"late, in effect", "done">>,
    <<"late, boundary passed", "refuse">>
}
UnguardedSteps == {
    <<"late, cheaper", "refuse">>,
    <<"late, owes", "refuse">>,
    <<"late, attached", "release">>,
    <<"late, nothing attached", "charge">>
}
Recoveries == {
    <<"same change stored", "done">>,
    <<"another change stored", "refuse">>,
    <<"not running", "refuse">>
}

Target(r) ==
    IF r = "down" THEN "cheap"
    ELSE IF r \in {"reused", "again"} THEN "middle"
    ELSE IF r = "up" THEN "dear"
    ELSE "base"
Now(r) == r = "up"

Price(p) == CASE p = "cheap" -> 1 [] p = "base" -> 2 [] p = "middle" -> 3 [] p = "dear" -> 4
Key(r) == IF r = "reused" THEN "down" ELSE r
Keys == {Key(r) : r \in Requests}

VARIABLES
    plan,
    owed,
    attached,
    upcoming,
    carried,
    created,
    savedUpdate,
    savedCharge,
    savedRelease,
    step,
    sent,
    losses,
    applied,
    dropped,
    recovered,
    replayed,
    outdated,
    passed,
    late

savedVars == <<savedUpdate, savedCharge, savedRelease>>
providerVars == <<plan, owed, attached, upcoming, carried, created, savedVars>>
reachVars == <<recovered, replayed, outdated>>
vars == <<providerVars, step, sent, losses, applied, dropped, reachVars, passed, late>>

Init ==
    /\ plan = "base"
    /\ owed \in BOOLEAN
    /\ attached = "none"
    /\ upcoming = [k \in Keys |-> "none"]
    /\ carried = [k \in Keys |-> FALSE]
    /\ created = {}
    /\ savedUpdate = [k \in Keys |-> <<>>]
    /\ savedCharge = [k \in Keys |-> "none"]
    /\ savedRelease = [k \in Keys |-> "none"]
    /\ step = [r \in Requests |-> "idle"]
    /\ sent = [r \in Requests |-> <<>>]
    /\ losses = 0
    /\ applied = {}
    /\ dropped = FALSE
    /\ recovered = FALSE
    /\ replayed = FALSE
    /\ outdated = FALSE
    /\ passed = FALSE
    /\ late = [r \in Requests |-> FALSE]

Lookup(table, name) == (CHOOSE pair \in table : pair[1] = name)[2]

Upcoming == IF attached = "none" THEN "none" ELSE upcoming[attached]
LateSituation(r) ==
    IF Now(r) THEN "late, date of the last period"
    ELSE IF EffectGuard /\ plan = Target(r) /\ Upcoming = "none" THEN "late, in effect"
    ELSE IF PassedGuard THEN "late, boundary passed"
    ELSE IF Price(Target(r)) < Price(plan) THEN "late, cheaper"
    ELSE IF DebtGuard /\ owed /\ plan # Target(r) THEN "late, owes"
    ELSE IF attached # "none" THEN "late, attached"
    ELSE "late, nothing attached"

Situation(r) ==
    IF passed THEN LateSituation(r)
    ELSE IF Now(r)
    THEN IF DebtGuard /\ owed /\ plan # Target(r) THEN "now, owes"
         ELSE IF UpcomingGuard /\ Upcoming # "none" THEN "now, change upcoming"
         ELSE IF attached # "none" THEN "now, nothing upcoming"
         ELSE "now, nothing attached"
    ELSE IF plan = Target(r)
    THEN IF attached = "none" THEN "keep, nothing attached" ELSE "keep, attached"
    ELSE IF attached = "none" THEN "later, nothing attached" ELSE "later, attached"

Waiting(r) == step[r] \in {"idle", "lost"}
Answered(r) == step[r] \in {"done", "refuse"}
Running(r) == ~Waiting(r) /\ ~Answered(r)

Lose(r) ==
    /\ losses < MaxLosses
    /\ losses' = losses + 1
    /\ step' = [step EXCEPT ![r] = "lost"]
Answer(r, next) ==
    \/ step' = [step EXCEPT ![r] = next] /\ UNCHANGED losses
    \/ Lose(r)

Start(r) ==
    LET first == Lookup(FirstSteps \cup UnguardedSteps, Situation(r)) IN
    /\ Waiting(r)
    /\ Serialized => \A other \in Requests : ~Running(other)
    /\ step' = [step EXCEPT ![r] = first]
    /\ late' = [late EXCEPT ![r] = passed]
    /\ sent' = [sent EXCEPT ![r] =
            IF attached = "none" THEN <<>> ELSE <<attached, Target(r), carried[attached]>>]
    /\ applied' = IF first = "done" THEN applied \cup {r} ELSE applied
    /\ UNCHANGED <<providerVars, losses, dropped, reachVars, passed>>

NeverSent(r) ==
    /\ Running(r)
    /\ Lose(r)
    /\ UNCHANGED <<providerVars, sent, applied, dropped, reachVars, passed, late>>

Create(r) ==
    /\ step[r] = "create"
    /\ IF Key(r) \notin created /\ attached # "none"
       THEN /\ step' = [step EXCEPT ![r] = "refuse"]
            /\ UNCHANGED <<attached, created, sent, losses>>
       ELSE /\ attached' = IF Key(r) \in created THEN attached ELSE Key(r)
            /\ created' = created \cup {Key(r)}
            /\ sent' = [sent EXCEPT ![r] = <<Key(r), Target(r), FALSE>>]
            /\ Answer(r, "update")
    /\ UNCHANGED <<plan, owed, upcoming, carried, savedVars, applied, dropped>>
    /\ UNCHANGED <<reachVars, passed, late>>

Stored(r) ==
    LET schedule == sent[r][1] IN
    IF attached # schedule THEN "not running"
    ELSE IF upcoming[schedule] = Target(r) THEN "same change stored"
    ELSE IF RunningGuard /\ passed /\ plan = Target(r) THEN "same change stored"
    ELSE "another change stored"
AfterAConflict ==
    IF Recovery = "trust" THEN "done"
    ELSE IF Recovery = "refuse" THEN "refuse"
    ELSE "compare"

Update(r) ==
    LET key == Key(r)
        schedule == sent[r][1] IN
    /\ step[r] = "update"
    /\ IF savedUpdate[key] = sent[r]
       THEN /\ Answer(r, IF ReplayGuard THEN "read" ELSE "done")
            /\ replayed' = TRUE
            /\ UNCHANGED <<upcoming, carried, savedUpdate, applied, recovered, outdated>>
       ELSE IF savedUpdate[key] # <<>>
       THEN /\ Answer(r, AfterAConflict)
            /\ UNCHANGED <<upcoming, carried, savedUpdate, applied, reachVars>>
       ELSE IF attached # schedule \/ passed
       THEN /\ step' = [step EXCEPT ![r] = "refuse"]
            /\ UNCHANGED <<upcoming, carried, savedUpdate, losses, applied, reachVars>>
       ELSE /\ upcoming' = [upcoming EXCEPT ![schedule] = Target(r)]
            /\ carried' = [carried EXCEPT ![schedule] = TRUE]
            /\ savedUpdate' = [savedUpdate EXCEPT ![key] = sent[r]]
            /\ applied' = applied \cup {r}
            /\ Answer(r, "read")
            /\ UNCHANGED reachVars
    /\ UNCHANGED <<plan, owed, attached, created, savedCharge, savedRelease, sent, dropped>>
    /\ UNCHANGED <<passed, late>>

ReadBack(r) ==
    /\ step[r] \in {"read", "compare"}
    /\ Answer(r, Lookup(Recoveries, Stored(r)))
    /\ recovered' = (recovered \/ (step[r] = "compare" /\ step'[r] = "done"))
    /\ UNCHANGED <<providerVars, sent, applied, dropped, replayed, outdated, passed, late>>

Direct(r) == Now(r) \/ late[r]

Release(r) ==
    LET key == Key(r)
        schedule == sent[r][1]
        saved == IF late[r] THEN "none" ELSE savedRelease[key] IN
    /\ step[r] = "release"
    /\ IF saved # "none" \/ attached # schedule
       THEN /\ step' = [step EXCEPT ![r] = "refuse"]
            /\ outdated' = (outdated \/ saved \notin {"none", schedule})
            /\ UNCHANGED <<attached, savedRelease, losses, applied, dropped>>
       ELSE /\ attached' = "none"
            /\ savedRelease' =
                   IF late[r] THEN savedRelease ELSE [savedRelease EXCEPT ![key] = schedule]
            /\ dropped' = (dropped \/ (Direct(r) /\ Upcoming # "none"))
            /\ applied' = IF Direct(r) THEN applied ELSE applied \cup {r}
            /\ Answer(r, IF Direct(r) THEN "charge" ELSE IF KeepGuard THEN "check" ELSE "done")
            /\ UNCHANGED outdated
    /\ UNCHANGED <<plan, owed, upcoming, carried, created, savedUpdate, savedCharge>>
    /\ UNCHANGED <<sent, recovered, replayed, passed, late>>

Check(r) ==
    /\ step[r] = "check"
    /\ Answer(r, IF plan = Target(r) THEN "done" ELSE "refuse")
    /\ UNCHANGED <<providerVars, sent, applied, dropped, reachVars, passed, late>>

KeyIsTaken(r) ==
    late[r] /\ (savedUpdate[Key(r)] # <<>> \/ savedRelease[Key(r)] # "none")

Charge(r) ==
    LET key == Key(r) IN
    /\ step[r] = "charge"
    /\ IF KeyIsTaken(r)
       THEN /\ Answer(r, "refuse")
            /\ UNCHANGED <<plan, savedCharge, applied>>
       ELSE IF savedCharge[key] = "none"
       THEN \/ /\ plan' = Target(r)
               /\ savedCharge' = [savedCharge EXCEPT ![key] = "paid"]
               /\ applied' = applied \cup {r}
               /\ Answer(r, "done")
            \/ /\ savedCharge' = [savedCharge EXCEPT ![key] = "declined"]
               /\ plan' = IF DeclineGuard THEN plan ELSE Target(r)
               /\ Answer(r, "refuse")
               /\ UNCHANGED applied
       ELSE /\ Answer(r, IF savedCharge[key] = "paid" THEN "done" ELSE "refuse")
            /\ UNCHANGED <<plan, savedCharge, applied>>
    /\ UNCHANGED <<owed, attached, upcoming, carried, created, savedUpdate, savedRelease>>
    /\ UNCHANGED <<sent, dropped, reachVars, passed, late>>

Boundary ==
    /\ Rollover
    /\ ~passed
    /\ passed' = TRUE
    /\ plan' = IF Upcoming = "none" THEN plan ELSE Upcoming
    /\ attached' = IF Upcoming = "none" THEN "none" ELSE attached
    /\ upcoming' = [k \in Keys |-> IF k = attached THEN "none" ELSE upcoming[k]]
    /\ UNCHANGED <<owed, carried, created, savedVars, step, sent, losses, applied, dropped>>
    /\ UNCHANGED <<reachVars, late>>

Next ==
    \/ Boundary
    \/ \E r \in Requests :
        \/ Start(r) \/ NeverSent(r) \/ Create(r) \/ Update(r) \/ ReadBack(r)
        \/ Release(r) \/ Check(r) \/ Charge(r)

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(Next)

TypeOK ==
    /\ plan \in Plans
    /\ owed \in BOOLEAN
    /\ attached \in Keys \cup {"none"}
    /\ upcoming \in [Keys -> Plans \cup {"none"}]
    /\ carried \in [Keys -> BOOLEAN]
    /\ created \subseteq Keys
    /\ savedCharge \in [Keys -> {"none", "paid", "declined"}]
    /\ savedRelease \in [Keys -> Keys \cup {"none"}]
    /\ step \in [Requests -> Steps]
    /\ losses \in 0..MaxLosses
    /\ applied \subseteq Requests
    /\ passed \in BOOLEAN
    /\ late \in [Requests -> BOOLEAN]

AConfirmedChangeWasApplied == \A r \in Requests : step[r] = "done" => r \in applied
InEffect(r) ==
    IF Now(r) THEN plan = Target(r)
    ELSE Upcoming = Target(r) \/ (Upcoming = "none" /\ (attached = "none" \/ passed) /\ plan = Target(r))
Confirms(r) == step[r] # "done" /\ step'[r] = "done"
AConfirmedChangeIsInEffect == [][\A r \in Requests : Confirms(r) => InEffect(r)']_vars

Refuses(r) == step[r] # "refuse" /\ step'[r] = "refuse"

AChangeInEffectIsNotRefused ==
    [][\A r \in Requests :
        Refuses(r) /\ ~Now(r) /\ r \in applied /\ step[r] # "release" => ~InEffect(r)']_vars
NoUpgradeInDebt == plan = "dear" => ~owed
NoScheduledChangeIsDropped == ~dropped

NoRequestForThePeriodEndIsCharged == \A r \in Requests : step[r] = "charge" => Now(r)
ADeclinedUpgradeChangesNothing ==
    \A k \in Keys : savedCharge[k] = "declined" => plan # Target(k)

EveryChangeIsAnswered == \A r \in Requests : <>Answered(r)
ALostAnswerIsRecovered == \A r \in Requests : <>(step[r] = "done")

NeverRecovered == ~recovered
NeverReplayed == ~replayed

NeverReadBackAfterTheBoundary ==
    [][\A r \in Requests : step[r] = "read" /\ passed => ~Confirms(r)]_vars
NeverUpgradedAfterARelease ==
    ~\E r \in Requests : step[r] = "done" /\ Now(r) /\ savedRelease[Key(r)] # "none"
NeverRefusedByAnOutdatedRelease == ~outdated
=============================================================================
