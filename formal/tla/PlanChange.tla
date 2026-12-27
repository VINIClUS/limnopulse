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
    Recovery

Plans == {"base", "cheap", "middle", "dear"}
Steps == {"idle", "lost", "create", "update", "release", "charge", "done", "refuse"}
FirstSteps == {
    <<"later, nothing attached", "create">>,
    <<"later, attached", "update">>,
    <<"keep, nothing attached", "done">>,
    <<"keep, attached", "release">>,
    <<"now, owes", "refuse">>,
    <<"now, change upcoming", "refuse">>,
    <<"now, nothing upcoming", "release">>,
    <<"now, nothing attached", "charge">>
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
    outdated

savedVars == <<savedUpdate, savedCharge, savedRelease>>
providerVars == <<plan, owed, attached, upcoming, carried, created, savedVars>>
reachVars == <<recovered, replayed, outdated>>
vars == <<providerVars, step, sent, losses, applied, dropped, reachVars>>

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

Lookup(table, name) == (CHOOSE pair \in table : pair[1] = name)[2]

Upcoming == IF attached = "none" THEN "none" ELSE upcoming[attached]
Situation(r) ==
    IF Now(r)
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
    LET first == Lookup(FirstSteps, Situation(r)) IN
    /\ Waiting(r)
    /\ Serialized => \A other \in Requests : ~Running(other)
    /\ step' = [step EXCEPT ![r] = first]
    /\ sent' = [sent EXCEPT ![r] =
           IF attached = "none" THEN <<>> ELSE <<attached, Target(r), carried[attached]>>]
    /\ applied' = IF first = "done" THEN applied \cup {r} ELSE applied
    /\ UNCHANGED <<providerVars, losses, dropped, reachVars>>

NeverSent(r) ==
    /\ Running(r)
    /\ Lose(r)
    /\ UNCHANGED <<providerVars, sent, applied, dropped, reachVars>>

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
    /\ UNCHANGED reachVars

Stored(r) ==
    LET schedule == sent[r][1] IN
    IF attached # schedule THEN "not running"
    ELSE IF upcoming[schedule] = Target(r) THEN "same change stored"
    ELSE "another change stored"
Recovered(r) ==
    IF Recovery = "trust" THEN "done"
    ELSE IF Recovery = "refuse" THEN "refuse"
    ELSE Lookup(Recoveries, Stored(r))

Update(r) ==
    LET key == Key(r)
        schedule == sent[r][1] IN
    /\ step[r] = "update"
    /\ IF savedUpdate[key] = sent[r]
       THEN /\ Answer(r, IF ReplayGuard THEN Recovered(r) ELSE "done")
            /\ replayed' = TRUE
            /\ UNCHANGED <<upcoming, carried, savedUpdate, applied, recovered, outdated>>
       ELSE IF savedUpdate[key] # <<>>
       THEN /\ Answer(r, Recovered(r))
            /\ recovered' = (recovered \/ step'[r] = "done")
            /\ UNCHANGED <<upcoming, carried, savedUpdate, applied, replayed, outdated>>
       ELSE IF attached # schedule
       THEN /\ step' = [step EXCEPT ![r] = "refuse"]
            /\ UNCHANGED <<upcoming, carried, savedUpdate, losses, applied, reachVars>>
       ELSE /\ upcoming' = [upcoming EXCEPT ![schedule] = Target(r)]
            /\ carried' = [carried EXCEPT ![schedule] = TRUE]
            /\ savedUpdate' = [savedUpdate EXCEPT ![key] = sent[r]]
            /\ applied' = applied \cup {r}
            /\ Answer(r, "done")
            /\ UNCHANGED reachVars
    /\ UNCHANGED <<plan, owed, attached, created, savedCharge, savedRelease, sent, dropped>>

Release(r) ==
    LET key == Key(r)
        schedule == sent[r][1] IN
    /\ step[r] = "release"
    /\ IF savedRelease[key] # "none" \/ attached # schedule
       THEN /\ step' = [step EXCEPT ![r] = "refuse"]
            /\ outdated' = (outdated \/ savedRelease[key] \notin {"none", schedule})
            /\ UNCHANGED <<attached, savedRelease, losses, applied, dropped>>
       ELSE /\ attached' = "none"
            /\ savedRelease' = [savedRelease EXCEPT ![key] = schedule]
            /\ dropped' = (dropped \/ (Now(r) /\ Upcoming # "none"))
            /\ applied' = IF Now(r) THEN applied ELSE applied \cup {r}
            /\ Answer(r, IF Now(r) THEN "charge" ELSE "done")
            /\ UNCHANGED outdated
    /\ UNCHANGED <<plan, owed, upcoming, carried, created, savedUpdate, savedCharge>>
    /\ UNCHANGED <<sent, recovered, replayed>>

Charge(r) ==
    LET key == Key(r) IN
    /\ step[r] = "charge"
    /\ IF savedCharge[key] = "none"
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
    /\ UNCHANGED <<sent, dropped, reachVars>>

Next ==
    \E r \in Requests :
        Start(r) \/ NeverSent(r) \/ Create(r) \/ Update(r) \/ Release(r) \/ Charge(r)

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

AConfirmedChangeWasApplied == \A r \in Requests : step[r] = "done" => r \in applied
InEffect(r) ==
    IF Now(r) THEN plan = Target(r)
    ELSE Upcoming = Target(r) \/ (attached = "none" /\ plan = Target(r))
Confirms(r) == step[r] # "done" /\ step'[r] = "done"
AConfirmedChangeIsInEffect == [][\A r \in Requests : Confirms(r) => InEffect(r)']_vars
NoUpgradeInDebt == plan = "dear" => ~owed
NoScheduledChangeIsDropped == ~dropped
ADeclinedUpgradeChangesNothing ==
    \A k \in Keys : savedCharge[k] = "declined" => plan # Target(k)

EveryChangeIsAnswered == \A r \in Requests : <>Answered(r)
ALostAnswerIsRecovered == \A r \in Requests : <>(step[r] = "done")

NeverRecovered == ~recovered
NeverReplayed == ~replayed
NeverUpgradedAfterARelease ==
    ~\E r \in Requests : step[r] = "done" /\ Now(r) /\ savedRelease[Key(r)] # "none"
NeverRefusedByAnOutdatedRelease == ~outdated
=============================================================================
