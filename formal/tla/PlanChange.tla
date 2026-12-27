------------------------------ MODULE PlanChange ------------------------------
EXTENDS Naturals

CONSTANTS
    Requests,
    MaxLosses,
    Admission,
    DebtGuard,
    UpcomingGuard,
    DeclineGuard,
    ReplayGuard,
    Rollover,
    RunningGuard,
    EffectGuard,
    KeepGuard,
    PassedGuard,
    Recovery,
    LateWrites,
    QuietGuard,
    LeaseGuard,
    Settlement,
    AnswerGuard,
    RecordGuard,
    JoinGuard,
    TimingGuard

Plans == {"least", "base", "cheap", "middle", "dear"}
Steps == {
    "idle", "lost", "create", "update", "read", "compare", "release", "check", "charge",
    "done", "refuse", "closed", "outdated"
}
WriteSteps == {"create", "update", "release", "charge"}
ReadSteps == {"read", "compare", "check"}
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
    IF r \in {"down", "down-next"} THEN "cheap"
    ELSE IF r = "lower" THEN "least"
    ELSE IF r \in {"reused", "again"} THEN "middle"
    ELSE IF r \in {"up", "up-late", "up-next", "up-next-late"} THEN "dear"
    ELSE "base"
Now(r) == Target(r) = "dear"

Price(p) ==
    CASE p = "least" -> 0
      [] p = "cheap" -> 1
      [] p = "base" -> 2
      [] p = "middle" -> 3
      [] p = "dear" -> 4
Request(r) ==
    CASE r = "up-late" -> "up"
      [] r = "up-next-late" -> "up-next"
      [] r = "keep-late" -> "keep"
      [] OTHER -> r
Duplicate(r) == Request(r) # r
Key(r) == IF r = "reused" THEN "down" ELSE r
Keys == {Key(r) : r \in Requests}
Held == Admission = "held"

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
    slot,
    delayed,
    broken,
    seen,
    confirmed,
    unanswered,
    joined,
    passed,
    late,
    renewed

savedVars == <<savedUpdate, savedCharge, savedRelease>>
providerVars == <<plan, owed, attached, upcoming, carried, created, savedVars>>
reachVars == <<recovered, replayed, outdated>>
heldVars == <<slot, delayed, broken, seen, confirmed>>
periodVars == <<passed, late, renewed>>
vars == <<
    providerVars, step, sent, losses, applied, dropped, reachVars, heldVars, unanswered, joined,
    periodVars
>>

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
    /\ slot = "none"
    /\ delayed = {}
    /\ broken = {}
    /\ seen = [r \in Requests |-> "base"]
    /\ confirmed = "none"
    /\ unanswered = {}
    /\ joined = [r \in Requests |-> "none"]
    /\ passed = FALSE
    /\ late = [r \in Requests |-> FALSE]
    /\ renewed = {}

Lookup(table, name) == (CHOOSE pair \in table : pair[1] = name)[2]

Upcoming == IF attached = "none" THEN "none" ELSE upcoming[attached]
Past(r) == passed /\ r \notin renewed
Fresh(r) == Held /\ slot # r
Computed(r) ==
    IF Target(r) = plan THEN "keep"
    ELSE IF Price(Target(r)) > Price(plan) THEN "now"
    ELSE "period_end"
Shown(r) ==
    IF Now(r) THEN "now" ELSE IF Target(r) = "base" THEN "keep" ELSE "period_end"
Outdated(r) == TimingGuard /\ Fresh(r) /\ Computed(r) # Shown(r)
LateSituation(r) ==
    IF Now(r) THEN "late, date of the last period"
    ELSE IF EffectGuard /\ plan = Target(r) /\ Upcoming = "none" THEN "late, in effect"
    ELSE IF PassedGuard THEN "late, boundary passed"
    ELSE IF Price(Target(r)) < Price(plan) THEN "late, cheaper"
    ELSE IF DebtGuard /\ owed /\ plan # Target(r) THEN "late, owes"
    ELSE IF attached # "none" THEN "late, attached"
    ELSE "late, nothing attached"
Situation(r) ==
    IF Past(r) /\ ~Fresh(r) THEN LateSituation(r)
    ELSE IF Now(r) \/ (Held /\ passed /\ Computed(r) = "now")
    THEN IF DebtGuard /\ owed /\ plan # Target(r) THEN "now, owes"
         ELSE IF UpcomingGuard /\ Upcoming # "none" THEN "now, change upcoming"
         ELSE IF attached # "none" THEN "now, nothing upcoming"
         ELSE "now, nothing attached"
    ELSE IF plan = Target(r)
    THEN IF attached = "none" THEN "keep, nothing attached" ELSE "keep, attached"
    ELSE IF attached = "none" THEN "later, nothing attached" ELSE "later, attached"

InEffect(r) ==
    IF Now(r) THEN plan = Target(r)
    ELSE Upcoming = Target(r)
         \/ (Upcoming = "none" /\ (Held \/ attached = "none" \/ passed) /\ plan = Target(r))

Waiting(r) == step[r] \in {"idle", "lost"}
HasAnswer(r) == step[r] \in {"done", "closed"} \/ (step[r] = "refuse" /\ ~Held)
AnsweredBefore(r) ==
    \E other \in Requests : other # r /\ Request(other) = Request(r) /\ HasAnswer(other)
Answered(r) == HasAnswer(r) \/ AnsweredBefore(r) \/ step[r] = "outdated"
MayOpen(r) ==
    /\ joined[r] = "none"
    /\ Duplicate(r) => r \in unanswered
    /\ AnswerGuard => ~AnsweredBefore(r)
Running(r) == step[r] \in WriteSteps \cup ReadSteps

Stalled(r) == \E write \in delayed : write[1] = r /\ write[2] = "worker"
Free(r) == \A other \in Requests : ~Running(other)
Admitted(r) ==
    CASE Admission = "free" -> TRUE
      [] Admission = "serial" -> Free(r)
      [] Held -> Free(r) /\ slot \in {"none", r}
Confirm(r) == confirmed' = IF step'[r] = "done" THEN r ELSE confirmed
Renew(r) == renewed' = IF Fresh(r) /\ passed THEN renewed \cup {r} ELSE renewed
FreeSlot(r) == slot' = IF step'[r] = "done" THEN "none" ELSE slot

Lose(r) ==
    /\ losses < MaxLosses
    /\ losses' = losses + 1
    /\ step' = [step EXCEPT ![r] = "lost"]
Answer(r, next) ==
    \/ step' = [step EXCEPT ![r] = next] /\ UNCHANGED losses
    \/ Lose(r)

ReadNoAnswer(r) ==
    /\ Duplicate(r)
    /\ r \notin unanswered
    /\ ~Answered(r)
    /\ unanswered' = unanswered \cup {r}
    /\ UNCHANGED <<providerVars, step, sent, losses, applied, dropped, reachVars, heldVars>>
    /\ UNCHANGED <<joined, periodVars>>

Join(r, other) ==
    /\ Held
    /\ step[r] = "idle"
    /\ joined[r] = "none"
    /\ ~AnsweredBefore(r)
    /\ Request(other) # Request(r)
    /\ Target(other) = Target(r)
    /\ HasAnswer(other)
    /\ JoinGuard /\ step[other] = "done" => InEffect(r)
    /\ joined' = [joined EXCEPT ![r] = step[other]]
    /\ UNCHANGED <<providerVars, step, sent, losses, applied, dropped, reachVars, heldVars>>
    /\ UNCHANGED <<unanswered, periodVars>>

IsOpen(r) == slot # "none" /\ Request(slot) = Request(r)
StoredAnswer(r) ==
    LET other == CHOOSE o \in Requests : o # r /\ Request(o) = Request(r) /\ HasAnswer(o)
    IN step[other]
Record(r) ==
    LET answer == IF AnsweredBefore(r) THEN StoredAnswer(r) ELSE joined[r]
        accepted == AnsweredBefore(r) \/ ~RecordGuard \/ ~IsOpen(r) IN
    /\ joined[r] # "none"
    /\ joined' = [joined EXCEPT ![r] = "none"]
    /\ step' = IF accepted THEN [step EXCEPT ![r] = answer] ELSE step
    /\ applied' = IF accepted /\ answer = "done" THEN applied \cup {r} ELSE applied
    /\ UNCHANGED <<providerVars, sent, losses, dropped, reachVars, heldVars>>
    /\ UNCHANGED <<unanswered, periodVars>>

Start(r) ==
    LET first ==
            IF Outdated(r) THEN "outdated"
            ELSE IF Held /\ InEffect(r) THEN "done"
            ELSE Lookup(FirstSteps \cup UnguardedSteps, Situation(r)) IN
    /\ Waiting(r)
    /\ MayOpen(r)
    /\ r \notin broken
    /\ Admitted(r)
    /\ LeaseGuard => ~Stalled(r)
    /\ step' = [step EXCEPT ![r] = first]
    /\ sent' = [sent EXCEPT ![r] =
           IF attached = "none" THEN <<>> ELSE <<attached, Target(r), carried[attached]>>]
    /\ applied' = IF first = "done" THEN applied \cup {r} ELSE applied
    /\ seen' = [seen EXCEPT ![r] = plan]
    /\ slot' = IF Held /\ first \notin {"done", "outdated"} THEN r ELSE "none"
    /\ Renew(r)
    /\ late' = [late EXCEPT ![r] =
           IF Fresh(r) THEN passed /\ ~Now(r) /\ Computed(r) = "now" ELSE Past(r)]
    /\ UNCHANGED passed
    /\ Confirm(r)
    /\ UNCHANGED <<providerVars, losses, dropped, reachVars, delayed, broken>>

NeverSent(r) ==
    /\ Running(r)
    /\ Lose(r)
    /\ delayed' =
           IF LateWrites /\ step[r] \in WriteSteps
           THEN delayed \cup {<<r, step[r], sent[r], seen[r]>>}
           ELSE delayed
    /\ UNCHANGED <<providerVars, sent, applied, dropped, reachVars>>
    /\ UNCHANGED <<slot, broken, seen, confirmed, periodVars>>

Stall(r) ==
    /\ LateWrites
    /\ Waiting(r)
    /\ MayOpen(r)
    /\ r \notin broken
    /\ Admitted(r)
    /\ ~Stalled(r)
    /\ ~Outdated(r)
    /\ Lose(r)
    /\ Renew(r)
    /\ delayed' = delayed \cup {<<r, "worker">>}
    /\ slot' = IF Held THEN r ELSE slot
    /\ UNCHANGED <<providerVars, sent, applied, dropped, reachVars, broken, seen, confirmed>>
    /\ UNCHANGED <<passed, late>>

SaveFailure(r) ==
    /\ Held
    /\ Running(r)
    /\ Lose(r)
    /\ broken' = broken \cup {r}
    /\ UNCHANGED <<providerVars, sent, applied, dropped, reachVars>>
    /\ UNCHANGED <<slot, delayed, seen, confirmed, periodVars>>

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
    /\ UNCHANGED <<reachVars, heldVars, periodVars>>

Stored(r) ==
    LET schedule == sent[r][1] IN
    IF attached # schedule THEN "not running"
    ELSE IF upcoming[schedule] = Target(r) THEN "same change stored"
    ELSE IF RunningGuard /\ Past(r) /\ plan = Target(r) THEN "same change stored"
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
            /\ UNCHANGED <<plan, upcoming, carried, savedUpdate, applied, recovered, outdated>>
       ELSE IF savedUpdate[key] # <<>>
       THEN /\ Answer(r, AfterAConflict)
            /\ UNCHANGED <<plan, upcoming, carried, savedUpdate, applied, reachVars>>
       ELSE IF attached # schedule \/ Past(r)
       THEN /\ step' = [step EXCEPT ![r] = "refuse"]
            /\ UNCHANGED <<plan, upcoming, carried, savedUpdate, losses, applied, reachVars>>
       ELSE /\ plan' = seen[r]
            /\ upcoming' = [upcoming EXCEPT ![schedule] = Target(r)]
            /\ carried' = [carried EXCEPT ![schedule] = TRUE]
            /\ savedUpdate' = [savedUpdate EXCEPT ![key] = sent[r]]
            /\ applied' = applied \cup {r}
            /\ Answer(r, "read")
            /\ UNCHANGED reachVars
    /\ FreeSlot(r)
    /\ Confirm(r)
    /\ UNCHANGED <<owed, attached, created, savedCharge, savedRelease, sent, dropped>>
    /\ UNCHANGED <<delayed, broken, seen, periodVars>>

ReadBack(r) ==
    /\ step[r] \in {"read", "compare"}
    /\ Answer(r, Lookup(Recoveries, Stored(r)))
    /\ recovered' = (recovered \/ (step[r] = "compare" /\ step'[r] = "done"))
    /\ FreeSlot(r)
    /\ Confirm(r)
    /\ UNCHANGED <<providerVars, sent, applied, dropped, replayed, outdated>>
    /\ UNCHANGED <<delayed, broken, seen, periodVars>>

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
    /\ FreeSlot(r)
    /\ Confirm(r)
    /\ UNCHANGED <<sent, recovered, replayed, delayed, broken, seen, periodVars>>

Check(r) ==
    /\ step[r] = "check"
    /\ Answer(r, IF plan = Target(r) THEN "done" ELSE "refuse")
    /\ FreeSlot(r)
    /\ Confirm(r)
    /\ UNCHANGED <<providerVars, sent, applied, dropped, reachVars>>
    /\ UNCHANGED <<delayed, broken, seen, periodVars>>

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
    /\ FreeSlot(r)
    /\ Confirm(r)
    /\ UNCHANGED <<sent, dropped, reachVars, delayed, broken, seen, periodVars>>

Quiet(r) == \A write \in delayed : write[1] # r
Settle(r) ==
    /\ Settlement
    /\ Held
    /\ slot = r
    /\ step[r] \in {"lost", "refuse"}
    /\ LeaseGuard => ~Stalled(r)
    /\ IF InEffect(r)
       THEN step' = [step EXCEPT ![r] = "done"]
       ELSE /\ QuietGuard => Quiet(r)
            /\ step' = [step EXCEPT ![r] = "closed"]
    /\ slot' = "none"
    /\ applied' = IF InEffect(r) THEN applied \cup {r} ELSE applied
    /\ Confirm(r)
    /\ UNCHANGED <<providerVars, sent, losses, dropped, reachVars, delayed, broken, seen>>
    /\ UNCHANGED periodVars

LandUpdate(r, schedule, price) ==
    IF savedUpdate[Key(r)] = <<>> /\ attached = schedule /\ schedule # "none" /\ ~Past(r)
    THEN /\ plan' = price
         /\ upcoming' = [upcoming EXCEPT ![schedule] = Target(r)]
         /\ carried' = [carried EXCEPT ![schedule] = TRUE]
         /\ savedUpdate' =
                [savedUpdate EXCEPT ![Key(r)] = <<schedule, Target(r), carried[schedule]>>]
         /\ UNCHANGED <<attached, created, savedCharge, savedRelease>>
    ELSE UNCHANGED providerVars
LandCreate(r) ==
    IF Key(r) \notin created /\ attached = "none"
    THEN /\ attached' = Key(r)
         /\ created' = created \cup {Key(r)}
         /\ UNCHANGED <<plan, upcoming, carried, savedVars>>
    ELSE UNCHANGED providerVars
LandRelease(r, schedule) ==
    IF savedRelease[Key(r)] = "none" /\ attached = schedule /\ schedule # "none"
    THEN /\ attached' = "none"
         /\ savedRelease' = [savedRelease EXCEPT ![Key(r)] = schedule]
         /\ UNCHANGED <<plan, upcoming, carried, created, savedUpdate, savedCharge>>
    ELSE UNCHANGED providerVars
LandCharge(r) ==
    IF savedCharge[Key(r)] = "none"
    THEN /\ plan' = Target(r)
         /\ savedCharge' = [savedCharge EXCEPT ![Key(r)] = "paid"]
         /\ UNCHANGED <<attached, upcoming, carried, created, savedUpdate, savedRelease>>
    ELSE UNCHANGED providerVars
LandWorker(r) ==
    LET first == IF InEffect(r) THEN "done" ELSE Lookup(FirstSteps \cup UnguardedSteps, Situation(r)) IN
    CASE first = "create" -> LandCreate(r)
      [] first = "update" -> LandUpdate(r, attached, plan)
      [] first = "release" -> LandRelease(r, attached)
      [] first = "charge" -> LandCharge(r)
      [] OTHER -> UNCHANGED providerVars
Land(write) ==
    LET r == write[1] IN
    /\ write \in delayed
    /\ delayed' = delayed \ {write}
    /\ CASE write[2] = "worker" -> LandWorker(r)
         [] write[2] = "create" -> LandCreate(r)
         [] write[2] = "update" -> LandUpdate(r, write[3][1], write[4])
         [] write[2] = "release" -> LandRelease(r, write[3][1])
         [] write[2] = "charge" -> LandCharge(r)
    /\ UNCHANGED owed
    /\ applied' = IF providerVars' # providerVars THEN applied \cup {r} ELSE applied
    /\ UNCHANGED <<step, sent, losses, dropped, reachVars, slot, broken, seen, confirmed>>
    /\ UNCHANGED periodVars

Boundary ==
    /\ Rollover
    /\ ~passed
    /\ passed' = TRUE
    /\ plan' = IF Upcoming = "none" THEN plan ELSE Upcoming
    /\ attached' = IF Upcoming = "none" THEN "none" ELSE attached
    /\ upcoming' = [k \in Keys |-> IF k = attached THEN "none" ELSE upcoming[k]]
    /\ UNCHANGED <<owed, carried, created, savedVars, step, sent, losses, applied, dropped>>
    /\ UNCHANGED <<reachVars, heldVars, unanswered, joined, late, renewed>>

Next ==
    \/ Boundary
    \/ \E r \in Requests : ReadNoAnswer(r) \/ Record(r)
    \/ \E r, other \in Requests : Join(r, other)
    \/ /\ \/ \E r \in Requests :
              \/ Start(r) \/ NeverSent(r) \/ Stall(r) \/ SaveFailure(r)
              \/ Create(r) \/ Update(r) \/ ReadBack(r) \/ Release(r) \/ Check(r)
              \/ Charge(r) \/ Settle(r)
          \/ \E write \in delayed : Land(write)
       /\ UNCHANGED <<unanswered, joined>>

Spec == Init /\ [][Next]_vars
Progress ==
    /\ \/ \E r \in Requests :
             \/ Start(r) \/ Create(r) \/ Update(r) \/ ReadBack(r) \/ Release(r) \/ Check(r)
             \/ Charge(r) \/ Settle(r)
       \/ \E write \in delayed : Land(write)
    /\ UNCHANGED <<unanswered, joined>>
FairSpec ==
    /\ Spec
    /\ WF_vars(Progress)
    /\ \A r \in Requests : WF_vars(Record(r)) /\ WF_vars(ReadNoAnswer(r))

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
    /\ slot \in Requests \cup {"none"}
    /\ broken \subseteq Requests
    /\ seen \in [Requests -> Plans]
    /\ confirmed \in Requests \cup {"none"}
    /\ unanswered \subseteq Requests
    /\ joined \in [Requests -> {"none", "done", "closed"}]
    /\ passed \in BOOLEAN
    /\ late \in [Requests -> BOOLEAN]
    /\ renewed \subseteq Requests

AConfirmedChangeWasApplied == \A r \in Requests : step[r] = "done" => r \in applied
Confirms(r) == step[r] # "done" /\ step'[r] = "done" /\ joined[r] = "none"
AConfirmedChangeIsInEffect == [][\A r \in Requests : Confirms(r) => InEffect(r)']_vars
AJoinedChangeIsInEffect ==
    [][\A r \in Requests : joined[r] = "none" /\ joined'[r] = "done" => InEffect(r)]_vars

Refuses(r) == step[r] # "refuse" /\ step'[r] = "refuse"
AChangeInEffectIsNotRefused ==
    [][\A r \in Requests :
        Refuses(r) /\ ~Now(r) /\ r \in applied /\ step[r] # "release" => ~InEffect(r)']_vars
NoUpgradeInDebt == plan = "dear" => ~owed
NoScheduledChangeIsDropped == ~dropped
NoRequestForThePeriodEndIsCharged == \A r \in Requests : step[r] = "charge" => Now(r)
OnlyARequestForNowIsPaid ==
    \A k \in Keys : savedCharge[k] = "paid" => \E r \in Requests : Key(r) = k /\ Now(r)
AnOutdatedRequestWritesNothing ==
    [][\A r \in Requests :
        step[r] # "outdated" /\ step'[r] = "outdated" => UNCHANGED <<providerVars, slot>>]_vars
ADeclinedUpgradeChangesNothing ==
    \A k \in Keys :
        savedCharge[k] = "declined" /\ plan = Target(k) =>
            \E other \in Keys :
                savedCharge[other] = "paid" /\ Target(other) = plan /\ Request(other) # Request(k)

APaidUpgradeStays == [][plan = "dear" /\ passed' = passed => plan' = "dear"]_vars
TheConfirmedChangeStays == slot = "none" /\ confirmed # "none" => InEffect(confirmed)
AppliedByAnotherRequest(r) ==
    \E other \in applied : Request(other) # Request(r) /\ Target(other) = Target(r)
ARefusedChangeIsNotInEffect ==
    \A r \in Requests :
        step[r] = "closed" /\ Now(r) /\ ~AppliedByAnotherRequest(r) => plan # Target(r)

AnAnsweredRequestWritesNothing ==
    [][\A r \in Requests :
        AnsweredBefore(r) /\ step'[r] # step[r] => UNCHANGED providerVars]_vars

EveryChangeIsAnswered == \A r \in Requests : <>Answered(r)
ALostAnswerIsRecovered == \A r \in Requests : <>(step[r] = "done")

NeverRecovered == ~recovered
NeverReplayed == ~replayed
NeverReadBackAfterTheBoundary ==
    [][\A r \in Requests : step[r] = "read" /\ passed => ~Confirms(r)]_vars
NeverOutdatedByTheBoundary == ~\E r \in Requests : step[r] = "outdated" /\ r \in renewed
NeverUpgradedAfterARelease ==
    ~\E r \in Requests : step[r] = "done" /\ Now(r) /\ savedRelease[Key(r)] # "none"
NeverRefusedByAnOutdatedRelease == ~outdated
NeverSettledInEffect ==
    ~\E r \in Requests : step[r] = "done" /\ r \in broken
NeverClosedAfterALoss == ~\E r \in broken : step[r] = "closed"
NeverRecordedWhileOpen ==
    ~\E r \in Requests : joined[r] # "none" /\ IsOpen(r)
NeverReadBeforeTheAnswer == ~\E r \in unanswered : AnsweredBefore(r)
NeverLandedForTheHolder ==
    ~\E r \in Requests : slot = r /\ step[r] = "lost" /\ delayed = {} /\ r \in applied
=============================================================================
