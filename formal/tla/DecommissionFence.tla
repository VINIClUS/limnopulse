--------------------------------- MODULE DecommissionFence ---------------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS
    Messages,
    Commands,
    ConditionalAcceptGuard,
    ReReadBeforeCallGuard,
    ConditionalIssueGuard,
    ConditionalEnableGuard,
    TransitionTableGuard,
    HistoryGuard,
    SweepCoversInFlight,
    SweepRepeats

IntegrationStates == {"provisioning", "active", "error", "decommissioned"}
CredentialStates == {"requested", "issued", "enabled", "disabled", "revoked", "failed"}
IntegrationTransitions == {<<"provisioning", "active">>, <<"provisioning", "error">>, <<"provisioning", "decommissioned">>, <<"active", "error">>, <<"active", "decommissioned">>, <<"error", "active">>, <<"error", "decommissioned">>}
CredentialTransitions == {<<"requested", "issued">>, <<"requested", "failed">>, <<"requested", "revoked">>, <<"issued", "enabled">>, <<"issued", "failed">>, <<"issued", "revoked">>, <<"enabled", "disabled">>, <<"enabled", "revoked">>, <<"disabled", "revoked">>}

MessagePhases == {"unsent", "queued", "checked", "written", "accepted", "fenced"}
CommandPhases == {"queued", "checked", "fenced", "done"}
CertificatePhases == {"none", "active", "revoked"}
SweepPhases == {"idle", "pending", "done"}
ProviderCalls == 2
LiveStates == {"requested", "issued", "enabled"}
HistoryRows == {"device", "device_integration"}
Rows == HistoryRows \cup {"thing"}

VARIABLES
    integration,
    message,
    points,
    pointsAfterCommit,
    command,
    calls,
    callsAfterCommit,
    issuedAfterCommit,
    credential,
    certificate,
    attached,
    events,
    stored,
    sweep

vars == <<integration, message, points, pointsAfterCommit, command, calls, callsAfterCommit, issuedAfterCommit, credential, certificate, attached, events, stored, sweep>>
ingestVars == <<message, points, pointsAfterCommit>>
provisioningVars == <<command, calls, callsAfterCommit, issuedAfterCommit, credential, certificate, attached, events>>

Decommissioned == integration = "decommissioned"
IntegrationAllows(from, to) == ~TransitionTableGuard \/ <<from, to>> \in IntegrationTransitions
CredentialAllows(from, to) == ~TransitionTableGuard \/ <<from, to>> \in CredentialTransitions
SweepTargets == IF SweepCoversInFlight THEN LiveStates ELSE {"enabled"}
Dirty == \E k \in Commands : credential[k] \in SweepTargets \/ certificate[k] = "active" \/ attached[k]

Init ==
    /\ integration = "active"
    /\ message = [m \in Messages |-> "unsent"]
    /\ points = {}
    /\ pointsAfterCommit = {}
    /\ command = [k \in Commands |-> "queued"]
    /\ calls = [k \in Commands |-> 0]
    /\ callsAfterCommit = [k \in Commands |-> 0]
    /\ issuedAfterCommit = {}
    /\ credential = [k \in Commands |-> "requested"]
    /\ certificate = [k \in Commands |-> "none"]
    /\ attached = [k \in Commands |-> FALSE]
    /\ events = {}
    /\ stored = Rows
    /\ sweep = "idle"

ChangeIntegration(s) ==
    /\ s \in {"active", "error"}
    /\ s # integration
    /\ IntegrationAllows(integration, s)
    /\ integration' = s
    /\ UNCHANGED <<ingestVars, provisioningVars, stored, sweep>>

Decommission ==
    /\ ~Decommissioned
    /\ IntegrationAllows(integration, "decommissioned")
    /\ integration' = "decommissioned"
    /\ sweep' = "pending"
    /\ UNCHANGED <<ingestVars, provisioningVars, stored>>

Arrive(m) ==
    /\ message[m] = "unsent"
    /\ message' = [message EXCEPT ![m] = "queued"]
    /\ UNCHANGED <<integration, points, pointsAfterCommit, provisioningVars, stored, sweep>>

IngestCheck(m) ==
    /\ message[m] = "queued"
    /\ integration \in {"active", "decommissioned"}
    /\ message' = [message EXCEPT ![m] = IF Decommissioned THEN "fenced" ELSE "checked"]
    /\ UNCHANGED <<integration, points, pointsAfterCommit, provisioningVars, stored, sweep>>

WritePoint(m) ==
    /\ message[m] = "checked"
    /\ message' = [message EXCEPT ![m] = "written"]
    /\ points' = points \cup {m}
    /\ pointsAfterCommit' = IF Decommissioned THEN pointsAfterCommit \cup {m} ELSE pointsAfterCommit
    /\ UNCHANGED <<integration, provisioningVars, stored, sweep>>

Accept(m) ==
    /\ message[m] = "written"
    /\ message' = [message EXCEPT ![m] =
            IF ~ConditionalAcceptGuard \/ integration = "active" THEN "accepted"
            ELSE IF Decommissioned THEN "fenced"
            ELSE "queued"]
    /\ UNCHANGED <<integration, points, pointsAfterCommit, provisioningVars, stored, sweep>>

RedeliverMessage(m) ==
    /\ message[m] \in {"checked", "written"}
    /\ message' = [message EXCEPT ![m] = "queued"]
    /\ UNCHANGED <<integration, points, pointsAfterCommit, provisioningVars, stored, sweep>>

ProvisionCheck(k) ==
    /\ command[k] = "queued"
    /\ command' = [command EXCEPT ![k] = IF Decommissioned THEN "fenced" ELSE "checked"]
    /\ UNCHANGED <<integration, ingestVars, calls, callsAfterCommit, issuedAfterCommit, credential, certificate, attached, events, stored, sweep>>

ProvisionCall(k) ==
    /\ command[k] = "checked"
    /\ calls[k] < ProviderCalls
    /\ calls' = [calls EXCEPT ![k] = @ + 1]
    /\ IF calls[k] = 0
       THEN /\ certificate' = [certificate EXCEPT ![k] = "active"]
            /\ UNCHANGED attached
       ELSE /\ attached' = [attached EXCEPT ![k] = TRUE]
            /\ UNCHANGED certificate
    /\ callsAfterCommit' = IF Decommissioned THEN [callsAfterCommit EXCEPT ![k] = @ + 1] ELSE callsAfterCommit
    /\ command' = IF ReReadBeforeCallGuard THEN [command EXCEPT ![k] = "queued"] ELSE command
    /\ UNCHANGED <<integration, ingestVars, issuedAfterCommit, credential, events, stored, sweep>>

ProvisionCommit(k) ==
    /\ command[k] = "checked"
    /\ calls[k] = ProviderCalls
    /\ IF /\ credential[k] = "requested"
          /\ CredentialAllows("requested", "issued")
          /\ ConditionalIssueGuard => ~Decommissioned
       THEN /\ credential' = [credential EXCEPT ![k] = "issued"]
            /\ command' = [command EXCEPT ![k] = "done"]
            /\ issuedAfterCommit' = IF Decommissioned THEN issuedAfterCommit \cup {k} ELSE issuedAfterCommit
       ELSE /\ command' = [command EXCEPT ![k] = "fenced"]
            /\ UNCHANGED <<credential, issuedAfterCommit>>
    /\ UNCHANGED <<integration, ingestVars, calls, callsAfterCommit, certificate, attached, events, stored, sweep>>

RedeliverCommand(k) ==
    /\ command[k] = "checked"
    /\ command' = [command EXCEPT ![k] = "queued"]
    /\ UNCHANGED <<integration, ingestVars, calls, callsAfterCommit, issuedAfterCommit, credential, certificate, attached, events, stored, sweep>>

Connect(k) ==
    /\ certificate[k] = "active"
    /\ attached[k]
    /\ k \notin events
    /\ events' = events \cup {k}
    /\ UNCHANGED <<integration, ingestVars, command, calls, callsAfterCommit, issuedAfterCommit, credential, certificate, attached, stored, sweep>>

EnableOnConnect(k) ==
    /\ k \in events
    /\ credential[k] # "enabled"
    /\ CredentialAllows(credential[k], "enabled")
    /\ ConditionalEnableGuard => ~Decommissioned
    /\ credential' = [credential EXCEPT ![k] = "enabled"]
    /\ UNCHANGED <<integration, ingestVars, command, calls, callsAfterCommit, issuedAfterCommit, certificate, attached, events, stored, sweep>>

DropEvent(k) ==
    /\ k \in events
    /\ events' = events \ {k}
    /\ UNCHANGED <<integration, ingestVars, command, calls, callsAfterCommit, issuedAfterCommit, credential, certificate, attached, stored, sweep>>

SweepPass ==
    /\ Decommissioned
    /\ \/ sweep = "pending"
       \/ SweepRepeats /\ sweep = "done" /\ Dirty
    /\ credential' = [k \in Commands |->
            IF credential[k] \in SweepTargets /\ CredentialAllows(credential[k], "revoked") THEN "revoked" ELSE credential[k]]
    /\ certificate' = [k \in Commands |-> IF certificate[k] = "active" THEN "revoked" ELSE certificate[k]]
    /\ attached' = [k \in Commands |-> FALSE]
    /\ sweep' = "done"
    /\ UNCHANGED <<integration, ingestVars, command, calls, callsAfterCommit, issuedAfterCommit, events, stored>>

Purge(r) ==
    /\ Decommissioned
    /\ r \in stored
    /\ HistoryGuard => r \notin HistoryRows
    /\ stored' = stored \ {r}
    /\ UNCHANGED <<integration, ingestVars, provisioningVars, sweep>>

PurgeObservation(m) ==
    /\ ~HistoryGuard
    /\ Decommissioned
    /\ m \in points
    /\ points' = points \ {m}
    /\ UNCHANGED <<integration, message, pointsAfterCommit, provisioningVars, stored, sweep>>

Next ==
    \/ Decommission
    \/ \E s \in IntegrationStates : ChangeIntegration(s)
    \/ \E m \in Messages :
        \/ Arrive(m)
        \/ IngestCheck(m)
        \/ WritePoint(m)
        \/ Accept(m)
        \/ RedeliverMessage(m)
        \/ PurgeObservation(m)
    \/ \E k \in Commands :
        \/ ProvisionCheck(k)
        \/ ProvisionCall(k)
        \/ ProvisionCommit(k)
        \/ RedeliverCommand(k)
        \/ Connect(k)
        \/ EnableOnConnect(k)
        \/ DropEvent(k)
    \/ SweepPass
    \/ \E r \in Rows : Purge(r)

Spec == Init /\ [][Next]_vars

FairSpec == Spec /\ WF_vars(SweepPass)

NoAcceptAfterDecommissionCommit ==
    [][Decommissioned => \A m \in Messages : message'[m] = "accepted" => message[m] = "accepted"]_vars

LatePointsNeverAccepted == \A m \in pointsAfterCommit : message[m] # "accepted"

QueuedProvisioningFenced == \A k \in Commands : callsAfterCommit[k] <= 1 /\ k \notin issuedAfterCommit

NoEnableAfterDecommission ==
    [][Decommissioned => \A k \in Commands : credential'[k] = "enabled" => credential[k] = "enabled"]_vars

DecommissionTerminal == [][Decommissioned => integration' = "decommissioned"]_vars

HistoryRetained == [][HistoryRows \cap stored \subseteq stored' /\ points \subseteq points']_vars

TransitionsFollowTables ==
    [][/\ integration' # integration => <<integration, integration'>> \in IntegrationTransitions
       /\ \A k \in Commands : credential'[k] # credential[k] => <<credential[k], credential'[k]>> \in CredentialTransitions]_vars

DecommissionCleansInFlight == Decommissioned ~> \A k \in Commands : credential[k] \notin LiveStates

DecommissionLeavesNoActiveCertificate == Decommissioned ~> [](\A k \in Commands : certificate[k] # "active")

NoPointWrittenAfterCommit == pointsAfterCommit = {}
NeverAccepted == \A m \in Messages : message[m] # "accepted"
NeverFencedAfterPointWrite == ~\E m \in Messages : message[m] = "fenced" /\ m \in points
NeverProviderCallAfterCommit == \A k \in Commands : callsAfterCommit[k] = 0
NeverEnabled == \A k \in Commands : credential[k] # "enabled"
NeverIssueFencedAtCommit == ~\E k \in Commands : command[k] = "fenced" /\ calls[k] = ProviderCalls
NeverActiveCertificateAfterSweep == ~(sweep = "done" /\ \E k \in Commands : certificate[k] = "active")

=============================================================================================
