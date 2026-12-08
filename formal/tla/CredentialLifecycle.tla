-------------------------------- MODULE CredentialLifecycle --------------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS
    MaxCredentials,
    MaxCertificates,
    RotationMarkerGuard,
    VerifiedBeforeDisableGuard,
    FailureKeepsOldGuard,
    PrincipalMatchGuard,
    DecommissionFenceGuard,
    LastEnabledRevokeGuard,
    TransitionTableGuard,
    ReconcileGraceGuard,
    ReconcileEnabled

IntegrationStates == {"provisioning", "active", "error", "decommissioned"}
CredentialStates == {"requested", "issued", "enabled", "disabled", "revoked", "failed"}
IntegrationTransitions == {<<"provisioning", "active">>, <<"provisioning", "error">>, <<"provisioning", "decommissioned">>, <<"active", "error">>, <<"active", "decommissioned">>, <<"error", "active">>, <<"error", "decommissioned">>}
CredentialTransitions == {<<"requested", "issued">>, <<"requested", "failed">>, <<"requested", "revoked">>, <<"issued", "enabled">>, <<"issued", "failed">>, <<"issued", "revoked">>, <<"enabled", "disabled">>, <<"enabled", "revoked">>, <<"disabled", "revoked">>}
CertificateStates == {"active", "inactive", "revoked"}

CredentialIds == 1..MaxCredentials
CertificateIds == 1..MaxCertificates
NoCertificate == 0
LiveStates == {"requested", "issued", "enabled"}
PendingStates == {"requested", "issued"}
BackingStates == {"issued", "enabled"}

VARIABLES
    integration,
    credential,
    replaces,
    inFlight,
    certificate,
    recorded,
    issuing,
    events,
    connected,
    verified

vars == <<integration, credential, replaces, inFlight, certificate, recorded, issuing, events, connected, verified>>

Credentials == DOMAIN credential
Certificates == DOMAIN certificate
Enabled == {c \in Credentials : credential[c] = "enabled"}
Live == {c \in Credentials : credential[c] \in LiveStates}
Unused == CredentialIds \ Credentials
NextCredential == CHOOSE n \in Unused : \A m \in Unused : n <= m
WithCredential(n, s) == [c \in Credentials \cup {n} |-> IF c = n THEN s ELSE credential[c]]

Held(x) == \E c \in CredentialIds : issuing[c] = x
Backing(x) == \E c \in Credentials : recorded[c] = x /\ credential[c] \in BackingStates
Parked(x) == \E c \in Credentials : recorded[c] = x /\ credential[c] = "disabled"
Orphan(x) == x \in Certificates /\ certificate[x] = "active" /\ ~Held(x) /\ ~Backing(x)
ProviderTarget(x) == IF Backing(x) THEN "active" ELSE IF Parked(x) THEN "inactive" ELSE "revoked"

IntegrationAllows(from, to) == ~TransitionTableGuard \/ <<from, to>> \in IntegrationTransitions
CredentialAllows(from, to) == ~TransitionTableGuard \/ <<from, to>> \in CredentialTransitions
MarkerFree == ~RotationMarkerGuard \/ inFlight = {}
Claimants(x) == IF PrincipalMatchGuard THEN {c \in Credentials : recorded[c] = x} ELSE inFlight

Init ==
    /\ integration = "provisioning"
    /\ credential = [c \in {} |-> "requested"]
    /\ replaces = {}
    /\ inFlight = {}
    /\ certificate = [x \in {} |-> "active"]
    /\ recorded = [c \in CredentialIds |-> NoCertificate]
    /\ issuing = [c \in CredentialIds |-> NoCertificate]
    /\ events = {}
    /\ connected = {}
    /\ verified = {}

Enroll ==
    /\ integration \in {"provisioning", "error"}
    /\ Live = {}
    /\ MarkerFree
    /\ Unused # {}
    /\ credential' = WithCredential(NextCredential, "requested")
    /\ inFlight' = inFlight \cup {NextCredential}
    /\ UNCHANGED <<integration, replaces, certificate, recorded, issuing, events, connected, verified>>

Rotate(o) ==
    /\ integration = "active"
    /\ o \in Enabled
    /\ MarkerFree
    /\ Unused # {}
    /\ credential' = WithCredential(NextCredential, "requested")
    /\ replaces' = replaces \cup {<<NextCredential, o>>}
    /\ inFlight' = inFlight \cup {NextCredential}
    /\ UNCHANGED <<integration, certificate, recorded, issuing, events, connected, verified>>

CreateCertificate(c) ==
    /\ c \in Credentials
    /\ credential[c] = "requested"
    /\ integration # "decommissioned"
    /\ issuing[c] = NoCertificate
    /\ Cardinality(Certificates) < MaxCertificates
    /\ LET x == Cardinality(Certificates) + 1
       IN /\ certificate' = [y \in Certificates \cup {x} |-> IF y = x THEN "active" ELSE certificate[y]]
          /\ issuing' = [issuing EXCEPT ![c] = x]
    /\ UNCHANGED <<integration, credential, replaces, inFlight, recorded, events, connected, verified>>

RecordIssued(c) ==
    /\ issuing[c] # NoCertificate
    /\ issuing' = [issuing EXCEPT ![c] = NoCertificate]
    /\ IF credential[c] = "requested" /\ integration # "decommissioned" /\ CredentialAllows("requested", "issued")
       THEN /\ credential' = [credential EXCEPT ![c] = "issued"]
            /\ recorded' = [recorded EXCEPT ![c] = issuing[c]]
       ELSE UNCHANGED <<credential, recorded>>
    /\ UNCHANGED <<integration, replaces, inFlight, certificate, events, connected, verified>>

AbandonIssue(c) ==
    /\ issuing[c] # NoCertificate
    /\ issuing' = [issuing EXCEPT ![c] = NoCertificate]
    /\ UNCHANGED <<integration, credential, replaces, inFlight, certificate, recorded, events, connected, verified>>

Fail(c) ==
    /\ c \in Credentials
    /\ credential[c] \in PendingStates
    /\ CredentialAllows(credential[c], "failed")
    /\ LET dropped == IF FailureKeepsOldGuard THEN {} ELSE {o \in Enabled : <<c, o>> \in replaces}
       IN credential' = [d \in Credentials |-> IF d = c THEN "failed" ELSE IF d \in dropped THEN "disabled" ELSE credential[d]]
    /\ inFlight' = inFlight \ {c}
    /\ UNCHANGED <<integration, replaces, certificate, recorded, issuing, events, connected, verified>>

Connect(x) ==
    /\ x \in Certificates
    /\ certificate[x] = "active"
    /\ x \notin events
    /\ events' = events \cup {x}
    /\ connected' = connected \cup {x}
    /\ UNCHANGED <<integration, credential, replaces, inFlight, certificate, recorded, issuing, verified>>

EnableOnConnect(x, c) ==
    /\ x \in events
    /\ c \in Claimants(x)
    /\ credential[c] # "enabled"
    /\ CredentialAllows(credential[c], "enabled")
    /\ DecommissionFenceGuard => integration # "decommissioned"
    /\ credential' = [credential EXCEPT ![c] = "enabled"]
    /\ verified' = verified \cup {c}
    /\ integration' = IF integration \in {"provisioning", "error"} /\ IntegrationAllows(integration, "active") THEN "active" ELSE integration
    /\ UNCHANGED <<replaces, inFlight, certificate, recorded, issuing, events, connected>>

DropEvent(x) ==
    /\ x \in events
    /\ events' = events \ {x}
    /\ UNCHANGED <<integration, credential, replaces, inFlight, certificate, recorded, issuing, connected, verified>>

Complete(n) ==
    /\ n \in inFlight
    /\ IF VerifiedBeforeDisableGuard THEN credential[n] = "enabled" ELSE credential[n] \in LiveStates
    /\ LET retired == {o \in Enabled : <<n, o>> \in replaces /\ CredentialAllows("enabled", "disabled")}
       IN credential' = [d \in Credentials |-> IF d \in retired THEN "disabled" ELSE credential[d]]
    /\ inFlight' = inFlight \ {n}
    /\ UNCHANGED <<integration, replaces, certificate, recorded, issuing, events, connected, verified>>

Revoke(c) ==
    /\ c \in Credentials
    /\ credential[c] # "revoked"
    /\ CredentialAllows(credential[c], "revoked")
    /\ credential' = [credential EXCEPT ![c] = "revoked"]
    /\ inFlight' = inFlight \ {c}
    /\ integration' = IF LastEnabledRevokeGuard /\ integration = "active" /\ Enabled = {c} /\ IntegrationAllows("active", "error") THEN "error" ELSE integration
    /\ UNCHANGED <<replaces, certificate, recorded, issuing, events, connected, verified>>

Decommission ==
    /\ integration # "decommissioned"
    /\ IntegrationAllows(integration, "decommissioned")
    /\ integration' = "decommissioned"
    /\ UNCHANGED <<credential, replaces, inFlight, certificate, recorded, issuing, events, connected, verified>>

Reconcile(x) ==
    /\ ReconcileEnabled
    /\ x \in Certificates
    /\ ReconcileGraceGuard => ~Held(x)
    /\ certificate[x] # "revoked"
    /\ ProviderTarget(x) # "active"
    /\ ProviderTarget(x) # certificate[x]
    /\ certificate' = [certificate EXCEPT ![x] = ProviderTarget(x)]
    /\ UNCHANGED <<integration, credential, replaces, inFlight, recorded, issuing, events, connected, verified>>

Next ==
    \/ Enroll
    \/ Decommission
    \/ \E c \in CredentialIds :
        \/ Rotate(c)
        \/ CreateCertificate(c)
        \/ RecordIssued(c)
        \/ AbandonIssue(c)
        \/ Fail(c)
        \/ Complete(c)
        \/ Revoke(c)
    \/ \E x \in CertificateIds :
        \/ Connect(x)
        \/ DropEvent(x)
        \/ Reconcile(x)
        \/ \E c \in CredentialIds : EnableOnConnect(x, c)

Spec == Init /\ [][Next]_vars

FairSpec == Spec /\ \A x \in CertificateIds : WF_vars(Reconcile(x))

ActiveHasEnabled == integration = "active" => Enabled # {}

OldDisabledOnlyAfterNewVerified ==
    \A o \in Credentials : credential[o] = "disabled" => \E n \in verified : <<n, o>> \in replaces

FailedReplacementKeepsOld ==
    \A pair \in replaces :
        credential[pair[1]] = "failed" =>
            \/ credential[pair[2]] \in {"enabled", "revoked"}
            \/ \E n \in verified : <<n, pair[2]>> \in replaces

NoEnableOfUnverified == \A c \in Enabled : recorded[c] \in connected

AtMostTwoLiveCredentials == Cardinality(Live) <= 2

AtMostTwoEnabled == Cardinality(Enabled) <= 2

AtMostOneReplacementEnabled ==
    \A o, n1, n2 \in Credentials :
        (n1 # n2 /\ <<n1, o>> \in replaces /\ <<n2, o>> \in replaces) => ~(n1 \in Enabled /\ n2 \in Enabled)

RecordedCertificateActive ==
    \A c \in Credentials : credential[c] \in BackingStates => recorded[c] \in Certificates /\ certificate[recorded[c]] = "active"

NoCredentialEnabledAfterDecommission ==
    [][integration = "decommissioned" => \A c \in DOMAIN credential' : credential'[c] = "enabled" => c \in Enabled]_vars

TransitionsFollowTables ==
    [][/\ integration' # integration => <<integration, integration'>> \in IntegrationTransitions
       /\ \A c \in Credentials : credential'[c] # credential[c] => <<credential[c], credential'[c]>> \in CredentialTransitions]_vars

OrphanCertificatesEventuallyDisabled ==
    \A x \in CertificateIds : Orphan(x) ~> ~(x \in Certificates /\ certificate[x] = "active")

NeverEnabled == Enabled = {}
NeverRotated == \A c \in Credentials : credential[c] # "disabled"
NeverTwoEnabled == Cardinality(Enabled) < 2
NeverReplacementFailedKeepingOld == ~\E pair \in replaces : credential[pair[1]] = "failed" /\ credential[pair[2]] = "enabled"
NeverStaleOldEventDuringRotation == ~\E pair \in replaces : credential[pair[1]] = "issued" /\ recorded[pair[2]] \in events
NeverOrphan == \A x \in CertificateIds : ~Orphan(x)
NeverErrorAfterLastRevoke == integration # "error"
NeverDecommissionedWithEnabled == ~(integration = "decommissioned" /\ Enabled # {})

=============================================================================================
