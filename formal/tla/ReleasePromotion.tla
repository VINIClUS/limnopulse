-------------------------------- MODULE ReleasePromotion --------------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS
    NumTags,
    NumImages,
    FloorTag,
    EpochCheck,
    EnforceAncestry,
    CutoverGuard

ASSUME NumTags = 3

Tags == 1..NumTags
Roles == 1..2
InitialTag == 2
Epoch == <<<<1, 2>>, <<2, 1>>, <<2, 2>>>>
DeclaredFloor == <<<<0, 0>>, <<0, 0>>, <<2, 1>>>>

VARIABLES
    green,
    latest,
    published,
    building,
    signed,
    prTags,
    label,
    prod,
    synced,
    composeConsumer,
    desiredReplicas,
    k8sReplicas,
    active,
    unlabelledRegression

vars == <<green, latest, published, building, signed, prTags, label, prod, synced, composeConsumer, desiredReplicas, k8sReplicas, active, unlabelledRegression>>
pipelineVars == <<published, building, signed>>
promotionVars == <<prTags, label, prod>>
cutoverVars == <<composeConsumer, desiredReplicas, k8sReplicas>>
historyVars == <<active, unlabelledRegression>>

Init ==
    /\ green = {InitialTag}
    /\ latest = InitialTag
    /\ published = [t \in Tags |-> IF t = InitialTag THEN NumImages ELSE 0]
    /\ building = 0
    /\ signed = {InitialTag}
    /\ prTags = {}
    /\ label = FALSE
    /\ prod = InitialTag
    /\ synced = InitialTag
    /\ composeConsumer = TRUE
    /\ desiredReplicas = 0
    /\ k8sReplicas = 0
    /\ active = [r \in Roles |-> 0]
    /\ unlabelledRegression = FALSE

GreenRun(t) ==
    /\ t \notin green
    /\ green' = green \cup {t}
    /\ latest' = t
    /\ UNCHANGED <<pipelineVars, promotionVars, synced, cutoverVars, historyVars>>

StartBuild(t) ==
    /\ t = latest
    /\ t \notin signed
    /\ building = 0
    /\ published[t] < NumImages
    /\ building' = t
    /\ UNCHANGED <<green, latest, published, signed, promotionVars, synced, cutoverVars, historyVars>>

PublishImage ==
    /\ building # 0
    /\ published[building] < NumImages
    /\ published' = [published EXCEPT ![building] = @ + 1]
    /\ UNCHANGED <<green, latest, building, signed, promotionVars, synced, cutoverVars, historyVars>>

FinishBuild ==
    /\ building # 0
    /\ published[building] = NumImages
    /\ building' = 0
    /\ UNCHANGED <<green, latest, published, signed, promotionVars, synced, cutoverVars, historyVars>>

AbortBuild ==
    /\ building # 0
    /\ building' = 0
    /\ UNCHANGED <<green, latest, published, signed, promotionVars, synced, cutoverVars, historyVars>>

Sign(t) ==
    /\ building = 0
    /\ published[t] = NumImages
    /\ t \notin signed
    /\ signed' = signed \cup {t}
    /\ UNCHANGED <<green, latest, published, building, promotionVars, synced, cutoverVars, historyVars>>

OpenOrUpdatePr(t) ==
    /\ t = latest
    /\ t \in signed
    /\ t # prod
    /\ prTags # {t}
    /\ prTags' = {t}
    /\ UNCHANGED <<green, latest, pipelineVars, label, prod, synced, cutoverVars, historyVars>>

LabelRollback ==
    /\ prTags # {}
    /\ ~label
    /\ label' = TRUE
    /\ UNCHANGED <<green, latest, pipelineVars, prTags, prod, synced, cutoverVars, historyVars>>

RollbackAllowed(t) ==
    IF EpochCheck
    THEN \A r \in Roles : Epoch[t][r] >= active[r]
    ELSE t >= FloorTag

AncestryAllows(t) ==
    ~EnforceAncestry \/ t > prod \/ (label /\ RollbackAllowed(t))

Merge(t) ==
    /\ t \in prTags
    /\ t \in signed
    /\ AncestryAllows(t)
    /\ prod' = t
    /\ prTags' = {}
    /\ label' = FALSE
    /\ unlabelledRegression' = (unlabelledRegression \/ (t < prod /\ ~label))
    /\ active' = [r \in Roles |-> IF DeclaredFloor[t][r] > active[r] THEN DeclaredFloor[t][r] ELSE active[r]]
    /\ UNCHANGED <<green, latest, pipelineVars, synced, cutoverVars>>

ArgoSync ==
    /\ \/ synced # prod
       \/ k8sReplicas # desiredReplicas
    /\ synced' = prod
    /\ k8sReplicas' = desiredReplicas
    /\ UNCHANGED <<green, latest, pipelineVars, promotionVars, composeConsumer, desiredReplicas, historyVars>>

StopCompose ==
    /\ composeConsumer
    /\ composeConsumer' = FALSE
    /\ UNCHANGED <<green, latest, pipelineVars, promotionVars, synced, desiredReplicas, k8sReplicas, historyVars>>

ScaleUpK8s ==
    /\ desiredReplicas = 0
    /\ ~CutoverGuard \/ ~composeConsumer
    /\ desiredReplicas' = 1
    /\ UNCHANGED <<green, latest, pipelineVars, promotionVars, synced, composeConsumer, k8sReplicas, historyVars>>

ScaleDownK8s ==
    /\ desiredReplicas = 1
    /\ desiredReplicas' = 0
    /\ UNCHANGED <<green, latest, pipelineVars, promotionVars, synced, composeConsumer, k8sReplicas, historyVars>>

StartCompose ==
    /\ ~composeConsumer
    /\ ~CutoverGuard \/ (desiredReplicas = 0 /\ k8sReplicas = 0)
    /\ composeConsumer' = TRUE
    /\ UNCHANGED <<green, latest, pipelineVars, promotionVars, synced, desiredReplicas, k8sReplicas, historyVars>>

Next ==
    \/ \E t \in Tags : GreenRun(t)
    \/ \E t \in Tags : StartBuild(t)
    \/ PublishImage
    \/ FinishBuild
    \/ AbortBuild
    \/ \E t \in Tags : Sign(t)
    \/ \E t \in Tags : OpenOrUpdatePr(t)
    \/ LabelRollback
    \/ \E t \in Tags : Merge(t)
    \/ ArgoSync
    \/ StopCompose
    \/ ScaleUpK8s
    \/ ScaleDownK8s
    \/ StartCompose

Spec == Init /\ [][Next]_vars

TypeOk ==
    /\ green \subseteq Tags
    /\ latest \in green
    /\ published \in [Tags -> 0..NumImages]
    /\ building \in 0..NumTags
    /\ signed \subseteq Tags
    /\ prTags \subseteq Tags
    /\ label \in BOOLEAN
    /\ prod \in Tags
    /\ synced \in Tags
    /\ composeConsumer \in BOOLEAN
    /\ desiredReplicas \in 0..1
    /\ k8sReplicas \in 0..1
    /\ active \in [Roles -> 0..2]

SignedImpliesPublished ==
    \A t \in signed : published[t] = NumImages

NoUnpublishedReference ==
    /\ prTags \subseteq signed
    /\ prod \in signed
    /\ synced \in signed

PrCarriesExactlyOneTag ==
    /\ Cardinality(prTags) <= 1
    /\ label => prTags # {}

ProductionOnlyAdvances == ~unlabelledRegression

RollbackFloorHolds == \A r \in Roles : Epoch[prod][r] >= active[r]

AtMostOneIngestConsumer ==
    (IF composeConsumer THEN 1 ELSE 0) + k8sReplicas <= 1

=============================================================================
