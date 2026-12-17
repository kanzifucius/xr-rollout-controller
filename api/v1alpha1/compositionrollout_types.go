/*
Copyright 2026 Ricardo Pinto.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// Condition and phase constants for CompositionRollout status.
const (
	ConditionProgressing      = "Progressing"
	ConditionAwaitingApproval = "AwaitingApproval"
	ConditionPaused           = "Paused"
	ConditionSucceeded        = "Succeeded"
	ConditionReady            = "Ready"

	PhaseIdle             RolloutPhase = "Idle"
	PhaseCanarying        RolloutPhase = "Canarying"
	PhaseSoaking          RolloutPhase = "Soaking"
	PhaseAwaitingApproval RolloutPhase = "AwaitingApproval"
	PhasePromoting        RolloutPhase = "Promoting"
	PhasePaused           RolloutPhase = "Paused"
	PhaseCompleted        RolloutPhase = "Completed"
	PhaseAborted          RolloutPhase = "Aborted"

	DryRunStageCanary DryRunStage = "Canary"
	DryRunStageWave   DryRunStage = "Wave"

	CanaryStrategyLabelSelector CanaryStrategy = "LabelSelector"
	CanaryStrategyCount         CanaryStrategy = "Count"
	CanaryStrategyPercent       CanaryStrategy = "Percent"

	OrderingOwnerTree Ordering = "OwnerTree"
	OrderingFlat      Ordering = "Flat"

	PromotionAutoPromote    PromotionPolicy = "AutoPromote"
	PromotionManualApproval PromotionPolicy = "ManualApproval"

	NewRevisionRestart NewRevisionPolicy = "Restart"
	NewRevisionQueue   NewRevisionPolicy = "Queue"

	TriggerStart   TriggerAction = "Start"
	TriggerApprove TriggerAction = "Approve"
	TriggerResume  TriggerAction = "Resume"
	TriggerAbort   TriggerAction = "Abort"

	PauseReasonCanaryUnhealthy        = "CanaryUnhealthy"
	PauseReasonWaveUnhealthy          = "WaveUnhealthy"
	PauseReasonStabilisationTimeout   = "StabilisationTimeout"
	PauseReasonPatchFailed            = "PatchFailed"
	PauseReasonCanarySetEmpty         = "CanarySetEmpty"
	PauseReasonSuspended              = "Suspended"
	PauseReasonOverlap                = "CompositionOverlap"
	PauseReasonTargetRevisionGone     = "TargetRevisionGone"
	PauseReasonSchemaChange           = "SchemaChange"
	PauseReasonCredentialUnavailable  = "CredentialUnavailable"
	PauseReasonCredentialDenied       = "CredentialDenied"
	PauseReasonCompositionUnavailable = "CompositionUnavailable"

	NotificationStageIdle             NotificationStage = "Idle"
	NotificationStageCanarying        NotificationStage = "Canarying"
	NotificationStageSoaking          NotificationStage = "Soaking"
	NotificationStageAwaitingApproval NotificationStage = "AwaitingApproval"
	NotificationStagePromoting        NotificationStage = "Promoting"
	NotificationStagePaused           NotificationStage = "Paused"
	NotificationStageCompleted        NotificationStage = "Completed"
	NotificationStageAborted          NotificationStage = "Aborted"
	NotificationStageWave             NotificationStage = "Wave"
	NotificationStageTrigger          NotificationStage = "Trigger"

	NotificationAuthNone   NotificationAuthType = "None"
	NotificationAuthBearer NotificationAuthType = "Bearer"
	NotificationAuthHeader NotificationAuthType = "Header"
	NotificationAuthBasic  NotificationAuthType = "Basic"
)

// RolloutPhase is the phase of a single composition's rollout.
// +kubebuilder:validation:Enum=Idle;Canarying;Soaking;AwaitingApproval;Promoting;Paused;Completed;Aborted
type RolloutPhase string

// CanaryStrategy selects how the canary subset is chosen.
// +kubebuilder:validation:Enum=LabelSelector;Count;Percent
type CanaryStrategy string

// Ordering controls whether canary and wave units are individual XRs
// or ownerReference roots within this CompositionRollout's managed Manual XRs.
// +kubebuilder:validation:Enum=OwnerTree;Flat
type Ordering string

// PromotionPolicy controls post-soak promotion behaviour.
// +kubebuilder:validation:Enum=AutoPromote;ManualApproval
type PromotionPolicy string

// NewRevisionPolicy controls mid-rollout appearance of a newer revision.
// +kubebuilder:validation:Enum=Restart;Queue
type NewRevisionPolicy string

// TriggerAction is a manual control action.
// +kubebuilder:validation:Enum=Start;Approve;Resume;Abort
type TriggerAction string

// DryRunStage is Canary or Wave.
type DryRunStage string

// APIGroupMatch selects how spec.apiGroups[].name matches an XR API group.
// Exact matches only that group. DNSSubtree also matches DNS children
// (star.bob.platform.com under bob.platform.com) and the apex itself.
// +kubebuilder:validation:Enum=Exact;DNSSubtree
type APIGroupMatch string

const (
	APIGroupMatchExact      APIGroupMatch = "Exact"
	APIGroupMatchDNSSubtree APIGroupMatch = "DNSSubtree"
)

// CompositionRolloutSpec defines how revisions of a set of compositions are
// rolled out to the XRs that reference them.
// +kubebuilder:validation:XValidation:rule="(has(self.compositions) && size(self.compositions) > 0) || (has(self.apiGroups) && size(self.apiGroups) > 0)",message="at least one of compositions or apiGroups must be set"
type CompositionRolloutSpec struct {
	// Compositions governed by this rollout config. XRs are selected by
	// spec.crossplane.compositionRef.name matching one of these entries and
	// compositionUpdatePolicy == Manual. Optional when apiGroups is set.
	// +optional
	// +kubebuilder:validation:MinItems=1
	Compositions []CompositionTarget `json:"compositions,omitempty"`

	// APIGroups discovers Compositions whose compositeTypeRef API group
	// matches. Each matching Composition is governed like an entry in
	// compositions, with its own revision stream. Explicit compositions
	// win when the same name appears in both places.
	// +optional
	// +kubebuilder:validation:MinItems=1
	APIGroups []APIGroupTarget `json:"apiGroups,omitempty"`

	// Cluster is the logical cluster and the promotion key.
	// Leave it empty when the object lives on that cluster.
	// With --mode=hub the object lives on this install and Cluster is required.
	// The promotion pipeline matches this name. It does not select a kubeconfig.
	// +optional
	Cluster string `json:"cluster,omitempty"`

	// KubeconfigSecretRef names the Secret whose kubeconfig this rollout uses.
	// Hub mode only. Local mode has no kubeconfig Secrets. Remote mode keeps
	// one Secret per cluster and does not read this field.
	// When unset, the Secret name is Cluster and the namespace is the
	// controller namespace.
	// +optional
	KubeconfigSecretRef *KubeconfigSecretReference `json:"kubeconfigSecretRef,omitempty"`

	// Suspend stops the controller acting on new revisions (and pauses any
	// in-flight rollout) without deleting state.
	// +optional
	Suspend bool `json:"suspend,omitempty"`

	// DryRun simulates this rollout. The controller records which Manual XRs
	// would move and does not write them. Default false.
	// +kubebuilder:default=false
	// +optional
	DryRun *bool `json:"dryRun,omitempty"`

	// AutoStart begins a rollout whenever a newer CompositionRevision appears.
	// When false, rollouts only start via the manual trigger. Default true.
	// +kubebuilder:default=true
	// +optional
	AutoStart *bool `json:"autoStart,omitempty"`

	// OnNewRevision controls what happens when an even newer revision appears
	// while a rollout is in flight: Restart (abandon and retarget the newest,
	// default) or Queue (finish the current rollout first).
	// +kubebuilder:validation:Enum=Restart;Queue
	// +kubebuilder:default=Restart
	// +optional
	OnNewRevision NewRevisionPolicy `json:"onNewRevision,omitempty"`

	// SettleWindow delays the start of an OwnerTree cycle until no governed
	// composition has published a new CompositionRevision for this long.
	// Crossplane publishes the revisions of related compositions seconds
	// apart; starting inside that burst would pin some trees to a stale
	// revision. Zero disables the wait. Default 30s. Ignored when Ordering
	// is Flat.
	// +kubebuilder:default="30s"
	// +optional
	SettleWindow *metav1.Duration `json:"settleWindow,omitempty"`

	// Ordering selects canary and wave units. OwnerTree (default) chooses
	// roots whose ownerReferences do not point at another Manual XR in this
	// managed Manual XR set, and upgrades each root with its dependents.
	// Flat chooses individual XRs (legacy UID-hash canary and alphabetical
	// waves). OwnerRefs outside this managed set are ignored; those XRs are roots.
	// +kubebuilder:validation:Enum=OwnerTree;Flat
	// +kubebuilder:default=OwnerTree
	// +optional
	Ordering Ordering `json:"ordering,omitempty"`

	// OwnerTree configures OwnerTree-only behaviour such as API-group upgrade
	// order. Ignored when Ordering is Flat.
	// +optional
	OwnerTree *OwnerTreeSpec `json:"ownerTree,omitempty"`

	Canary    CanarySpec    `json:"canary"`
	Soak      SoakSpec      `json:"soak"`
	Promotion PromotionSpec `json:"promotion"`
	Waves     WaveSpec      `json:"waves"`

	// Triggers is the manual control surface: start, approve, resume, abort.
	// The list is a map keyed by composition, action, and revision so a
	// field manager can own a single entry. The promoter's Start uses
	// field manager xr-rollout-promoter. Empty revision is a key: only one
	// Start with an empty revision is allowed per composition.
	// +listType=map
	// +listMapKey=composition
	// +listMapKey=action
	// +listMapKey=revision
	// +optional
	Triggers []RolloutTrigger `json:"triggers,omitempty"`

	// Notifications are webhook endpoints. The controller that owns status
	// sends one POST per matching event. An empty stages list means every
	// phase change. Wave and Trigger are opt-in and are not implied by an
	// empty list. A failed or timed-out call is recorded on status and is
	// not retried. The rollout is not paused.
	// +optional
	Notifications []Notification `json:"notifications,omitempty"`
}

// KubeconfigSecretReference names a kubeconfig Secret.
// The Secret name is the client id. Cluster stays the logical cluster.
type KubeconfigSecretReference struct {
	// Name of the Secret.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// Namespace of the Secret. Empty uses the controller namespace,
	// the release namespace where kubeconfig Secrets live.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Namespace string `json:"namespace,omitempty"`
}

// CompositionTarget names a Composition and optional XR narrowing.
type CompositionTarget struct {
	// Name of the cluster-scoped Composition.
	Name string `json:"name"`

	// XRSelector optionally narrows the governed XRs further.
	// +optional
	XRSelector *XRSelector `json:"xrSelector,omitempty"`
}

// APIGroupTarget selects Compositions by XR API group.
type APIGroupTarget struct {
	// Name is the XR API group, for example bob.platform.com.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// Match controls Exact (default) or DNSSubtree matching.
	// +kubebuilder:validation:Enum=Exact;DNSSubtree
	// +kubebuilder:default=Exact
	// +optional
	Match APIGroupMatch `json:"match,omitempty"`

	// XRSelector optionally narrows every Composition expanded from this group.
	// +optional
	XRSelector *XRSelector `json:"xrSelector,omitempty"`
}

// OwnerTreeSpec configures OwnerTree rollout behaviour on the object.
type OwnerTreeSpec struct {
	// GroupOrder lists XR API groups in upgrade priority. Roots whose XR API
	// group matches an earlier entry finish their entire OwnerTree cycle
	// (canary through waves) before the next entry starts. Count/Percent and
	// wave batchSize apply to that entry's pending roots. Selecting a root
	// still patches its full child tree (including dependents in later
	// groups). Groups not listed run after, each as its own phase, in stable
	// name order. An empty list keeps one forest-wide cycle. Ignored when
	// Ordering is Flat.
	// +optional
	// +kubebuilder:validation:MinItems=1
	GroupOrder []OwnerTreeGroupOrder `json:"groupOrder,omitempty"`
}

// OwnerTreeGroupOrder names an XR API group in OwnerTree upgrade priority.
type OwnerTreeGroupOrder struct {
	// Name is the XR API group, for example x.bob.platform.org.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// Match controls Exact (default) or DNSSubtree matching against each
	// root XR's API group.
	// +kubebuilder:validation:Enum=Exact;DNSSubtree
	// +kubebuilder:default=Exact
	// +optional
	Match APIGroupMatch `json:"match,omitempty"`
}

// XRSelector narrows governed XRs by namespace and/or labels.
type XRSelector struct {
	// +optional
	Namespaces []string `json:"namespaces,omitempty"`
	// +optional
	LabelSelector *metav1.LabelSelector `json:"labelSelector,omitempty"`
}

// CanarySpec selects the subset upgraded first. Exactly one of LabelSelector,
// Count, or Percent should be set to match Strategy.
type CanarySpec struct {
	// +kubebuilder:validation:Enum=LabelSelector;Count;Percent
	Strategy CanaryStrategy `json:"strategy"`

	// LabelSelector picks XRs carrying specific labels.
	// Used when Strategy=LabelSelector.
	// +optional
	LabelSelector *metav1.LabelSelector `json:"labelSelector,omitempty"`

	// Count is a fixed number of XRs. Used when Strategy=Count.
	// +optional
	Count *int32 `json:"count,omitempty"`

	// Percent of the managed Manual XRs (or roots under OwnerTree), rounded up, minimum 1.
	// Used when Strategy=Percent.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +optional
	Percent *int32 `json:"percent,omitempty"`

	// PreferredNamespaces biases Count/Percent selection: canaries are drawn
	// from these namespaces first, in list order, using deterministic hash
	// ordering within each namespace, before falling back to the rest of the
	// fleet. Ignored for Strategy=LabelSelector.
	// +optional
	PreferredNamespaces []string `json:"preferredNamespaces,omitempty"`
}

// SoakSpec defines canary health soak requirements.
type SoakSpec struct {
	// Duration the canary set must hold Ready=True and Synced=True.
	// +kubebuilder:default="30m"
	Duration metav1.Duration `json:"duration"`

	// MaxUnhealthy is the number of canary XRs allowed to go unhealthy during
	// the soak before the rollout pauses. Default 0.
	// +kubebuilder:default=0
	// +optional
	MaxUnhealthy int32 `json:"maxUnhealthy,omitempty"`

	// StabilisationTimeout bounds how long the controller waits for canaries
	// to first become healthy before declaring the canary failed.
	// +kubebuilder:default="30m"
	// +optional
	StabilisationTimeout *metav1.Duration `json:"stabilisationTimeout,omitempty"`
}

// PromotionSpec maps environment names to post-soak behaviour.
type PromotionSpec struct {
	// Environments maps an environment name (dev, test, acceptance, prod, …)
	// to a promotion policy. The controller looks up its own environment.
	// +optional
	Environments map[string]PromotionPolicy `json:"environments,omitempty"`

	// +kubebuilder:validation:Enum=AutoPromote;ManualApproval
	// +kubebuilder:default=ManualApproval
	DefaultPolicy PromotionPolicy `json:"defaultPolicy"`
}

// WaveSpec configures batched promotion of the remainder.
type WaveSpec struct {
	// BatchSize is the number (int) or percentage (string, e.g. "10%") of
	// remaining XRs updated per wave.
	// +kubebuilder:default="10%"
	BatchSize intstr.IntOrString `json:"batchSize"`

	// MaxConcurrentUpdates caps in-flight XR patches across a wave.
	// +kubebuilder:default=20
	// +optional
	MaxConcurrentUpdates int32 `json:"maxConcurrentUpdates,omitempty"`

	// WaveSoak is the health-hold period between waves.
	// +kubebuilder:default="5m"
	// +optional
	WaveSoak metav1.Duration `json:"waveSoak,omitempty"`

	// MaxUnhealthy per wave before pausing. Default 0.
	// +kubebuilder:default=0
	// +optional
	MaxUnhealthy int32 `json:"maxUnhealthy,omitempty"`
}

// NotificationStage selects which events an endpoint receives.
// Phase names match a change into that phase. Wave matches wave progress.
// Trigger matches an acknowledged trigger. An empty list means every phase
// change and does not include Wave or Trigger.
// +kubebuilder:validation:Enum=Idle;Canarying;Soaking;AwaitingApproval;Promoting;Paused;Completed;Aborted;Wave;Trigger
type NotificationStage string

// NotificationAuthType is how one endpoint is authenticated.
// The credential is read from a Secret. There is no HMAC and no mTLS.
// +kubebuilder:validation:Enum=None;Bearer;Header;Basic
type NotificationAuthType string

// Notification is one webhook endpoint on a CompositionRollout.
type Notification struct {
	// URL receives one JSON POST per matching event.
	// http and https only. User info in the URL is rejected.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=2048
	URL string `json:"url"`

	// Stages filters events. Empty means every phase change.
	// +listType=set
	// +optional
	Stages []NotificationStage `json:"stages,omitempty"`

	// Auth is per URL. Unset means no auth.
	// +optional
	Auth *NotificationAuth `json:"auth,omitempty"`
}

// NotificationAuth reads a credential from a Secret in the controller namespace.
type NotificationAuth struct {
	// Type is None, Bearer, Header, or Basic. Default None.
	// Bearer reads the key token and sends Authorization: Bearer.
	// Header sends each Secret key as a header name.
	// Basic reads the keys username and password.
	// +kubebuilder:validation:Enum=None;Bearer;Header;Basic
	// +kubebuilder:default=None
	// +optional
	Type NotificationAuthType `json:"type,omitempty"`

	// SecretRef is required for Bearer, Header, and Basic.
	// Name is the Secret name. Namespace defaults to the controller
	// namespace and must be that namespace when it is set.
	// +optional
	SecretRef *NotificationSecretReference `json:"secretRef,omitempty"`
}

// NotificationSecretReference names the Secret for one endpoint.
type NotificationSecretReference struct {
	// Name of the Secret.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// Namespace of the Secret. Empty uses the controller namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Namespace string `json:"namespace,omitempty"`
}

// RolloutTrigger is the manual control surface.
type RolloutTrigger struct {
	// Composition this trigger applies to.
	Composition string `json:"composition"`

	// +kubebuilder:validation:Enum=Start;Approve;Resume;Abort
	Action TriggerAction `json:"action"`

	// Revision the action applies to (a CompositionRevision name). Required
	// for Approve/Resume/Abort. Optional for Start: empty means latest.
	// The empty default keeps this list-map key set when callers omit it.
	// +kubebuilder:default=""
	// +optional
	Revision string `json:"revision,omitempty"`

	// Actor is free-text identification for audit.
	// +optional
	Actor string `json:"actor,omitempty"`

	// ChangeNumber is an optional ticket for a Start. Empty means no ticket.
	// The controller copies it onto the cycle this Start opens.
	// Approve, Resume, and Abort do not use it.
	// +optional
	ChangeNumber string `json:"changeNumber,omitempty"`

	// Metadata is an optional string map for a Start. The controller copies
	// it onto the cycle this Start opens. Approve, Resume, and Abort do not
	// use it.
	// +mapType=atomic
	// +optional
	Metadata map[string]string `json:"metadata,omitempty"`
}

// CompositionRolloutStatus is the observed state.
type CompositionRolloutStatus struct {
	// ObservedGeneration of the spec last acted upon.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions: Progressing, Paused, AwaitingApproval, Succeeded.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Rollouts tracks one entry per governed composition.
	// +listType=map
	// +listMapKey=composition
	// +optional
	Rollouts []CompositionRolloutState `json:"rollouts,omitempty"`

	// RetiredTriggers preserves acknowledgements by composition while it
	// is no longer governed. Restored to rollouts on re-entry.
	// +optional
	RetiredTriggers map[string][]AcknowledgedTrigger `json:"retiredTriggers,omitempty"`

	// GovernedCompositions is the expanded set of Composition names this
	// rollout currently governs (explicit compositions plus apiGroups
	// discovery). Sorted. Used by the promoter and for overlap checks.
	// +optional
	// +listType=set
	GovernedCompositions []string `json:"governedCompositions,omitempty"`

	// DiscoveredAPIGroups lists XR API groups that matched spec.apiGroups
	// during the last expand. Sorted. Operators use this to label RBAC.
	// +optional
	// +listType=set
	DiscoveredAPIGroups []string `json:"discoveredAPIGroups,omitempty"`

	// NotificationMisses records webhook calls that failed or timed out.
	// The controller does not retry them and does not pause the rollout.
	// One entry per URL, composition, and stage. A later success for that
	// same key removes it.
	// +listType=map
	// +listMapKey=url
	// +listMapKey=composition
	// +listMapKey=stage
	// +optional
	NotificationMisses []NotificationMiss `json:"notificationMisses,omitempty"`

	// OwnerTree coordinates canary, soak, and waves across every
	// governed composition. Empty when ordering is Flat.
	// +optional
	OwnerTree *OwnerTreeStatus `json:"ownerTree,omitempty"`
}

// OwnerTreeCycleOutcome is how the last OwnerTree cycle ended.
// +kubebuilder:validation:Enum=Succeeded;Aborted;Superseded
type OwnerTreeCycleOutcome string

const (
	// OwnerTreeOutcomeSucceeded means every root tree reached the target revision.
	OwnerTreeOutcomeSucceeded OwnerTreeCycleOutcome = "Succeeded"
	// OwnerTreeOutcomeAborted means an Abort trigger ended the cycle.
	OwnerTreeOutcomeAborted OwnerTreeCycleOutcome = "Aborted"
	// OwnerTreeOutcomeSuperseded means a newer revision restarted the cycle.
	OwnerTreeOutcomeSuperseded OwnerTreeCycleOutcome = "Superseded"
)

// Cycle stage values shown in the Stage printcolumn.
const (
	OwnerTreeStageCanary           = "Canary"
	OwnerTreeStageSoak             = "Soak"
	OwnerTreeStageAwaitingApproval = "AwaitingApproval"
	OwnerTreeStageWave             = "Wave"
	OwnerTreeStagePaused           = "Paused"
	OwnerTreeStageDone             = "Done"
)

// OwnerTreeCycle records one OwnerTree rollout cycle (Start to completion).
// It persists after the phase returns to Idle, until the next Start.
type OwnerTreeCycle struct {
	// ID identifies the cycle (start timestamp based).
	// +optional
	ID string `json:"id,omitempty"`
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// CompletedAt is set when the cycle finished (any outcome).
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
	// Outcome is empty while the cycle is running.
	// +optional
	Outcome OwnerTreeCycleOutcome `json:"outcome,omitempty"`
	// Stage is a short human label: Canary, Soak, AwaitingApproval,
	// "Wave n/m", Paused or Done.
	// +optional
	Stage string `json:"stage,omitempty"`
	// CurrentGroup is the active spec.ownerTree.groupOrder entry name (or the
	// concrete XR API group for an unlisted trailing phase). Empty when
	// groupOrder is unset or nothing is rolling.
	// +optional
	CurrentGroup string `json:"currentGroup,omitempty"`
}

// OwnerTreeRootCounts counts root trees.
type OwnerTreeRootCounts struct {
	Total   int32 `json:"total"`
	Updated int32 `json:"updated"`
	Canary  int32 `json:"canary"`
	InWave  int32 `json:"inWave"`
	Pending int32 `json:"pending"`
	// Unhealthy counts roots with at least one member not Ready and Synced.
	Unhealthy int32 `json:"unhealthy"`
}

// OwnerTreeMemberCounts counts managed XRs across all root trees.
type OwnerTreeMemberCounts struct {
	Total   int32 `json:"total"`
	Updated int32 `json:"updated"`
	Healthy int32 `json:"healthy"`
	// Unmanaged counts XRs that are not Manual and so are never patched.
	// +optional
	Unmanaged int32 `json:"unmanaged,omitempty"`
}

// OwnerTreeSummary is the aggregate view of the whole managed set.
type OwnerTreeSummary struct {
	Roots   OwnerTreeRootCounts   `json:"roots"`
	Members OwnerTreeMemberCounts `json:"members"`
	// RootsProgress is "updated/total" roots, for printcolumns.
	// +optional
	RootsProgress string `json:"rootsProgress,omitempty"`
	// HealthyProgress is "healthy/total" members, for printcolumns.
	// +optional
	HealthyProgress string `json:"healthyProgress,omitempty"`
}

// OwnerTreeGroupStatus is one groupOrder phase.
type OwnerTreeGroupStatus struct {
	Name string `json:"name"`
	// State is Pending, Active or Done.
	State string `json:"state"`
	// Roots is "updated/total" roots in this group.
	Roots string `json:"roots"`
}

// OwnerTreeMemberProgress counts one root tree's members, root included.
type OwnerTreeMemberProgress struct {
	Total   int32 `json:"total"`
	Updated int32 `json:"updated"`
	Healthy int32 `json:"healthy"`
	// Compositions splits the counts above by composition, sorted by name.
	// +optional
	Compositions []OwnerTreeCompositionProgress `json:"compositions,omitempty"`
}

// OwnerTreeCompositionProgress counts one composition's members in a root tree.
type OwnerTreeCompositionProgress struct {
	Composition string `json:"composition"`
	// Total is how many managed XRs of this composition are in the tree.
	Total int32 `json:"total"`
	// Updated is how many of them reference the target CompositionRevision.
	Updated int32 `json:"updated"`
	// Healthy is how many of them are Ready and Synced.
	Healthy int32 `json:"healthy"`
}

// OwnerTreeUnhealthyMember samples an XR that is not Ready and Synced.
type OwnerTreeUnhealthyMember struct {
	Ref         XRRef  `json:"ref"`
	Composition string `json:"composition,omitempty"`
	// Reason names the failing Ready/Synced condition, for example
	// "Ready=False (Creating)".
	Reason string `json:"reason"`
}

// OwnerTreeRootID identifies a root XR.
type OwnerTreeRootID struct {
	Kind      string `json:"kind,omitempty"`
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name"`
	UID       string `json:"uid,omitempty"`
}

// OwnerTreeShape sizes one root tree.
type OwnerTreeShape struct {
	// Members counts managed XRs in the tree at every depth, root included.
	Members int32 `json:"members"`
	// Depth is the deepest level; the root is 0.
	Depth int32 `json:"depth"`
}

// OwnerTreeRootStatus is one root and its child tree.
type OwnerTreeRootStatus struct {
	// ID is the root XR's kind, namespace, name and uid.
	ID          OwnerTreeRootID `json:"id"`
	Composition string          `json:"composition"`
	// RootReason says why this XR is a root: NoOwner, OwnerNotManaged or CycleBroken.
	// +kubebuilder:validation:Enum=NoOwner;OwnerNotManaged;CycleBroken
	// +optional
	RootReason string `json:"rootReason,omitempty"`
	// OwnerKind and OwnerName name the first owner when RootReason=OwnerNotManaged.
	// +optional
	OwnerKind string `json:"ownerKind,omitempty"`
	// +optional
	OwnerName string `json:"ownerName,omitempty"`
	// Tree sizes the root's tree.
	Tree OwnerTreeShape `json:"tree"`
	// Stage is Canary, Wave, Pending or Updated.
	Stage string `json:"stage"`
	// Wave is the wave number when Stage=Wave.
	// +optional
	Wave int32 `json:"wave,omitempty"`
	// Members counts the tree's members and splits them by composition.
	Members OwnerTreeMemberProgress `json:"members"`
	// Unhealthy samples at most 3 unhealthy members.
	// +kubebuilder:validation:MaxItems=3
	// +optional
	Unhealthy []OwnerTreeUnhealthyMember `json:"unhealthy,omitempty"`
}

// OwnerTreeStatus is the OwnerTree coordinator for one CompositionRollout.
// Canary.Selected lists frozen roots; each root upgrades with its child tree.
// Per-XR detail stays out of status; the coordinator derives pending work
// from the live XRs, so it resumes correctly after a restart.
type OwnerTreeStatus struct {
	// Phase of the object-wide OwnerTree rollout. Returns to Idle after a cycle.
	// +optional
	Phase RolloutPhase `json:"phase,omitempty"`

	// Cycle is the current or last rollout cycle. It persists until the next Start.
	// +optional
	Cycle *OwnerTreeCycle `json:"cycle,omitempty"`

	// Summary aggregates roots and members.
	// +optional
	Summary *OwnerTreeSummary `json:"summary,omitempty"`

	// Groups lists spec.ownerTree.groupOrder phases with progress.
	// +optional
	Groups []OwnerTreeGroupStatus `json:"groups,omitempty"`

	// Roots lists up to 50 roots, active and unhealthy first.
	// +kubebuilder:validation:MaxItems=50
	// +optional
	Roots []OwnerTreeRootStatus `json:"roots,omitempty"`

	// RootsTruncated is true when more roots exist than Roots lists.
	// +optional
	RootsTruncated bool `json:"rootsTruncated,omitempty"`

	// Canary membership is frozen roots for this OwnerTree cycle.
	// Nil when Idle (no active canary).
	// +optional
	Canary *CanaryStatus `json:"canary,omitempty"`

	// Wave progress during Promoting. Nil when not promoting.
	// Wave.Selected is the current wave's roots.
	// +optional
	Wave *WaveStatus `json:"wave,omitempty"`

	// PauseReason is set when Phase=Paused.
	// +optional
	PauseReason *PauseReason `json:"pauseReason,omitempty"`

	// PhaseBeforePause records where Resume should return.
	// +optional
	PhaseBeforePause RolloutPhase `json:"phaseBeforePause,omitempty"`

	// +optional
	SoakEndsAt *metav1.Time `json:"soakEndsAt,omitempty"`
}

// CompositionRole describes how a composition participates under OwnerTree.
// +kubebuilder:validation:Enum=Root;Dependent;Empty
type CompositionRole string

const (
	// CompositionRoleRoot means this composition owns at least one root XR.
	CompositionRoleRoot CompositionRole = "Root"
	// CompositionRoleDependent means all Manual XRs are children of other
	// compositions' roots on the same CompositionRollout.
	CompositionRoleDependent CompositionRole = "Dependent"
	// CompositionRoleEmpty means no Manual XRs matched the selector.
	CompositionRoleEmpty CompositionRole = "Empty"
)

// CompositionRolloutState is the per-composition state machine snapshot.
type CompositionRolloutState struct {
	Composition string `json:"composition"`

	// Phase of this composition's rollout.
	Phase RolloutPhase `json:"phase"`

	// TargetRevision is the CompositionRevision being rolled out.
	// +optional
	TargetRevision RevisionInfo `json:"targetRevision,omitempty"`

	// SourceRevision is the revision the managed XRs were on when the rollout started.
	// +optional
	SourceRevision RevisionInfo `json:"sourceRevision,omitempty"`

	TotalXRs     int32 `json:"totalXRs"`
	UpdatedXRs   int32 `json:"updatedXRs"`
	HealthyXRs   int32 `json:"healthyXRs"`
	UnmanagedXRs int32 `json:"unmanagedXRs"`

	// Role is set under OwnerTree (Root, Dependent, or Empty). Empty when Flat.
	// +optional
	Role CompositionRole `json:"role,omitempty"`

	// Canary membership, frozen at canary start for stability.
	// Under OwnerTree, nil when Idle or when this composition has no canary roots.
	// +optional
	Canary *CanaryStatus `json:"canary,omitempty"`

	// Wave progress during Promoting.
	// Under OwnerTree, nil when not promoting.
	// +optional
	Wave *WaveStatus `json:"wave,omitempty"`

	// PauseReason is set when Phase=Paused.
	// +optional
	PauseReason *PauseReason `json:"pauseReason,omitempty"`

	// PhaseBeforePause records where Resume should return.
	// +optional
	PhaseBeforePause RolloutPhase `json:"phaseBeforePause,omitempty"`

	// AbortedRevision records a revision that was aborted so autoStart will
	// not immediately re-trigger it.
	// +optional
	AbortedRevision string `json:"abortedRevision,omitempty"`

	// ChangeNumber is the ticket copied from the Start that opened this cycle.
	// Empty means no ticket. The next cycle replaces it.
	// +optional
	ChangeNumber string `json:"changeNumber,omitempty"`

	// Metadata is the string map copied from the Start that opened this cycle.
	// The next cycle replaces it.
	// +mapType=atomic
	// +optional
	Metadata map[string]string `json:"metadata,omitempty"`

	// AcknowledgedTriggers records consumed triggers.
	// +optional
	AcknowledgedTriggers []AcknowledgedTrigger `json:"acknowledgedTriggers,omitempty"`

	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// +optional
	SoakEndsAt *metav1.Time `json:"soakEndsAt,omitempty"`
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`

	// DryRun is the simulation report. Set while spec.dryRun is true.
	// completedAt here is not the rollout completedAt.
	// +optional
	DryRun *DryRunStatus `json:"dryRun,omitempty"`
}

// DryRunStatus is the per-composition simulation report.
type DryRunStatus struct {
	// Active mirrors spec.dryRun for this composition.
	Active bool `json:"active"`
	// WouldUpdate lists Manual XRs whose compositionRevisionRef.name would
	// change, in patch order. Entries stay after pause and abort.
	// +optional
	WouldUpdate []DryRunUpdate `json:"wouldUpdate,omitempty"`
	// Promotion is the policy resolved for this controller's --environment.
	// +optional
	Promotion PromotionPolicy `json:"promotion,omitempty"`
	// CompletedAt is when the simulation finished. The rollout completedAt
	// stays empty.
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
}

// DryRunUpdate is one XR the controller would have patched.
type DryRunUpdate struct {
	// +optional
	Namespace string      `json:"namespace,omitempty"`
	Name      string      `json:"name"`
	Stage     DryRunStage `json:"stage"`
	// Wave is 1-based. Empty for a canary.
	// +optional
	Wave int32 `json:"wave,omitempty"`
	// Revision is the CompositionRevision name that would be written.
	Revision string `json:"revision"`
}

// RevisionInfo identifies a CompositionRevision.
type RevisionInfo struct {
	Name string `json:"name"`
	// Revision is CompositionRevision spec.revision number.
	Revision int64 `json:"revision"`
}

// CanaryStatus records frozen canary membership and health counts.
type CanaryStatus struct {
	// Selected lists the frozen canary members.
	// +optional
	Selected []XRRef `json:"selected,omitempty"`
	// +optional
	Healthy int32 `json:"healthy,omitempty"`
	// +optional
	Unhealthy int32 `json:"unhealthy,omitempty"`
}

// WaveStatus tracks wave progress.
type WaveStatus struct {
	// +optional
	Current int32 `json:"current,omitempty"`
	// +optional
	Total int32 `json:"total,omitempty"`
	// Selected is the current wave membership (roots under OwnerTree).
	// +optional
	Selected []XRRef `json:"selected,omitempty"`
	// +optional
	WaveEndsAt *metav1.Time `json:"waveEndsAt,omitempty"`
}

// XRRef identifies an XR by namespace/name (namespace empty for cluster-scoped).
type XRRef struct {
	// +optional
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name"`
}

// PauseReason explains why a rollout paused.
type PauseReason struct {
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

// NotificationMiss is one webhook call that failed or timed out.
type NotificationMiss struct {
	URL         string            `json:"url"`
	Composition string            `json:"composition"`
	Stage       NotificationStage `json:"stage"`
	Message     string            `json:"message"`
	RecordedAt  metav1.Time       `json:"recordedAt"`
}

// AcknowledgedTrigger records a consumed trigger.
type AcknowledgedTrigger struct {
	Action   TriggerAction `json:"action"`
	Revision string        `json:"revision,omitempty"`
	// +optional
	Actor string `json:"actor,omitempty"`
	// Outcome is Applied or Stale.
	Outcome string `json:"outcome"`
	// +optional
	AcknowledgedAt *metav1.Time `json:"acknowledgedAt,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=xrollout
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.ownerTree.phase`
// +kubebuilder:printcolumn:name="Stage",type=string,JSONPath=`.status.ownerTree.cycle.stage`
// +kubebuilder:printcolumn:name="Outcome",type=string,JSONPath=`.status.ownerTree.cycle.outcome`
// +kubebuilder:printcolumn:name="Roots",type=string,JSONPath=`.status.ownerTree.summary.rootsProgress`
// +kubebuilder:printcolumn:name="Healthy",type=string,JSONPath=`.status.ownerTree.summary.healthyProgress`
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"
// +kubebuilder:printcolumn:name="Dry-run",type=boolean,JSONPath=`.spec.dryRun`,priority=1
// +kubebuilder:printcolumn:name="Cluster",type=string,JSONPath=`.spec.cluster`,priority=1
// +kubebuilder:printcolumn:name="Cycle",type=string,JSONPath=`.status.ownerTree.cycle.id`,priority=1
// +kubebuilder:printcolumn:name="Started",type=date,JSONPath=`.status.ownerTree.cycle.startedAt`,priority=1
// +kubebuilder:printcolumn:name="Completed",type=date,JSONPath=`.status.ownerTree.cycle.completedAt`,priority=1
// +kubebuilder:printcolumn:name="Canary",type=integer,JSONPath=`.status.ownerTree.summary.roots.canary`,priority=1
// +kubebuilder:printcolumn:name="In-wave",type=integer,JSONPath=`.status.ownerTree.summary.roots.inWave`,priority=1
// +kubebuilder:printcolumn:name="Pending",type=integer,JSONPath=`.status.ownerTree.summary.roots.pending`,priority=1
// +kubebuilder:printcolumn:name="Unhealthy",type=integer,JSONPath=`.status.ownerTree.summary.roots.unhealthy`,priority=1
// +kubebuilder:printcolumn:name="Paused",type=string,JSONPath=`.status.conditions[?(@.type=="Paused")].status`,priority=1
// +kubebuilder:printcolumn:name="Awaiting-approval",type=string,JSONPath=`.status.conditions[?(@.type=="AwaitingApproval")].status`,priority=1

// CompositionRollout is the Schema for the compositionrollouts API.
type CompositionRollout struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   CompositionRolloutSpec   `json:"spec,omitempty"`
	Status CompositionRolloutStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// CompositionRolloutList contains a list of CompositionRollout.
type CompositionRolloutList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []CompositionRollout `json:"items"`
}

func init() {
	SchemeBuilder.Register(&CompositionRollout{}, &CompositionRolloutList{})
}

// DefaultSettleWindow is the OwnerTree settle window when spec.settleWindow is unset.
const DefaultSettleWindow = 30 * time.Second

// SettleWindowDuration returns the effective settle window. Nil is the
// default; zero or negative disables the wait.
func (s *CompositionRolloutSpec) SettleWindowDuration() time.Duration {
	if s.SettleWindow == nil {
		return DefaultSettleWindow
	}
	if s.SettleWindow.Duration < 0 {
		return 0
	}
	return s.SettleWindow.Duration
}

// AutoStartEnabled returns whether auto-start is enabled (default true).
func (s *CompositionRolloutSpec) AutoStartEnabled() bool {
	if s.AutoStart == nil {
		return true
	}
	return *s.AutoStart
}

// EffectiveOrdering returns the effective ordering (default OwnerTree).
func (s *CompositionRolloutSpec) EffectiveOrdering() Ordering {
	switch s.Ordering {
	case OrderingFlat:
		return OrderingFlat
	case OrderingOwnerTree, "":
		return OrderingOwnerTree
	default:
		return OrderingOwnerTree
	}
}

// DryRunEnabled reports whether this object is simulating. Nil is false.
func (s *CompositionRolloutSpec) DryRunEnabled() bool {
	return s.DryRun != nil && *s.DryRun
}

// Simulation returns the would-update log. Nil when no report exists.
func (s *CompositionRolloutState) Simulation() []DryRunUpdate {
	if s.DryRun == nil {
		return nil
	}
	return s.DryRun.WouldUpdate
}

// EnsureCanary returns the canary status, allocating it when nil.
func (s *CompositionRolloutState) EnsureCanary() *CanaryStatus {
	if s.Canary == nil {
		s.Canary = &CanaryStatus{}
	}
	return s.Canary
}

// EnsureWave returns the wave status, allocating it when nil.
func (s *CompositionRolloutState) EnsureWave() *WaveStatus {
	if s.Wave == nil {
		s.Wave = &WaveStatus{}
	}
	return s.Wave
}

// CanarySelected returns frozen canary refs (nil-safe).
func (s *CompositionRolloutState) CanarySelected() []XRRef {
	if s == nil || s.Canary == nil {
		return nil
	}
	return s.Canary.Selected
}

// EnsureCanary returns the OwnerTree canary status, allocating when nil.
func (o *OwnerTreeStatus) EnsureCanary() *CanaryStatus {
	if o.Canary == nil {
		o.Canary = &CanaryStatus{}
	}
	return o.Canary
}

// EnsureWave returns the OwnerTree wave status, allocating when nil.
func (o *OwnerTreeStatus) EnsureWave() *WaveStatus {
	if o.Wave == nil {
		o.Wave = &WaveStatus{}
	}
	return o.Wave
}

// CanarySelected returns frozen OwnerTree canary roots (nil-safe).
func (o *OwnerTreeStatus) CanarySelected() []XRRef {
	if o == nil || o.Canary == nil {
		return nil
	}
	return o.Canary.Selected
}

// PromotionPolicyFor returns the promotion policy for the given environment.
func (p *PromotionSpec) PromotionPolicyFor(environment string) PromotionPolicy {
	if p.Environments != nil {
		if pol, ok := p.Environments[environment]; ok {
			return pol
		}
	}
	if p.DefaultPolicy != "" {
		return p.DefaultPolicy
	}
	return PromotionManualApproval
}

// MaxConcurrent returns the concurrent update cap (default 20).
func (w *WaveSpec) MaxConcurrent() int32 {
	if w.MaxConcurrentUpdates <= 0 {
		return 20
	}
	return w.MaxConcurrentUpdates
}

func (r XRRef) String() string {
	if r.Namespace == "" {
		return r.Name
	}
	return r.Namespace + "/" + r.Name
}

// XRKey builds a stable namespace/name key.
func XRKey(namespace, name string) string {
	if namespace == "" {
		return name
	}
	return namespace + "/" + name
}
