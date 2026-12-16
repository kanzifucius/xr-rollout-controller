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

package promoter

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/multicluster-runtime/pkg/multicluster"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/metrics"
)

const requeueInterval = 30 * time.Second

// PromoterReconciler opens the next cluster's Start gate. It does not
// reconcile composite resources.
type PromoterReconciler struct {
	Local    client.Client
	Provider interface {
		Get(ctx context.Context, clusterName string) (cluster.Cluster, error)
		Names() []string
	}
	Writer               TriggerWriter
	MetricsAggregateOnly bool
	// HubRollouts reads and writes CompositionRollout on Local.
	// Spoke clients are used for CompositionRevision lists.
	// The promoter still only appends Start.
	HubRollouts bool
}

type hopSource struct {
	rollouts     []string
	compositions map[string][]string
	failures     map[string]error
	listed       map[string]bool // complete remote lists, nil for the hub catalogue
}

type writeNote struct {
	from        string
	to          string
	composition string
	revision    string
}

type pipelineRun struct {
	pipeline *rolloutsv1alpha1.PromotionPipeline
	source   *hopSource
	now      time.Time
	read     func(clusterName, rolloutName, composition, wantRevision string) (ClusterView, error)
	writer   TriggerWriter
	clFor    func(clusterName string) (client.Client, error)

	catalog hopSource
	notes   []writeNote
	sooner  time.Duration
}

func (r *pipelineRun) currentTime() time.Time {
	if r.now.IsZero() {
		return time.Now()
	}
	return r.now
}

func (r *pipelineRun) noteRequeue(after time.Duration) {
	if after <= 0 {
		return
	}
	if r.sooner == 0 || after < r.sooner {
		r.sooner = after
	}
}

func (r *pipelineRun) noteWrite(from, to, composition, revision string) {
	r.notes = append(r.notes, writeNote{from: from, to: to, composition: composition, revision: revision})
}

// +kubebuilder:rbac:groups=xp.kanzifucius.io,resources=promotionpipelines,verbs=get;list;watch
// +kubebuilder:rbac:groups=xp.kanzifucius.io,resources=promotionpipelines/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile walks one PromotionPipeline and appends a Start when the
// previous cluster has completed that revision.
func (r *PromoterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	pipeline := &rolloutsv1alpha1.PromotionPipeline{}
	if err := r.Local.Get(ctx, req.NamespacedName, pipeline); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	beforeStatus := pipeline.Status.DeepCopy()

	run := &pipelineRun{
		pipeline: pipeline,
		read: func(clusterName, rolloutName, composition, wantRevision string) (ClusterView, error) {
			return r.readView(ctx, clusterName, rolloutName, composition, wantRevision)
		},
		writer: r.Writer,
		clFor: func(clusterName string) (client.Client, error) {
			if r.HubRollouts {
				return r.Local, nil
			}
			return r.clientFor(ctx, clusterName)
		},
	}
	if r.HubRollouts {
		source, err := r.hubCatalog(ctx, pipeline)
		if err != nil {
			return ctrl.Result{}, err
		}
		run.source = &source
	}

	hops, err := reconcilePipeline(ctx, run)
	r.recordMetrics(pipeline.Name, hops, run.notes)
	statusErr := r.writeStatus(ctx, pipeline, beforeStatus, hops, run.catalog.failures)
	if err != nil || statusErr != nil {
		return ctrl.Result{}, errors.Join(err, statusErr)
	}
	return ctrl.Result{RequeueAfter: requeueAfter(run.sooner)}, nil
}

func requeueAfter(sooner time.Duration) time.Duration {
	if sooner > 0 && sooner < requeueInterval {
		return sooner
	}
	return requeueInterval
}

// SetupWithManager registers the promoter on the local manager.
func (r *PromoterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("promotionpipeline").
		For(&rolloutsv1alpha1.PromotionPipeline{}).
		Complete(r)
}

func (r *PromoterReconciler) readView(ctx context.Context, clusterName, rolloutName, composition, wantRevision string) (ClusterView, error) {
	if r.HubRollouts {
		return r.readHubView(ctx, clusterName, composition, wantRevision)
	}
	cl, err := r.clientFor(ctx, clusterName)
	if err != nil {
		if errors.Is(err, multicluster.ErrClusterNotFound) {
			return ClusterView{Engaged: false}, nil
		}
		return ClusterView{}, err
	}
	return viewComposition(ctx, cl, rolloutName, composition, wantRevision)
}

func (r *PromoterReconciler) clientFor(ctx context.Context, clusterName string) (client.Client, error) {
	if r.Provider == nil {
		return nil, fmt.Errorf("cluster provider is not configured")
	}
	cl, err := r.Provider.Get(ctx, clusterName)
	if err != nil {
		return nil, err
	}
	return cl.GetClient(), nil
}

func (r *PromoterReconciler) recordMetrics(pipeline string, hops []rolloutsv1alpha1.PromotionHopStatus, notes []writeNote) {
	observed := make([]metrics.PromotionHop, 0, len(hops))
	for _, hop := range hops {
		observed = append(observed, metrics.PromotionHop{
			From:        hop.From,
			To:          hop.To,
			Composition: hop.Composition,
			Action:      hop.Action,
			Reason:      hop.Reason,
		})
	}
	metrics.SetPromotionHops(pipeline, observed, r.MetricsAggregateOnly)
	for _, note := range notes {
		metrics.IncPromotionWrite(pipeline, note.from, note.to, note.composition, ActionRecorded, ReasonAlreadyWritten, r.MetricsAggregateOnly)
	}
}

func (r *PromoterReconciler) writeStatus(
	ctx context.Context,
	pipeline *rolloutsv1alpha1.PromotionPipeline,
	before *rolloutsv1alpha1.PromotionPipelineStatus,
	hops []rolloutsv1alpha1.PromotionHopStatus,
	failures map[string]error,
) error {
	engaged := []string(nil)
	if r.Provider != nil {
		engaged = r.Provider.Names()
	}
	applyPipelineStatus(pipeline, hops, engaged, failures)
	if equality.Semantic.DeepEqual(before, &pipeline.Status) {
		return nil
	}
	if err := r.Local.Status().Update(ctx, pipeline); err != nil {
		return fmt.Errorf("update PromotionPipeline status: %w", err)
	}
	return nil
}

func reconcilePipeline(ctx context.Context, run *pipelineRun) ([]rolloutsv1alpha1.PromotionHopStatus, error) {
	catalog := resolveCatalog(ctx, run)
	run.catalog = catalog

	var hops []rolloutsv1alpha1.PromotionHopStatus
	var errs []error
	// Report each failed cluster once, even when no rollout keys are known.
	for _, cluster := range run.pipeline.Spec.Clusters {
		if err := catalog.failures[cluster.Name]; err != nil {
			errs = append(errs, err)
		}
	}
	for _, rolloutName := range catalog.rollouts {
		for _, composition := range catalog.compositions[rolloutName] {
			for i := 0; i < len(run.pipeline.Spec.Clusters)-1; i++ {
				fromName := run.pipeline.Spec.Clusters[i].Name
				toCluster := run.pipeline.Spec.Clusters[i+1]
				hop, hopErr := reconcileHop(ctx, run, fromName, toCluster, rolloutName, composition)
				hops = append(hops, hop)
				if hopErr != nil {
					errs = append(errs, hopErr)
				}
			}
		}
	}
	if len(catalog.failures) != 0 {
		hops = appendUndiscoveredHops(hops, run.pipeline, catalog)
	}
	return hops, errors.Join(errs...)
}

// A failed cluster may be the only source for a key. Keep its affected hops
// visible without feeding old status back into promotion or fleet counts.
func appendUndiscoveredHops(hops []rolloutsv1alpha1.PromotionHopStatus, pipeline *rolloutsv1alpha1.PromotionPipeline, catalog hopSource) []rolloutsv1alpha1.PromotionHopStatus {
	next := make(map[string]string)
	for i := 1; i < len(pipeline.Spec.Clusters); i++ {
		next[pipeline.Spec.Clusters[i-1].Name] = pipeline.Spec.Clusters[i].Name
	}
	for _, old := range pipeline.Status.Hops {
		if next[old.From] != old.To || containsName(catalog.compositions[old.Rollout], old.Composition) {
			continue
		}
		if err := catalog.hopFailure(old.From, old.To); err != nil {
			hops = append(hops, readFailedHop(old.From, old.To, old.Rollout, old.Composition, err))
		}
	}
	return hops
}

func (s hopSource) hopFailure(from, to string) error {
	return errors.Join(s.failures[from], s.failures[to])
}

func reconcileHop(
	ctx context.Context,
	run *pipelineRun,
	fromName string,
	toCluster rolloutsv1alpha1.PromotionCluster,
	rolloutName, composition string,
) (rolloutsv1alpha1.PromotionHopStatus, error) {
	if err := run.catalog.hopFailure(fromName, toCluster.Name); err != nil {
		return readFailedHop(fromName, toCluster.Name, rolloutName, composition, err), nil
	}
	from, err := run.read(fromName, rolloutName, composition, "")
	if err != nil {
		return readFailedHop(fromName, toCluster.Name, rolloutName, composition, err), err
	}
	policy, err := buildHopPolicy(run, fromName, toCluster, rolloutName, composition, from)
	if err != nil {
		return readFailedHop(fromName, toCluster.Name, rolloutName, composition, err), err
	}
	to, err := run.read(toCluster.Name, rolloutName, composition, policyRevision(from, policy))
	if err != nil {
		return readFailedHop(fromName, toCluster.Name, rolloutName, composition, err), err
	}
	if to.Name != "" && toCluster.ApprovalRequired() {
		policy.Approved = approvePresent(run.pipeline, toCluster.Name, to.Name, composition, policyRevision(from, policy))
	}
	target := rolloutName
	if to.Name != "" {
		target = to.Name
	}
	decision := DecideHopPolicy(from, to, composition, policy)
	wrote := false
	var writeErr error
	if decision.Action == ActionWriteStart {
		if err := appendStart(ctx, run, toCluster.Name, target, fromName, decision); err != nil {
			writeErr = err
			decision.Action = ActionWait
			decision.Reason = ReasonStartWriteFailed
			decision.Message = err.Error()
		} else {
			wrote = true
			decision.Action = ActionRecorded
			decision.Reason = ReasonAlreadyWritten
		}
	}
	if wrote || decision.Reason == ReasonDryRunRecorded {
		skipName := rolloutName
		if from.Name != "" {
			skipName = from.Name
		}
		acknowledgeUsed(run.pipeline, fromName, toCluster.Name, skipName, target, composition, decision.Revision, decision, run.currentTime())
	}
	run.noteRequeue(decision.RequeueAfter)
	return hopStatus(fromName, toCluster.Name, target, composition, decision), writeErr
}

func readFailedHop(fromName, toName, rolloutName, composition string, err error) rolloutsv1alpha1.PromotionHopStatus {
	return rolloutsv1alpha1.PromotionHopStatus{
		Rollout:     rolloutName,
		Composition: composition,
		From:        fromName,
		To:          toName,
		Action:      ActionWait,
		Reason:      ReasonReadFailed,
		Message:     err.Error(),
	}
}

func hopStatus(fromName, toName, rolloutName, composition string, decision Decision) rolloutsv1alpha1.PromotionHopStatus {
	hop := rolloutsv1alpha1.PromotionHopStatus{
		Rollout:     rolloutName,
		Composition: composition,
		Revision:    decision.Revision,
		From:        fromName,
		To:          toName,
		Action:      decision.Action,
		Reason:      decision.Reason,
		Message:     decision.Message,
	}
	if decision.Reason == ReasonDryRunRecorded {
		trigger := decision.Trigger
		hop.WouldStart = &trigger
	}
	return hop
}

func buildHopPolicy(
	run *pipelineRun,
	fromName string,
	toCluster rolloutsv1alpha1.PromotionCluster,
	rolloutName, composition string,
	from ClusterView,
) (HopPolicy, error) {
	policy := HopPolicy{
		Now:           run.currentTime(),
		Approval:      toCluster.Approval,
		RevisionMatch: toCluster.RevisionMatchEnabled(),
		DryRunChain:   run.pipeline.Spec.DryRunChainEnabled(),
	}
	if toCluster.Soak != nil && toCluster.Soak.Duration > 0 {
		policy.Soak = toCluster.Soak.Duration
	}
	skipRollout := rolloutName
	if from.Name != "" {
		skipRollout = from.Name
	}
	if !viewIsDryRun(from) {
		if rev, ok := matchingSkip(run.pipeline, fromName, skipRollout, composition); ok {
			policy.SkipRevision = rev
		}
	}
	revision := policyRevision(from, policy)
	if revision == "" {
		return policy, nil
	}
	if err := applyFleetGate(run, &policy, fromName, toCluster, composition, revision, from); err != nil {
		return HopPolicy{}, err
	}
	if from.Name == "" && toCluster.ApprovalRequired() {
		policy.Approved = approvePresent(run.pipeline, toCluster.Name, rolloutName, composition, revision)
	}
	return policy, nil
}

func applyFleetGate(
	run *pipelineRun,
	policy *HopPolicy,
	fromName string,
	toCluster rolloutsv1alpha1.PromotionCluster,
	composition, revision string,
	from ClusterView,
) error {
	if toCluster.MinCompletedPercent == nil {
		return nil
	}
	inFleet, err := inPromotionFleet(from, composition, toCluster.FleetSelector)
	if err != nil {
		return err
	}
	if !inFleet {
		return nil
	}
	matching, completed, err := countFleet(run.pipeline, run.catalog, fromName, composition, revision, toCluster.FleetSelector, run.read)
	if err != nil {
		return err
	}
	policy.FleetEnabled = true
	policy.MinCompletedPercent = *toCluster.MinCompletedPercent
	policy.FleetMatching = matching
	policy.FleetCompleted = completed
	return nil
}

func policyRevision(from ClusterView, policy HopPolicy) string {
	skip := policy.SkipRevision
	if viewIsDryRun(from) {
		skip = ""
	}
	if skip != "" {
		return skip
	}
	if !from.Found {
		return ""
	}
	revision, _, _, ok := predecessorRevision(from, policy)
	if !ok {
		return ""
	}
	return revision
}

func appendStart(
	ctx context.Context,
	run *pipelineRun,
	toName, rolloutName, fromName string,
	decision Decision,
) error {
	cl, err := run.clFor(toName)
	if err != nil {
		return err
	}
	if err := run.writer.AppendStart(ctx, cl, rolloutName, decision.Trigger); err != nil {
		return err
	}
	run.noteWrite(fromName, toName, decision.Trigger.Composition, decision.Revision)
	return nil
}

func resolveCatalog(ctx context.Context, run *pipelineRun) hopSource {
	if run.source != nil {
		return *run.source
	}
	return listCatalog(ctx, run.pipeline, run.clFor)
}

func listCatalog(
	ctx context.Context,
	pipeline *rolloutsv1alpha1.PromotionPipeline,
	clFor func(clusterName string) (client.Client, error),
) hopSource {
	catalog := hopSource{failures: make(map[string]error), listed: make(map[string]bool)}
	rollouts := map[string]struct{}{}
	compositions := map[string]map[string]struct{}{}
	for _, cluster := range pipeline.Spec.Clusters {
		cl, err := clFor(cluster.Name)
		if errors.Is(err, multicluster.ErrClusterNotFound) || (err == nil && cl == nil) {
			continue
		}
		if err != nil {
			catalog.failures[cluster.Name] = fmt.Errorf("get client for %s: %w", cluster.Name, err)
			continue
		}
		if err := collectRollouts(ctx, cl, cluster.Name, rollouts, compositions); err != nil {
			catalog.failures[cluster.Name] = err
			continue
		}
		catalog.listed[cluster.Name] = true
	}
	catalog.rollouts = sortedSet(rollouts)
	catalog.compositions = compositionLists(compositions)
	return catalog
}

func collectRollouts(ctx context.Context, cl client.Client, clusterName string, rollouts map[string]struct{}, compositions map[string]map[string]struct{}) error {
	list := &rolloutsv1alpha1.CompositionRolloutList{}
	if err := cl.List(ctx, list); err != nil {
		return fmt.Errorf("list CompositionRollout on %s: %w", clusterName, err)
	}
	if list.Continue != "" {
		return fmt.Errorf("list CompositionRollout on %s: incomplete list", clusterName)
	}
	for i := range list.Items {
		item := &list.Items[i]
		rollouts[item.Name] = struct{}{}
		names := compositions[item.Name]
		if names == nil {
			names = map[string]struct{}{}
			compositions[item.Name] = names
		}
		for _, composition := range item.Spec.Compositions {
			names[composition.Name] = struct{}{}
		}
		for _, composition := range item.Status.GovernedCompositions {
			names[composition] = struct{}{}
		}
	}
	return nil
}

func compositionLists(compositions map[string]map[string]struct{}) map[string][]string {
	out := make(map[string][]string, len(compositions))
	for rollout, names := range compositions {
		out[rollout] = sortedSet(names)
	}
	return out
}

func sortedSet(values map[string]struct{}) []string {
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func applyPipelineStatus(pipeline *rolloutsv1alpha1.PromotionPipeline, hops []rolloutsv1alpha1.PromotionHopStatus, engaged []string, failures map[string]error) {
	pipeline.Status.ObservedGeneration = pipeline.Generation
	pipeline.Status.Hops = hops
	ready, readyReason, readyMessage := readyCondition(pipeline, engaged)
	blocked, blockedReason, blockedMessage := blockedCondition(hops, failures)
	progressing, progressingReason, progressingMessage := progressingCondition(hops)
	setPipelineCondition(pipeline, rolloutsv1alpha1.PipelineReady, ready, readyReason, readyMessage)
	setPipelineCondition(pipeline, rolloutsv1alpha1.PipelineBlocked, blocked, blockedReason, blockedMessage)
	setPipelineCondition(pipeline, rolloutsv1alpha1.PipelineProgressing, progressing, progressingReason, progressingMessage)
}

func readyCondition(pipeline *rolloutsv1alpha1.PromotionPipeline, engaged []string) (metav1.ConditionStatus, string, string) {
	have := map[string]struct{}{}
	for _, name := range engaged {
		have[name] = struct{}{}
	}
	var missing []string
	for _, cluster := range pipeline.Spec.Clusters {
		if _, ok := have[cluster.Name]; !ok {
			missing = append(missing, cluster.Name)
		}
	}
	if len(missing) == 0 {
		return metav1.ConditionTrue, "ClustersEngaged", "Every pipeline cluster is engaged"
	}
	return metav1.ConditionFalse, "ClustersNotEngaged", "Not engaged: " + strings.Join(missing, ", ")
}

func blockedCondition(hops []rolloutsv1alpha1.PromotionHopStatus, failures map[string]error) (metav1.ConditionStatus, string, string) {
	if len(failures) != 0 {
		names := make([]string, 0, len(failures))
		for name := range failures {
			names = append(names, name)
		}
		sort.Strings(names)
		return metav1.ConditionTrue, ReasonReadFailed, "Cannot discover CompositionRollouts on: " + strings.Join(names, ", ")
	}
	for _, hop := range hops {
		if hop.Action == ActionBlocked {
			return metav1.ConditionTrue, "HopBlocked", hop.From + " to " + hop.To + " is blocked: " + hop.Reason
		}
	}
	return metav1.ConditionFalse, "NoBlockedHop", "No hop is blocked"
}

func progressingCondition(hops []rolloutsv1alpha1.PromotionHopStatus) (metav1.ConditionStatus, string, string) {
	for _, hop := range hops {
		if hop.Action == ActionWait || (hop.Action == ActionRecorded && hop.Reason == ReasonAlreadyWritten) {
			return metav1.ConditionTrue, "PromotionPending", "A hop is waiting for the next cluster to accept the revision"
		}
	}
	return metav1.ConditionFalse, "PromotionIdle", "No hop is waiting to open"
}

func setPipelineCondition(pipeline *rolloutsv1alpha1.PromotionPipeline, condType string, status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(&pipeline.Status.Conditions, metav1.Condition{
		Type:    condType,
		Status:  status,
		Reason:  reason,
		Message: message,
	})
}
