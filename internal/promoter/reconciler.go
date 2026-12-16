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
}

type hopSourceKey struct{}

type writeNote struct {
	from        string
	to          string
	composition string
	revision    string
}

type writeNoteKey struct{}

// withHopSource supplies rollout and composition names without listing.
// Production leaves this unset and lists each engaged cluster.
func withHopSource(ctx context.Context, source hopSource) context.Context {
	return context.WithValue(ctx, hopSourceKey{}, source)
}

func hopSourceFrom(ctx context.Context) (hopSource, bool) {
	source, ok := ctx.Value(hopSourceKey{}).(hopSource)
	return source, ok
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

	notes := []writeNote{}
	ctx = context.WithValue(ctx, writeNoteKey{}, &notes)
	ctx, sooner := withRequeue(ctx)
	if r.HubRollouts {
		source, err := r.hubCatalog(ctx, pipeline)
		if err != nil {
			return ctrl.Result{}, err
		}
		ctx = withHopSource(ctx, source)
	}
	read := func(clusterName, rolloutName, composition, wantRevision string) (ClusterView, error) {
		return r.readView(ctx, clusterName, rolloutName, composition, wantRevision)
	}
	hops, err := reconcilePipeline(ctx, pipeline, read, r.Writer, func(clusterName string) (client.Client, error) {
		if r.HubRollouts {
			return r.Local, nil
		}
		return r.clientFor(ctx, clusterName)
	})
	r.recordMetrics(pipeline.Name, hops, notes)
	if statusErr := r.writeStatus(ctx, pipeline, hops); statusErr != nil && err == nil {
		return ctrl.Result{}, statusErr
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: requeueAfter(sooner)}, nil
}

func requeueAfter(sooner *time.Duration) time.Duration {
	if sooner != nil && *sooner > 0 && *sooner < requeueInterval {
		return *sooner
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

func (r *PromoterReconciler) writeStatus(ctx context.Context, pipeline *rolloutsv1alpha1.PromotionPipeline, hops []rolloutsv1alpha1.PromotionHopStatus) error {
	engaged := []string(nil)
	if r.Provider != nil {
		engaged = r.Provider.Names()
	}
	applyPipelineStatus(pipeline, hops, engaged)
	if err := r.Local.Status().Update(ctx, pipeline); err != nil {
		return fmt.Errorf("update PromotionPipeline status: %w", err)
	}
	return nil
}

func reconcilePipeline(
	ctx context.Context,
	pipeline *rolloutsv1alpha1.PromotionPipeline,
	read func(clusterName, rolloutName, composition, wantRevision string) (ClusterView, error),
	writer TriggerWriter,
	clFor func(clusterName string) (client.Client, error),
) ([]rolloutsv1alpha1.PromotionHopStatus, error) {
	names, compositions, err := catalogFor(ctx, pipeline, clFor)
	if err != nil {
		return nil, err
	}
	var hops []rolloutsv1alpha1.PromotionHopStatus
	var writeErr error
	for _, rolloutName := range names {
		for _, composition := range compositions[rolloutName] {
			for i := 0; i < len(pipeline.Spec.Clusters)-1; i++ {
				fromName := pipeline.Spec.Clusters[i].Name
				toCluster := pipeline.Spec.Clusters[i+1]
				hop, hopErr := reconcileHop(ctx, pipeline, fromName, toCluster, rolloutName, composition, read, writer, clFor, &writeErr)
				if hopErr != nil {
					return hops, hopErr
				}
				hops = append(hops, hop)
			}
		}
	}
	return hops, writeErr
}

func reconcileHop(
	ctx context.Context,
	pipeline *rolloutsv1alpha1.PromotionPipeline,
	fromName string,
	toCluster rolloutsv1alpha1.PromotionCluster,
	rolloutName, composition string,
	read func(clusterName, rolloutName, composition, wantRevision string) (ClusterView, error),
	writer TriggerWriter,
	clFor func(clusterName string) (client.Client, error),
	writeErr *error,
) (rolloutsv1alpha1.PromotionHopStatus, error) {
	from, err := read(fromName, rolloutName, composition, "")
	if err != nil {
		return rolloutsv1alpha1.PromotionHopStatus{}, err
	}
	policy, err := buildHopPolicy(ctx, pipeline, fromName, toCluster, rolloutName, composition, from, read, clFor)
	if err != nil {
		return rolloutsv1alpha1.PromotionHopStatus{}, err
	}
	to, err := read(toCluster.Name, rolloutName, composition, policyRevision(from, policy))
	if err != nil {
		return rolloutsv1alpha1.PromotionHopStatus{}, err
	}
	if to.Name != "" && toCluster.ApprovalRequired() {
		policy.Approved = approvePresent(pipeline, toCluster.Name, to.Name, composition, policyRevision(from, policy))
	}
	target := rolloutName
	if to.Name != "" {
		target = to.Name
	}
	decision := DecideHopPolicy(from, to, composition, policy)
	wrote := false
	if decision.Action == ActionWriteStart && *writeErr == nil {
		if err := appendStart(ctx, clFor, writer, toCluster.Name, target, fromName, decision); err != nil {
			*writeErr = err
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
		acknowledgeUsed(pipeline, fromName, toCluster.Name, skipName, target, composition, decision.Revision, decision, nowFrom(ctx))
	}
	noteRequeue(ctx, decision.RequeueAfter)
	return hopStatus(fromName, toCluster.Name, target, composition, decision), nil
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
	ctx context.Context,
	pipeline *rolloutsv1alpha1.PromotionPipeline,
	fromName string,
	toCluster rolloutsv1alpha1.PromotionCluster,
	rolloutName, composition string,
	from ClusterView,
	read func(clusterName, rolloutName, composition, wantRevision string) (ClusterView, error),
	clFor func(clusterName string) (client.Client, error),
) (HopPolicy, error) {
	policy := HopPolicy{
		Now:           nowFrom(ctx),
		Approval:      toCluster.Approval,
		RevisionMatch: toCluster.RevisionMatchEnabled(),
		DryRunChain:   pipeline.Spec.DryRunChainEnabled(),
	}
	if toCluster.Soak != nil && toCluster.Soak.Duration > 0 {
		policy.Soak = toCluster.Soak.Duration
	}
	skipRollout := rolloutName
	if from.Name != "" {
		skipRollout = from.Name
	}
	if !viewIsDryRun(from) {
		if rev, ok := matchingSkip(pipeline, fromName, skipRollout, composition); ok {
			policy.SkipRevision = rev
		}
	}
	revision := policyRevision(from, policy)
	if revision == "" {
		return policy, nil
	}
	if err := applyFleetGate(ctx, &policy, pipeline, fromName, toCluster, composition, revision, from, read, clFor); err != nil {
		return HopPolicy{}, err
	}
	if from.Name == "" && toCluster.ApprovalRequired() {
		policy.Approved = approvePresent(pipeline, toCluster.Name, rolloutName, composition, revision)
	}
	return policy, nil
}

func applyFleetGate(
	ctx context.Context,
	policy *HopPolicy,
	pipeline *rolloutsv1alpha1.PromotionPipeline,
	fromName string,
	toCluster rolloutsv1alpha1.PromotionCluster,
	composition, revision string,
	from ClusterView,
	read func(clusterName, rolloutName, composition, wantRevision string) (ClusterView, error),
	clFor func(clusterName string) (client.Client, error),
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
	matching, completed, err := countFleet(ctx, pipeline, fromName, composition, revision, toCluster.FleetSelector, read, clFor)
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
	clFor func(clusterName string) (client.Client, error),
	writer TriggerWriter,
	toName, rolloutName, fromName string,
	decision Decision,
) error {
	cl, err := clFor(toName)
	if err != nil {
		return err
	}
	if err := writer.AppendStart(ctx, cl, rolloutName, decision.Trigger); err != nil {
		return err
	}
	noteWrite(ctx, fromName, toName, decision.Trigger.Composition, decision.Revision)
	return nil
}

type clockKey struct{}

type requeueKey struct{}

func withNow(ctx context.Context, now time.Time) context.Context {
	return context.WithValue(ctx, clockKey{}, now)
}

func nowFrom(ctx context.Context) time.Time {
	now, _ := ctx.Value(clockKey{}).(time.Time)
	if now.IsZero() {
		return time.Now()
	}
	return now
}

func withRequeue(ctx context.Context) (context.Context, *time.Duration) {
	after := time.Duration(0)
	return context.WithValue(ctx, requeueKey{}, &after), &after
}

func noteRequeue(ctx context.Context, after time.Duration) {
	if after <= 0 {
		return
	}
	dest, _ := ctx.Value(requeueKey{}).(*time.Duration)
	if dest == nil || (*dest > 0 && after >= *dest) {
		return
	}
	*dest = after
}

func noteWrite(ctx context.Context, from, to, composition, revision string) {
	notes, _ := ctx.Value(writeNoteKey{}).(*[]writeNote)
	if notes == nil {
		return
	}
	*notes = append(*notes, writeNote{from: from, to: to, composition: composition, revision: revision})
}

func catalogFor(
	ctx context.Context,
	pipeline *rolloutsv1alpha1.PromotionPipeline,
	clFor func(clusterName string) (client.Client, error),
) ([]string, map[string][]string, error) {
	if source, ok := hopSourceFrom(ctx); ok {
		return append([]string(nil), source.rollouts...), source.compositions, nil
	}
	return listCatalog(ctx, pipeline, clFor)
}

func listCatalog(
	ctx context.Context,
	pipeline *rolloutsv1alpha1.PromotionPipeline,
	clFor func(clusterName string) (client.Client, error),
) ([]string, map[string][]string, error) {
	rollouts := map[string]struct{}{}
	compositions := map[string]map[string]struct{}{}
	for _, cluster := range pipeline.Spec.Clusters {
		cl, err := clFor(cluster.Name)
		if err != nil {
			if errors.Is(err, multicluster.ErrClusterNotFound) {
				continue
			}
			return nil, nil, err
		}
		if cl == nil {
			continue
		}
		if err := collectRollouts(ctx, cl, cluster.Name, rollouts, compositions); err != nil {
			return nil, nil, err
		}
	}
	return sortedSet(rollouts), compositionLists(compositions), nil
}

func collectRollouts(ctx context.Context, cl client.Client, clusterName string, rollouts map[string]struct{}, compositions map[string]map[string]struct{}) error {
	list := &rolloutsv1alpha1.CompositionRolloutList{}
	if err := cl.List(ctx, list); err != nil {
		return fmt.Errorf("list CompositionRollout on %s: %w", clusterName, err)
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

func applyPipelineStatus(pipeline *rolloutsv1alpha1.PromotionPipeline, hops []rolloutsv1alpha1.PromotionHopStatus, engaged []string) {
	pipeline.Status.ObservedGeneration = pipeline.Generation
	pipeline.Status.Hops = hops
	ready, readyReason, readyMessage := readyCondition(pipeline, engaged)
	blocked, blockedReason, blockedMessage := blockedCondition(hops)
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

func blockedCondition(hops []rolloutsv1alpha1.PromotionHopStatus) (metav1.ConditionStatus, string, string) {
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
