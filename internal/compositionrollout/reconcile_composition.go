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

package compositionrollout

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/metrics"
	"github.com/kanzifucius/xr-rollout-controller/internal/rollout"
	"github.com/kanzifucius/xr-rollout-controller/internal/xp"
)

const periodicRequeue = 30 * time.Second

type compositionReconcileResult struct {
	requeueAfter time.Duration
}

func (r *CompositionRolloutReconciler) pauseOnOperationalError(
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	target rolloutsv1alpha1.CompositionTarget,
	state *rolloutsv1alpha1.CompositionRolloutState,
	err error,
) {
	if !r.noteCredentialDenied(cc, cr, target, state, err) {
		r.noteCompositionUnavailable(cc, cr, target, state, err)
	}
}

func (r *CompositionRolloutReconciler) reconcileComposition(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	target rolloutsv1alpha1.CompositionTarget,
	state *rolloutsv1alpha1.CompositionRolloutState,
	forest rolloutForest, //nolint:unparam // Flat path passes an empty forest; OwnerTree uses reconcileOwnerTree.
) compositionReconcileResult {
	res := compositionReconcileResult{requeueAfter: periodicRequeue}

	latest, err := r.listCompositionRevisions(ctx, cc, target.Name)
	if err != nil {
		r.pauseOnOperationalError(cc, cr, target, state, err)
		return res
	}
	// An empty list is conclusive evidence that an in-flight target is
	// gone. Still process revision-bound triggers, in particular Abort.
	if latest.name == "" && activeRevision(state, latest.name) == "" {
		r.pauseOnOperationalError(cc, cr, target, state, fmt.Errorf("no composition revisions for %q", target.Name))
		return res
	}

	gvk, err := r.compositeTypeGVK(ctx, cc, target.Name)
	if err != nil {
		r.pauseOnOperationalError(cc, cr, target, state, err)
		return res
	}
	if err := r.ensureXRWatch(cc, gvk); err != nil {
		r.pauseOnOperationalError(cc, cr, target, state, err)
		return res
	}

	xrs, err := r.listXRs(ctx, cc, gvk)
	if err != nil {
		r.pauseOnOperationalError(cc, cr, target, state, err)
		return res
	}

	// Access succeeded; clear a prior CompositionUnavailable pause so this
	// composition can resume without an explicit Resume trigger.
	clearCompositionUnavailable(state)

	activeRev := activeRevision(state, latest.name)
	managed, unmanaged := partitionManaged(xrs, target)
	state.TotalXRs = int32(len(managed)) + unmanaged
	state.UnmanagedXRs = unmanaged
	fleet := observeManagedOrdered(managed, state, activeRev, cr.Spec.DryRunEnabled(), cr.Spec.EffectiveOrdering(), forest, target.Name)

	logger := rolloutLogger(ctx, cc, cr, target.Name)
	logger.V(1).Info("listed managed XRs",
		"gvk", gvk.String(),
		"listedXRs", len(xrs),
		"managedXRs", len(managed),
		"unmanagedXRs", unmanaged,
		"updatedXRs", state.UpdatedXRs,
		"pendingXRs", len(managed)-int(state.UpdatedXRs),
		"canaryXRs", len(state.CanarySelected()),
		"ordering", string(cr.Spec.EffectiveOrdering()),
	)

	if r.reconcileCanaryShrink(ctx, cc, cr, target, state, fleet.byKey, gvk) {
		return res
	}

	trigger := rollout.FindPendingTrigger(cr.Spec.Triggers, state.AcknowledgedTriggers, target.Name)

	if settleDryRun(cc.environment, cr, state) {
		return res
	}

	_, targetPresent := latest.revisions[state.TargetRevision.Name]

	in := rollout.Input{
		Phase:                 state.Phase,
		Suspend:               cr.Spec.Suspend,
		AutoStart:             cr.Spec.AutoStartEnabled(),
		OnNewRevision:         cr.Spec.OnNewRevision,
		PromotionPolicy:       cr.Spec.Promotion.PromotionPolicyFor(cc.environment),
		LatestRevisionName:    latest.name,
		LatestRevisionNumber:  latest.revision,
		TargetRevisionName:    state.TargetRevision.Name,
		TargetRevisionNumber:  state.TargetRevision.Revision,
		AbortedRevision:       state.AbortedRevision,
		PhaseBeforePause:      state.PhaseBeforePause,
		Trigger:               trigger,
		TargetRevisionMissing: !targetPresent,
	}

	fleet.evaluateHealth(&in, state, &cr.Spec)
	out := rollout.Transition(in)

	if err := r.applyTransition(ctx, cc, cr, target, state, out, trigger, fleet, latest, forest); err != nil {
		// applyTransition should isolate operational failures itself. Keep a
		// belt-and-braces pause so siblings still get a status write.
		r.noteCompositionUnavailable(cc, cr, target, state, err)
		return res
	}

	res.requeueAfter = r.timingRequeue(state)
	return res
}

func (r *CompositionRolloutReconciler) applyTransition(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	target rolloutsv1alpha1.CompositionTarget,
	state *rolloutsv1alpha1.CompositionRolloutState,
	out rollout.Output,
	trigger *rolloutsv1alpha1.RolloutTrigger,
	fleet managedSnapshot,
	latest revisionRecord,
	forest rolloutForest,
) error {
	if out.MarkCompleted {
		if state.Wave != nil {
			state.Wave.Total = state.Wave.Current
		}
	}
	out, dryCompleted := rollout.SuppressDryRunCompletion(out, cr.Spec.DryRunEnabled())

	logger := rolloutLogger(ctx, cc, cr, target.Name)
	managed := fleet.managed
	pendingCount := len(managed) - int(state.UpdatedXRs)
	loggedTransition := false

	prevPhase := state.Phase
	if out.PauseReason != nil {
		r.pauseComposition(cc, cr, target.Name, state, out.PauseReason.Reason, out.PauseReason.Message)
		if prevPhase != rolloutsv1alpha1.PhasePaused {
			logger.Info("rollout paused", append([]any{"from", string(prevPhase)}, managedLogValues(state, pendingCount)...)...)
			loggedTransition = true
		}
	} else {
		state.Phase = out.Phase
		if state.Phase != rolloutsv1alpha1.PhasePaused {
			state.PauseReason = nil
		}
	}
	state.PhaseBeforePause = out.PhaseBeforePause

	if out.ClearAbort {
		state.AbortedRevision = ""
	}
	if out.MarkAborted {
		state.AbortedRevision = state.TargetRevision.Name
		cc.recorder.Eventf(cr, "Normal", "RolloutAborted", "composition %s rollout aborted", target.Name)
		logger.Info("rollout aborted", append([]any{"from", string(prevPhase)}, managedLogValues(state, pendingCount)...)...)
		loggedTransition = true
	}
	if out.MarkCompleted {
		now := metav1.Now()
		state.CompletedAt = &now
		cc.recorder.Eventf(cr, "Normal", "RolloutCompleted", "composition %s rollout completed", target.Name)
		logger.Info("rollout completed", append([]any{"from", string(prevPhase)}, managedLogValues(state, pendingCount)...)...)
		loggedTransition = true
	}
	if dryCompleted {
		if state.DryRun == nil {
			state.DryRun = &rolloutsv1alpha1.DryRunStatus{}
		}
		now := metav1.Now()
		state.DryRun.CompletedAt = &now
		state.DryRun.Active = true
		state.DryRun.Promotion = cr.Spec.Promotion.PromotionPolicyFor(cc.environment)
		logger.Info("dry run completed", managedLogValues(state, pendingCount)...)
		loggedTransition = true
	}
	if out.Supersede {
		cc.recorder.Eventf(cr, "Normal", "RolloutSuperseded", "composition %s superseded by newer revision", target.Name)
		logger.Info("rollout superseded", append([]any{"from", string(prevPhase)}, managedLogValues(state, pendingCount)...)...)
		loggedTransition = true
	}

	if out.StartRollout {
		state.TargetRevision = rolloutsv1alpha1.RevisionInfo{Name: latest.name, Revision: latest.revision}
		state.SourceRevision = managedSourceRevision(managed, latest.revisions)
		now := metav1.Now()
		state.StartedAt = &now
		state.CompletedAt = nil
		state.SoakEndsAt = nil
		state.Canary = nil
		state.Wave = nil
		rollout.ApplyCycleChange(state, out, trigger)
		if cr.Spec.DryRunEnabled() {
			state.DryRun = rollout.ResetSimulationLog(state.DryRun, cr.Spec.Promotion.PromotionPolicyFor(cc.environment))
		}
		if err := r.startCanaries(ctx, cc, cr, target, state, fleet, forest); err != nil {
			r.noteCompositionUnavailable(cc, cr, target, state, err)
			return nil
		}
		if out.Supersede {
			pendingCount = 0
			for i := range managed {
				if xp.GetCompositionRevisionRef(&managed[i]) != latest.name {
					pendingCount++
				}
			}
			state.UpdatedXRs = int32(len(managed) - pendingCount)
		}
		cc.recorder.Eventf(cr, "Normal", "RolloutStarted", "composition %s rollout started for revision %s", target.Name, latest.name)
		logger.Info("rollout started", append([]any{
			"from", string(prevPhase),
			"upgradeCandidates", pendingCount,
		}, managedLogValues(state, pendingCount)...)...)
		loggedTransition = true
	}

	patchRev := activeRevision(state, latest.name)

	if out.EnterSoak {
		now := metav1.Now()
		soakEnd := metav1.NewTime(now.Add(cr.Spec.Soak.Duration.Duration))
		state.SoakEndsAt = &soakEnd
		cc.recorder.Eventf(cr, "Normal", "SoakStarted", "composition %s soak until %s", target.Name, soakEnd.Format(time.RFC3339))
		logger.Info("soak started", append([]any{
			"from", string(prevPhase),
			"soakEndsAt", soakEnd.Format(time.RFC3339),
		}, managedLogValues(state, pendingCount)...)...)
		loggedTransition = true
	}

	if out.EnterPromoting {
		remainder := fleet.pendingWave
		state.Wave = &rolloutsv1alpha1.WaveStatus{Current: 0, Total: r.waveTotal(len(remainder), cr.Spec.Waves.BatchSize)}
		cc.recorder.Eventf(cr, "Normal", "Approved", "composition %s entering promotion", target.Name)
		logger.Info("promotion started", append([]any{
			"from", string(prevPhase),
			"remainderXRs", len(remainder),
		}, managedLogValues(state, pendingCount)...)...)
		loggedTransition = true
	}

	if prevPhase != state.Phase && !loggedTransition {
		logger.Info("phase changed", append([]any{"from", string(prevPhase), "to", string(state.Phase)}, managedLogValues(state, pendingCount)...)...)
	}

	if out.AcknowledgeTrigger && trigger != nil {
		ack := rolloutsv1alpha1.AcknowledgedTrigger{
			Action:         trigger.Action,
			Revision:       trigger.Revision,
			Actor:          trigger.Actor,
			Outcome:        out.TriggerOutcome,
			AcknowledgedAt: ptrTime(metav1.Now()),
		}
		state.AcknowledgedTriggers = append(state.AcknowledgedTriggers, ack)
		if out.TriggerOutcome == rollout.TriggerOutcomeStale {
			cc.recorder.Event(cr, "Warning", "TriggerIgnored", fmt.Sprintf("stale trigger for composition %s", target.Name))
		}
	}

	switch state.Phase {
	case rolloutsv1alpha1.PhaseCanarying:
		return r.patchCanaries(ctx, cc, cr, target, state, fleet.byKey, patchRev, forest)
	case rolloutsv1alpha1.PhasePromoting:
		return r.promoteWave(ctx, cc, cr, target, state, fleet, patchRev, forest)
	case rolloutsv1alpha1.PhaseIdle,
		rolloutsv1alpha1.PhaseSoaking,
		rolloutsv1alpha1.PhaseAwaitingApproval,
		rolloutsv1alpha1.PhasePaused,
		rolloutsv1alpha1.PhaseCompleted,
		rolloutsv1alpha1.PhaseAborted:
		return nil
	default:
		_ = impossiblePhase(state.Phase)
		return nil
	}
}

func ptrTime(t metav1.Time) *metav1.Time {
	return &t
}

func partitionManaged(
	all []unstructured.Unstructured,
	target rolloutsv1alpha1.CompositionTarget,
) (managed []unstructured.Unstructured, unmanaged int32) {
	var namespaces []string
	var sel *metav1.LabelSelector
	if target.XRSelector != nil {
		namespaces = target.XRSelector.Namespaces
		sel = target.XRSelector.LabelSelector
	}

	for i := range all {
		u := &all[i]
		if xp.GetCompositionRefName(u) != target.Name {
			continue
		}
		if xp.GetCompositionUpdatePolicy(u) != xp.ManualCompositionUpdatePolicy {
			unmanaged++
			continue
		}
		if !xp.MatchesXRSelector(u, namespaces, sel) {
			continue
		}
		managed = append(managed, *u)
	}
	return managed, unmanaged
}

func (r *CompositionRolloutReconciler) startCanaries(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	target rolloutsv1alpha1.CompositionTarget,
	state *rolloutsv1alpha1.CompositionRolloutState,
	fleet managedSnapshot,
	forest rolloutForest,
) error {
	managed := fleet.managed
	var candidates []rollout.Candidate
	flatCandidates := func() []rollout.Candidate {
		out := make([]rollout.Candidate, 0, len(managed))
		for i := range managed {
			u := &managed[i]
			out = append(out, rollout.Candidate{
				Namespace: u.GetNamespace(),
				Name:      u.GetName(),
				UID:       string(u.GetUID()),
			})
		}
		return out
	}
	switch cr.Spec.EffectiveOrdering() {
	case rolloutsv1alpha1.OrderingOwnerTree:
		candidates = forest.forest.RootsForComposition(target.Name)
		if len(candidates) == 0 && len(managed) > 0 {
			inForest := false
			for i := range managed {
				if _, ok := forest.forest.FindByRef(managed[i].GetNamespace(), managed[i].GetName()); ok {
					inForest = true
					break
				}
			}
			if !inForest {
				// Forest was not built (or empty); treat every managed XR as a root.
				candidates = flatCandidates()
			}
		}
	case rolloutsv1alpha1.OrderingFlat:
		candidates = flatCandidates()
	default:
		_ = impossibleOrdering(cr.Spec.EffectiveOrdering())
		candidates = flatCandidates()
	}

	labelMatch := func(c rollout.Candidate) bool {
		if cr.Spec.Canary.LabelSelector == nil {
			return true
		}
		u, ok := fleet.byKey[rolloutsv1alpha1.XRKey(c.Namespace, c.Name)]
		if !ok {
			return false
		}
		return xp.MatchesXRSelector(u, nil, cr.Spec.Canary.LabelSelector)
	}

	selected, err := rollout.SelectCanaries(
		candidates,
		cr.Spec.Canary.Strategy,
		cr.Spec.Canary.Count,
		cr.Spec.Canary.Percent,
		cr.Spec.Canary.PreferredNamespaces,
		labelMatch,
	)
	if err != nil {
		return err
	}
	if len(selected) == 0 {
		// Dependent-only: this composition has Manual XRs, but none are roots
		// in the fleet forest (parents live on other compositions). Skip
		// CanarySetEmpty and wait for parent trees. An empty LabelSelector
		// match against real roots still pauses.
		if cr.Spec.EffectiveOrdering() == rolloutsv1alpha1.OrderingOwnerTree &&
			len(candidates) == 0 && len(managed) > 0 {
			state.Canary = nil
			rolloutLogger(ctx, cc, cr, target.Name).Info("canary skipped: dependent-only composition",
				"managedXRs", len(managed),
				"targetRevision", state.TargetRevision.Name,
			)
			return nil
		}
		r.pauseComposition(cc, cr, target.Name, state, rolloutsv1alpha1.PauseReasonCanarySetEmpty, "no XRs matched canary selection")
		return nil
	}

	refs := make([]rolloutsv1alpha1.XRRef, 0, len(selected))
	for i := range selected {
		refs = append(refs, rolloutsv1alpha1.XRRef{Namespace: selected[i].Namespace, Name: selected[i].Name})
	}
	state.Canary = &rolloutsv1alpha1.CanaryStatus{Selected: refs}
	unit := "canaries"
	if cr.Spec.EffectiveOrdering() == rolloutsv1alpha1.OrderingOwnerTree {
		unit = "canary roots"
	}
	cc.recorder.Eventf(cr, "Normal", "CanarySelected", "composition %s selected %d %s", target.Name, len(refs), unit)
	rolloutLogger(ctx, cc, cr, target.Name).Info("canary selected",
		"strategy", string(cr.Spec.Canary.Strategy),
		"ordering", string(cr.Spec.EffectiveOrdering()),
		"canaryXRs", len(refs),
		"managedXRs", len(managed),
		"targetRevision", state.TargetRevision.Name,
		"selected", refsLog(refs),
	)
	return nil
}

func (r *CompositionRolloutReconciler) patchCanaries(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	target rolloutsv1alpha1.CompositionTarget,
	state *rolloutsv1alpha1.CompositionRolloutState,
	managed xrIndex,
	revName string,
	forest rolloutForest,
) error {
	logger := rolloutLogger(ctx, cc, cr, target.Name)
	var firstErr error
	var failedRefs []string
	for _, ref := range state.CanarySelected() {
		members := []rollout.Candidate{{Namespace: ref.Namespace, Name: ref.Name}}
		if cr.Spec.EffectiveOrdering() == rolloutsv1alpha1.OrderingOwnerTree {
			node, ok := forest.forest.FindByRef(ref.Namespace, ref.Name)
			if ok {
				members = forest.forest.Expand(node.Candidate)
			}
		}
		for _, member := range members {
			memberRef := rolloutsv1alpha1.XRRef{Namespace: member.Namespace, Name: member.Name}
			key := rolloutsv1alpha1.XRKey(member.Namespace, member.Name)
			u := managed[key]
			memberRev := revName
			memberComp := target.Name
			if u == nil && cr.Spec.EffectiveOrdering() == rolloutsv1alpha1.OrderingOwnerTree {
				u = forest.byKey[key]
				if comp, ok := forest.compByKey[key]; ok {
					memberComp = comp
				}
				if rev, ok := forest.revisionByComposition[memberComp]; ok && rev != "" {
					memberRev = rev
				} else {
					continue
				}
			}
			if u == nil {
				continue
			}
			if memberComp != target.Name && cr.Spec.EffectiveOrdering() == rolloutsv1alpha1.OrderingOwnerTree {
				// Cross-composition dependent: patch against that composition's
				// revision stream, recorded on the parent composition's dry-run log.
			} else if memberComp != target.Name {
				continue
			}
			if cr.Spec.DryRunEnabled() && rollout.IsSimulated(state.Simulation(), memberRef.Namespace, memberRef.Name, memberRev) {
				continue
			}
			if !cr.Spec.DryRunEnabled() && xp.GetCompositionRevisionRef(u) == memberRev {
				continue
			}
			logger.V(1).Info("patching XR revision", "xr", memberRef.String(), "revision", memberRev, "stage", "Canary", "composition", memberComp)
			added, err := applyRevision(cr.Spec.DryRunEnabled(), state, memberRef, memberRev, rolloutsv1alpha1.DryRunStageCanary, 0, func() error {
				return r.patchXRRevision(ctx, cc, u, memberRev)
			})
			if err != nil {
				metrics.IncUpdateErrors(cc.cluster, cr.Name, memberComp, r.MetricsAggregateOnly)
				failedRefs = append(failedRefs, memberRef.String())
				if firstErr == nil {
					firstErr = err
				}
				logger.Error(err, "patch canary XR", "xr", memberRef.String())
				continue
			}
			if cr.Spec.DryRunEnabled() {
				if added && cc.recorder != nil {
					cc.recorder.Eventf(cr, "Normal", "DryRun", "composition %s would set %s compositionRevisionRef to %s", memberComp, memberRef.String(), memberRev)
				}
				continue
			}
			metrics.IncUpdates(cc.cluster, cr.Name, memberComp, r.MetricsAggregateOnly)
		}
	}
	if firstErr != nil {
		r.pausePatchBatch(ctx, cc, cr, target.Name, state, firstErr, failedRefs)
	}
	return nil
}

func (r *CompositionRolloutReconciler) pausePatchBatch(
	ctx context.Context, cc clusterClients, cr *rolloutsv1alpha1.CompositionRollout, name string,
	state *rolloutsv1alpha1.CompositionRolloutState, err error, failedRefs []string,
) {
	msg := fmt.Sprintf("%s (%d XR(s): %s)", err.Error(), len(failedRefs), strings.Join(failedRefs, ","))
	r.pauseComposition(cc, cr, name, state, pauseReasonForPatch(err), msg)
	rolloutLogger(ctx, cc, cr, name).Info("rollout paused", append([]any{
		"from", string(state.PhaseBeforePause), "failedXRs", len(failedRefs),
	}, managedLogValues(state, 0)...)...)
}

func (r *CompositionRolloutReconciler) promoteWave(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	target rolloutsv1alpha1.CompositionTarget,
	state *rolloutsv1alpha1.CompositionRolloutState,
	fleet managedSnapshot,
	revName string,
	forest rolloutForest,
) error {
	if state.Wave != nil && state.Wave.WaveEndsAt != nil && time.Now().Before(state.Wave.WaveEndsAt.Time) {
		return nil
	}

	batch := rollout.ComputeBatchSize(len(fleet.pendingWave), cr.Spec.Waves.BatchSize)
	batchRoots := rollout.SelectNextWave(fleet.pendingWave, batch)
	if len(batchRoots) == 0 {
		return nil
	}

	type patchJob struct {
		ref      rolloutsv1alpha1.XRRef
		u        *unstructured.Unstructured
		revision string
		comp     string
	}
	jobs := make([]patchJob, 0, len(batchRoots))
	for i := range batchRoots {
		c := batchRoots[i]
		members := []rollout.Candidate{c}
		if cr.Spec.EffectiveOrdering() == rolloutsv1alpha1.OrderingOwnerTree {
			node, ok := forest.forest.FindByRef(c.Namespace, c.Name)
			if ok {
				members = forest.forest.Expand(node.Candidate)
			} else if c.UID != "" {
				members = forest.forest.Expand(c)
			}
		}
		for _, member := range members {
			key := rolloutsv1alpha1.XRKey(member.Namespace, member.Name)
			u := fleet.byKey[key]
			comp := target.Name
			memberRev := revName
			if u == nil && cr.Spec.EffectiveOrdering() == rolloutsv1alpha1.OrderingOwnerTree {
				u = forest.byKey[key]
				if name, ok := forest.compByKey[key]; ok {
					comp = name
				}
				if rev, ok := forest.revisionByComposition[comp]; ok && rev != "" {
					memberRev = rev
				} else {
					continue
				}
			}
			if u == nil {
				continue
			}
			jobs = append(jobs, patchJob{
				ref:      rolloutsv1alpha1.XRRef{Namespace: member.Namespace, Name: member.Name},
				u:        u,
				revision: memberRev,
				comp:     comp,
			})
		}
	}

	logger := rolloutLogger(ctx, cc, cr, target.Name)
	waveStatus := state.EnsureWave()
	waveNo := waveStatus.Current + 1
	if cr.Spec.DryRunEnabled() {
		for _, job := range jobs {
			added, err := applyRevision(true, state, job.ref, job.revision, rolloutsv1alpha1.DryRunStageWave, waveNo, func() error {
				return nil
			})
			if err != nil {
				r.pausePatchBatch(ctx, cc, cr, target.Name, state, err, []string{job.ref.String()})
				return nil
			}
			if added && cc.recorder != nil {
				cc.recorder.Eventf(cr, "Normal", "DryRun", "composition %s would set %s compositionRevisionRef to %s", job.comp, job.ref.String(), job.revision)
			}
		}
	} else {
		sem := semaphore.NewWeighted(int64(cr.Spec.Waves.MaxConcurrent()))
		var wg sync.WaitGroup
		var mu sync.Mutex
		var firstErr error
		var failedRefs []string
		for i := range jobs {
			job := jobs[i]
			if err := sem.Acquire(ctx, 1); err != nil {
				wg.Wait()
				r.pauseComposition(cc, cr, target.Name, state, pauseReasonForPatch(err), fmt.Sprintf("wave concurrency: %v", err))
				return nil
			}
			wg.Add(1)
			go func(job patchJob) {
				defer wg.Done()
				defer sem.Release(1)
				logger.V(1).Info("patching XR revision",
					"xr", job.ref.String(), "revision", job.revision, "stage", "Wave", "wave", waveNo, "composition", job.comp)
				_, err := applyRevision(false, state, job.ref, job.revision, rolloutsv1alpha1.DryRunStageWave, waveNo, func() error {
					return r.patchXRRevision(ctx, cc, job.u, job.revision)
				})
				if err != nil {
					metrics.IncUpdateErrors(cc.cluster, cr.Name, job.comp, r.MetricsAggregateOnly)
					mu.Lock()
					failedRefs = append(failedRefs, job.ref.String())
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					logger.Error(err, "patch wave XR", "xr", job.ref.String())
					return
				}
				metrics.IncUpdates(cc.cluster, cr.Name, job.comp, r.MetricsAggregateOnly)
			}(job)
		}
		wg.Wait()
		if firstErr != nil {
			r.pausePatchBatch(ctx, cc, cr, target.Name, state, firstErr, failedRefs)
			return nil
		}
	}

	waveStatus = state.EnsureWave()
	waveStatus.Current++
	if waveStatus.Total == 0 {
		waveStatus.Total = r.waveTotal(len(fleet.pendingWave), cr.Spec.Waves.BatchSize)
	}
	waveStatus.Selected = candidatesToRefs(batchRoots)
	now := metav1.Now()
	end := metav1.NewTime(now.Add(cr.Spec.Waves.WaveSoak.Duration))
	waveStatus.WaveEndsAt = &end
	if cc.recorder != nil {
		cc.recorder.Eventf(cr, "Normal", "WaveStarted", "composition %s wave %d", target.Name, waveStatus.Current)
	}
	rolloutLogger(ctx, cc, cr, target.Name).Info("wave started", append([]any{
		"waveSize", len(batchRoots),
		"remainingPending", len(fleet.pendingWave) - len(batchRoots),
		"waveEndsAt", end.Format(time.RFC3339),
		"ordering", string(cr.Spec.EffectiveOrdering()),
	}, managedLogValues(state, len(fleet.pendingWave)-len(batchRoots))...)...)
	return nil
}

func (r *CompositionRolloutReconciler) waveTotal(pendingCount int, batch intstr.IntOrString) int32 {
	n := pendingCount
	if n == 0 {
		return 0
	}
	batchSize := rollout.ComputeBatchSize(n, batch)
	total := 0
	rem := n
	for rem > 0 {
		w := rollout.ComputeBatchSize(rem, batch)
		if w == 0 {
			w = batchSize
		}
		if w > rem {
			w = rem
		}
		total++
		rem -= w
	}
	return int32(total)
}
