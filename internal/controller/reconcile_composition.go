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

package controller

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
	metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
}

func (r *CompositionRolloutReconciler) reconcileComposition(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	target rolloutsv1alpha1.CompositionTarget,
	state *rolloutsv1alpha1.CompositionRolloutState,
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
	managed, unmanaged := partitionFleet(xrs, target)
	state.TotalXRs = int32(len(managed)) + unmanaged
	state.UnmanagedXRs = unmanaged
	fleet := observeFleet(managed, state, activeRev, cr.Spec.DryRunEnabled())

	metrics.SetXRCounts(cc.cluster, cr.Name, target.Name, int32(len(managed)), state.UpdatedXRs, state.HealthyXRs, state.UnmanagedXRs, r.MetricsAggregateOnly)

	logger := rolloutLogger(ctx, cc, cr, target.Name)
	logger.V(1).Info("listed XR fleet",
		"gvk", gvk.String(),
		"listedXRs", len(xrs),
		"managedXRs", len(managed),
		"unmanagedXRs", unmanaged,
		"updatedXRs", state.UpdatedXRs,
		"pendingXRs", len(managed)-int(state.UpdatedXRs),
		"canaryXRs", len(state.Canary.Selected),
	)

	if r.reconcileCanaryShrink(ctx, cc, cr, target, state, fleet.byKey, gvk) {
		metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
		return res
	}

	trigger := rollout.FindPendingTrigger(cr.Spec.Triggers, state.AcknowledgedTriggers, target.Name)

	if settleDryRun(cc.environment, cr, state) {
		metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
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

	if err := r.applyTransition(ctx, cc, cr, target, state, out, trigger, fleet, latest); err != nil {
		// applyTransition should isolate operational failures itself. Keep a
		// belt-and-braces pause so siblings still get a status write.
		r.noteCompositionUnavailable(cc, cr, target, state, err)
		metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
		return res
	}

	metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
	metrics.SetCanaryUnhealthy(cc.cluster, cr.Name, target.Name, state.Canary.Unhealthy, r.MetricsAggregateOnly)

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
	fleet fleetSnapshot,
	latest revisionRecord,
) error {
	if out.MarkCompleted {
		state.Wave.Total = state.Wave.Current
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
			logger.Info("rollout paused", append([]any{"from", string(prevPhase)}, fleetLogValues(state, pendingCount)...)...)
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
		logger.Info("rollout aborted", append([]any{"from", string(prevPhase)}, fleetLogValues(state, pendingCount)...)...)
		loggedTransition = true
	}
	if out.MarkCompleted {
		now := metav1.Now()
		state.CompletedAt = &now
		cc.recorder.Eventf(cr, "Normal", "RolloutCompleted", "composition %s rollout completed", target.Name)
		logger.Info("rollout completed", append([]any{"from", string(prevPhase)}, fleetLogValues(state, pendingCount)...)...)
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
		logger.Info("dry run completed", fleetLogValues(state, pendingCount)...)
		loggedTransition = true
	}
	if out.Supersede {
		cc.recorder.Eventf(cr, "Normal", "RolloutSuperseded", "composition %s superseded by newer revision", target.Name)
		logger.Info("rollout superseded", append([]any{"from", string(prevPhase)}, fleetLogValues(state, pendingCount)...)...)
		loggedTransition = true
	}

	if out.StartRollout {
		state.TargetRevision = rolloutsv1alpha1.RevisionInfo{Name: latest.name, Revision: latest.revision}
		state.SourceRevision = fleetSourceRevision(managed, latest.revisions)
		now := metav1.Now()
		state.StartedAt = &now
		state.CompletedAt = nil
		state.SoakEndsAt = nil
		state.Canary = rolloutsv1alpha1.CanaryStatus{}
		state.Wave = rolloutsv1alpha1.WaveStatus{}
		rollout.ApplyCycleChange(state, out, trigger)
		if cr.Spec.DryRunEnabled() {
			state.DryRun = rollout.ResetSimulationLog(state.DryRun, cr.Spec.Promotion.PromotionPolicyFor(cc.environment))
		}
		if err := r.startCanaries(ctx, cc, cr, target, state, fleet); err != nil {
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
		}, fleetLogValues(state, pendingCount)...)...)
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
		}, fleetLogValues(state, pendingCount)...)...)
		loggedTransition = true
	}

	if out.EnterPromoting {
		remainder := fleet.pendingWave
		state.Wave = rolloutsv1alpha1.WaveStatus{Current: 0, Total: r.waveTotal(len(remainder), cr.Spec.Waves.BatchSize)}
		cc.recorder.Eventf(cr, "Normal", "Approved", "composition %s entering promotion", target.Name)
		logger.Info("promotion started", append([]any{
			"from", string(prevPhase),
			"remainderXRs", len(remainder),
		}, fleetLogValues(state, pendingCount)...)...)
		loggedTransition = true
	}

	if prevPhase != state.Phase && !loggedTransition {
		logger.Info("phase changed", append([]any{"from", string(prevPhase), "to", string(state.Phase)}, fleetLogValues(state, pendingCount)...)...)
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
		return r.patchCanaries(ctx, cc, cr, target, state, fleet.byKey, patchRev)
	case rolloutsv1alpha1.PhasePromoting:
		return r.promoteWave(ctx, cc, cr, target, state, fleet, patchRev)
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

func partitionFleet(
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
	fleet fleetSnapshot,
) error {
	managed := fleet.managed
	candidates := make([]rollout.Candidate, 0, len(managed))
	for i := range managed {
		u := &managed[i]
		candidates = append(candidates, rollout.Candidate{
			Namespace: u.GetNamespace(),
			Name:      u.GetName(),
			UID:       string(u.GetUID()),
		})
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
		r.pauseComposition(cc, cr, target.Name, state, rolloutsv1alpha1.PauseReasonCanarySetEmpty, "no XRs matched canary selection")
		return nil
	}

	refs := make([]rolloutsv1alpha1.XRRef, 0, len(selected))
	for i := range selected {
		refs = append(refs, rolloutsv1alpha1.XRRef{Namespace: selected[i].Namespace, Name: selected[i].Name})
	}
	state.Canary = rolloutsv1alpha1.CanaryStatus{Selected: refs}
	cc.recorder.Eventf(cr, "Normal", "CanarySelected", "composition %s selected %d canaries", target.Name, len(refs))
	rolloutLogger(ctx, cc, cr, target.Name).Info("canary selected",
		"strategy", string(cr.Spec.Canary.Strategy),
		"canaryXRs", len(refs),
		"fleetXRs", len(managed),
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
) error {
	logger := rolloutLogger(ctx, cc, cr, target.Name)
	var firstErr error
	var failedRefs []string
	for _, ref := range state.Canary.Selected {
		u := managed[rolloutsv1alpha1.XRKey(ref.Namespace, ref.Name)]
		if u == nil {
			continue
		}
		if cr.Spec.DryRunEnabled() && rollout.IsSimulated(state.Simulation(), ref.Namespace, ref.Name, revName) {
			continue
		}
		if !cr.Spec.DryRunEnabled() && xp.GetCompositionRevisionRef(u) == revName {
			continue
		}
		logger.V(1).Info("patching XR revision", "xr", ref.String(), "revision", revName, "stage", "Canary")
		added, err := applyRevision(cr.Spec.DryRunEnabled(), state, ref, revName, rolloutsv1alpha1.DryRunStageCanary, 0, func() error {
			return r.patchXRRevision(ctx, cc, u, revName)
		})
		if err != nil {
			metrics.IncUpdateErrors(cc.cluster, cr.Name, target.Name, r.MetricsAggregateOnly)
			failedRefs = append(failedRefs, ref.String())
			if firstErr == nil {
				firstErr = err
			}
			logger.Error(err, "patch canary XR", "xr", ref.String())
			continue
		}
		if cr.Spec.DryRunEnabled() {
			if added && cc.recorder != nil {
				cc.recorder.Eventf(cr, "Normal", "DryRun", "composition %s would set %s compositionRevisionRef to %s", target.Name, ref.String(), revName)
			}
			continue
		}
		metrics.IncUpdates(cc.cluster, cr.Name, target.Name, r.MetricsAggregateOnly)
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
	}, fleetLogValues(state, 0)...)...)
}

func (r *CompositionRolloutReconciler) promoteWave(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	target rolloutsv1alpha1.CompositionTarget,
	state *rolloutsv1alpha1.CompositionRolloutState,
	fleet fleetSnapshot,
	revName string,
) error {
	if state.Wave.WaveEndsAt != nil && time.Now().Before(state.Wave.WaveEndsAt.Time) {
		return nil
	}

	batch := rollout.ComputeBatchSize(len(fleet.pendingWave), cr.Spec.Waves.BatchSize)
	wave := rollout.SelectNextWave(fleet.pendingWave, batch)
	if len(wave) == 0 {
		return nil
	}

	logger := rolloutLogger(ctx, cc, cr, target.Name)
	if cr.Spec.DryRunEnabled() {
		for i := range wave {
			c := wave[i]
			ref := rolloutsv1alpha1.XRRef{Namespace: c.Namespace, Name: c.Name}
			added, err := applyRevision(true, state, ref, revName, rolloutsv1alpha1.DryRunStageWave, state.Wave.Current+1, func() error {
				return nil
			})
			if err != nil {
				r.pausePatchBatch(ctx, cc, cr, target.Name, state, err, []string{ref.String()})
				return nil
			}
			if added && cc.recorder != nil {
				cc.recorder.Eventf(cr, "Normal", "DryRun", "composition %s would set %s compositionRevisionRef to %s", target.Name, ref.String(), revName)
			}
		}
	} else {
		sem := semaphore.NewWeighted(int64(cr.Spec.Waves.MaxConcurrent()))
		var wg sync.WaitGroup
		var mu sync.Mutex
		var firstErr error
		var failedRefs []string
		waveNo := state.Wave.Current + 1
		for i := range wave {
			c := wave[i]
			if err := sem.Acquire(ctx, 1); err != nil {
				wg.Wait()
				r.pauseComposition(cc, cr, target.Name, state, pauseReasonForPatch(err), fmt.Sprintf("wave concurrency: %v", err))
				return nil
			}
			wg.Add(1)
			go func(c rollout.Candidate) {
				defer wg.Done()
				defer sem.Release(1)
				u, ok := fleet.byKey[rolloutsv1alpha1.XRKey(c.Namespace, c.Name)]
				if !ok {
					return
				}
				ref := rolloutsv1alpha1.XRRef{Namespace: c.Namespace, Name: c.Name}
				logger.V(1).Info("patching XR revision",
					"xr", ref.String(), "revision", revName, "stage", "Wave", "wave", waveNo)
				_, err := applyRevision(false, state, ref, revName, rolloutsv1alpha1.DryRunStageWave, waveNo, func() error {
					return r.patchXRRevision(ctx, cc, u, revName)
				})
				if err != nil {
					metrics.IncUpdateErrors(cc.cluster, cr.Name, target.Name, r.MetricsAggregateOnly)
					mu.Lock()
					failedRefs = append(failedRefs, ref.String())
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					logger.Error(err, "patch wave XR", "xr", ref.String())
					return
				}
				metrics.IncUpdates(cc.cluster, cr.Name, target.Name, r.MetricsAggregateOnly)
			}(c)
		}
		wg.Wait()
		if firstErr != nil {
			r.pausePatchBatch(ctx, cc, cr, target.Name, state, firstErr, failedRefs)
			return nil
		}
	}

	state.Wave.Current++
	if state.Wave.Total == 0 {
		state.Wave.Total = r.waveTotal(len(fleet.pendingWave), cr.Spec.Waves.BatchSize)
	}
	now := metav1.Now()
	end := metav1.NewTime(now.Add(cr.Spec.Waves.WaveSoak.Duration))
	state.Wave.WaveEndsAt = &end
	if cc.recorder != nil {
		cc.recorder.Eventf(cr, "Normal", "WaveStarted", "composition %s wave %d", target.Name, state.Wave.Current)
	}
	rolloutLogger(ctx, cc, cr, target.Name).Info("wave started", append([]any{
		"waveSize", len(wave),
		"remainingPending", len(fleet.pendingWave) - len(wave),
		"waveEndsAt", end.Format(time.RFC3339),
	}, fleetLogValues(state, len(fleet.pendingWave)-len(wave))...)...)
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
