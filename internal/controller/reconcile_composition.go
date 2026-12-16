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

func (r *CompositionRolloutReconciler) reconcileComposition(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	target rolloutsv1alpha1.CompositionTarget,
	state *rolloutsv1alpha1.CompositionRolloutState,
) (compositionReconcileResult, error) {
	res := compositionReconcileResult{requeueAfter: periodicRequeue}

	latest, err := r.latestCompositionRevision(ctx, cc, target.Name)
	if err != nil {
		if r.noteCredentialDenied(cc, cr, target, state, err) {
			metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
			return res, nil
		}
		r.noteCompositionUnavailable(cc, cr, target, state, err)
		metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
		return res, nil
	}

	gvk, err := r.compositeTypeGVK(ctx, cc, target.Name)
	if err != nil {
		if r.noteCredentialDenied(cc, cr, target, state, err) {
			metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
			return res, nil
		}
		r.noteCompositionUnavailable(cc, cr, target, state, err)
		metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
		return res, nil
	}
	if err := r.ensureXRWatch(cc, gvk); err != nil {
		r.noteCompositionUnavailable(cc, cr, target, state, err)
		metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
		return res, nil
	}

	xrs, err := r.listXRs(ctx, cc, gvk)
	if err != nil {
		if r.noteCredentialDenied(cc, cr, target, state, err) {
			metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
			return res, nil
		}
		r.noteCompositionUnavailable(cc, cr, target, state, err)
		metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
		return res, nil
	}

	// Access succeeded; clear a prior CompositionUnavailable pause so this
	// composition can resume without an explicit Resume trigger.
	clearCompositionUnavailable(state)

	managed, unmanaged, updated, pending := partitionFleet(xrs, target, latest.name)
	state.TotalXRs = int32(len(managed) + len(unmanaged))
	state.UnmanagedXRs = int32(len(unmanaged))
	state.UpdatedXRs = int32(len(updated))

	var healthyCount int32
	for i := range managed {
		if ok, _, _ := xp.IsReadyAndSynced(&managed[i]); ok {
			healthyCount++
		}
	}
	state.HealthyXRs = healthyCount

	metrics.SetXRCounts(cc.cluster, cr.Name, target.Name, int32(len(managed)), state.UpdatedXRs, state.HealthyXRs, state.UnmanagedXRs, r.MetricsAggregateOnly)

	logger := rolloutLogger(ctx, cc, cr, target.Name)
	logger.V(1).Info("listed XR fleet",
		"gvk", gvk.String(),
		"listedXRs", len(xrs),
		"managedXRs", len(managed),
		"unmanagedXRs", len(unmanaged),
		"updatedXRs", len(updated),
		"pendingXRs", len(pending),
		"canaryXRs", len(state.Canary.Selected),
	)

	if r.reconcileCanaryShrink(ctx, cc, cr, target, state, managed, gvk) {
		metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
		return res, nil
	}

	trigger := rollout.FindPendingTrigger(cr.Spec.Triggers, state.AcknowledgedTriggers, target.Name)

	if cr.Spec.Suspend {
		state.Phase = rolloutsv1alpha1.PhasePaused
		if state.PauseReason == nil || state.PauseReason.Reason != rolloutsv1alpha1.PauseReasonSuspended {
			state.PauseReason = &rolloutsv1alpha1.PauseReason{Reason: rolloutsv1alpha1.PauseReasonSuspended, Message: "spec.suspend is true"}
		}
		metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
		return res, nil
	}

	if settleDryRun(cc.environment, cr, state) {
		metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
		return res, nil
	}

	targetMissing, err := targetRevisionMissing(ctx, cc, target.Name, state)
	if err != nil {
		if r.noteCredentialDenied(cc, cr, target, state, err) {
			metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
			return res, nil
		}
		r.noteCompositionUnavailable(cc, cr, target, state, err)
		metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
		return res, nil
	}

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
		TargetRevisionMissing: targetMissing,
	}

	in.CanaryAllPatched, in.CanaryFailed = r.evaluateCanaryPatchState(ctx, cr, target, state, managed, latest.name)
	in.CanaryHealthy, in.SoakPassed, in.SoakFailed, in.WaveFailed = r.evaluateHealth(state, cr, managed, pending)

	virtualPending := simulatedPending(pending, state.Simulation(), latest.name, cr.Spec.DryRunEnabled())
	if state.Phase == rolloutsv1alpha1.PhasePromoting {
		in.WavesComplete = len(virtualPending) == 0 && state.Wave.Current >= state.Wave.Total && state.Wave.Total > 0
	}

	out := rollout.Transition(in)

	if err := r.applyTransition(ctx, cc, cr, target, state, out, trigger, managed, pending, latest); err != nil {
		// applyTransition should isolate operational failures itself. Keep a
		// belt-and-braces pause so siblings still get a status write.
		r.noteCompositionUnavailable(cc, cr, target, state, err)
		metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
		return res, nil
	}

	metrics.SetPhase(cc.cluster, cr.Name, target.Name, state.Phase, r.MetricsAggregateOnly)
	metrics.SetCanaryUnhealthy(cc.cluster, cr.Name, target.Name, state.Canary.Unhealthy, r.MetricsAggregateOnly)

	res.requeueAfter = r.timingRequeue(state)
	return res, nil
}

func (r *CompositionRolloutReconciler) applyTransition(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	target rolloutsv1alpha1.CompositionTarget,
	state *rolloutsv1alpha1.CompositionRolloutState,
	out rollout.Output,
	trigger *rolloutsv1alpha1.RolloutTrigger,
	managed, pending []unstructured.Unstructured,
	latest revisionRecord,
) error {
	out, dryCompleted := rollout.SuppressDryRunCompletion(out, cr.Spec.DryRunEnabled())

	logger := rolloutLogger(ctx, cc, cr, target.Name)
	pendingCount := len(pending)
	loggedTransition := false

	prevPhase := state.Phase
	state.Phase = out.Phase
	if out.PauseReason != nil {
		if state.Phase == rolloutsv1alpha1.PhasePaused && prevPhase != rolloutsv1alpha1.PhasePaused {
			metrics.IncPause(cc.cluster, cr.Name, target.Name, out.PauseReason.Reason, r.MetricsAggregateOnly)
			cc.recorder.Eventf(cr, "Warning", "RolloutPaused", "composition %s paused: %s", target.Name, out.PauseReason.Message)
			logger.Info("rollout paused", append([]any{"from", string(prevPhase)}, fleetLogValues(state, pendingCount)...)...)
			loggedTransition = true
		}
		state.PauseReason = out.PauseReason
	} else if state.Phase != rolloutsv1alpha1.PhasePaused {
		state.PauseReason = nil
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
		revMap, err := buildRevisionMap(ctx, cc, target.Name)
		if err != nil {
			if r.noteCredentialDenied(cc, cr, target, state, err) {
				return nil
			}
			r.noteCompositionUnavailable(cc, cr, target, state, err)
			return nil
		}
		state.TargetRevision = rolloutsv1alpha1.RevisionInfo{Name: latest.name, Revision: latest.revision}
		if state.SourceRevision.Name == "" {
			state.SourceRevision = fleetSourceRevision(managed, revMap)
		}
		now := metav1.Now()
		state.StartedAt = &now
		state.SoakEndsAt = nil
		state.Wave = rolloutsv1alpha1.WaveStatus{}
		rollout.ApplyCycleChange(state, out, trigger)
		if cr.Spec.DryRunEnabled() {
			state.DryRun = rollout.ResetSimulationLog(state.DryRun, cr.Spec.Promotion.PromotionPolicyFor(cc.environment))
		}
		if err := r.startCanaries(ctx, cc, cr, target, state, managed); err != nil {
			r.noteCompositionUnavailable(cc, cr, target, state, err)
			return nil
		}
		cc.recorder.Eventf(cr, "Normal", "RolloutStarted", "composition %s rollout started for revision %s", target.Name, latest.name)
		logger.Info("rollout started", append([]any{
			"from", string(prevPhase),
			"upgradeCandidates", pendingCount,
		}, fleetLogValues(state, pendingCount)...)...)
		loggedTransition = true
	}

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
		remainder := simulatedPending(pending, state.Simulation(), latest.name, cr.Spec.DryRunEnabled())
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
			Outcome:        out.TriggerOutcome,
			AcknowledgedAt: ptrTime(metav1.Now()),
		}
		if ack.Revision == "" {
			ack.Revision = state.TargetRevision.Name
		}
		state.AcknowledgedTriggers = append(state.AcknowledgedTriggers, ack)
		if out.TriggerOutcome == rollout.TriggerOutcomeStale {
			cc.recorder.Event(cr, "Warning", "TriggerIgnored", fmt.Sprintf("stale trigger for composition %s", target.Name))
		}
	}

	switch state.Phase {
	case rolloutsv1alpha1.PhaseCanarying:
		return r.patchCanaries(ctx, cc, cr, target, state, managed, latest.name)
	case rolloutsv1alpha1.PhasePromoting:
		wavePending := pending
		if cr.Spec.DryRunEnabled() {
			wavePending = simulatedPending(pending, state.Simulation(), latest.name, true)
		}
		return r.promoteWave(ctx, cc, cr, target, state, wavePending, latest.name)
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
	targetRev string,
) (managed, unmanaged, updated, pending []unstructured.Unstructured) {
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
			unmanaged = append(unmanaged, *u)
			continue
		}
		if !xp.MatchesXRSelector(u, namespaces, sel) {
			continue
		}
		managed = append(managed, *u)
		ref := xp.GetCompositionRevisionRef(u)
		if ref == targetRev {
			updated = append(updated, *u)
		} else {
			pending = append(pending, *u)
		}
	}
	return managed, unmanaged, updated, pending
}

func (r *CompositionRolloutReconciler) startCanaries(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	target rolloutsv1alpha1.CompositionTarget,
	state *rolloutsv1alpha1.CompositionRolloutState,
	managed []unstructured.Unstructured,
) error {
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
		for i := range managed {
			u := &managed[i]
			if u.GetName() != c.Name || u.GetNamespace() != c.Namespace {
				continue
			}
			return xp.MatchesXRSelector(u, nil, cr.Spec.Canary.LabelSelector)
		}
		return false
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
		state.Phase = rolloutsv1alpha1.PhasePaused
		state.PauseReason = &rolloutsv1alpha1.PauseReason{
			Reason:  rolloutsv1alpha1.PauseReasonCanarySetEmpty,
			Message: "no XRs matched canary selection",
		}
		metrics.IncPause(cc.cluster, cr.Name, target.Name, rolloutsv1alpha1.PauseReasonCanarySetEmpty, r.MetricsAggregateOnly)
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
	managed []unstructured.Unstructured,
	revName string,
) error {
	canarySet := map[string]struct{}{}
	for i := range state.Canary.Selected {
		ref := state.Canary.Selected[i]
		canarySet[rolloutsv1alpha1.XRKey(ref.Namespace, ref.Name)] = struct{}{}
	}

	logger := rolloutLogger(ctx, cc, cr, target.Name)
	var firstErr error
	var failedRefs []string
	for i := range managed {
		u := &managed[i]
		key := rolloutsv1alpha1.XRKey(u.GetNamespace(), u.GetName())
		if _, ok := canarySet[key]; !ok {
			continue
		}
		ref := rolloutsv1alpha1.XRRef{Namespace: u.GetNamespace(), Name: u.GetName()}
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
			if added {
				cc.recorder.Eventf(cr, "Normal", "DryRun", "composition %s would set %s compositionRevisionRef to %s", target.Name, ref.String(), revName)
			}
			continue
		}
		metrics.IncUpdates(cc.cluster, cr.Name, target.Name, r.MetricsAggregateOnly)
	}
	if firstErr != nil {
		reason := pauseReasonForPatch(firstErr)
		msg := fmt.Sprintf("%s (%d XR(s): %s)", firstErr.Error(), len(failedRefs), strings.Join(failedRefs, ","))
		state.Phase = rolloutsv1alpha1.PhasePaused
		state.PhaseBeforePause = rolloutsv1alpha1.PhaseCanarying
		state.PauseReason = &rolloutsv1alpha1.PauseReason{Reason: reason, Message: msg}
		metrics.IncPause(cc.cluster, cr.Name, target.Name, reason, r.MetricsAggregateOnly)
		cc.recorder.Eventf(cr, "Warning", "RolloutPaused", "composition %s paused: %s", target.Name, msg)
		logger.Info("rollout paused", append([]any{"from", string(rolloutsv1alpha1.PhaseCanarying), "failedXRs", len(failedRefs)}, fleetLogValues(state, 0)...)...)
	}
	return nil
}

func (r *CompositionRolloutReconciler) promoteWave(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	target rolloutsv1alpha1.CompositionTarget,
	state *rolloutsv1alpha1.CompositionRolloutState,
	pending []unstructured.Unstructured,
	revName string,
) error {
	if state.Wave.WaveEndsAt != nil && time.Now().Before(state.Wave.WaveEndsAt.Time) {
		return nil
	}

	canarySet := map[string]struct{}{}
	for i := range state.Canary.Selected {
		ref := state.Canary.Selected[i]
		canarySet[rolloutsv1alpha1.XRKey(ref.Namespace, ref.Name)] = struct{}{}
	}

	nonCanaryPending := make([]rollout.Candidate, 0, len(pending))
	for i := range pending {
		u := &pending[i]
		key := rolloutsv1alpha1.XRKey(u.GetNamespace(), u.GetName())
		if _, isCanary := canarySet[key]; isCanary {
			continue
		}
		nonCanaryPending = append(nonCanaryPending, rollout.Candidate{
			Namespace: u.GetNamespace(),
			Name:      u.GetName(),
			UID:       string(u.GetUID()),
		})
	}

	batch := rollout.ComputeBatchSize(len(nonCanaryPending), cr.Spec.Waves.BatchSize)
	wave := rollout.SelectNextWave(nonCanaryPending, batch)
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
				reason := pauseReasonForPatch(err)
				state.Phase = rolloutsv1alpha1.PhasePaused
				state.PhaseBeforePause = rolloutsv1alpha1.PhasePromoting
				state.PauseReason = &rolloutsv1alpha1.PauseReason{Reason: reason, Message: err.Error()}
				metrics.IncPause(cc.cluster, cr.Name, target.Name, reason, r.MetricsAggregateOnly)
				return nil
			}
			if added {
				cc.recorder.Eventf(cr, "Normal", "DryRun", "composition %s would set %s compositionRevisionRef to %s", target.Name, ref.String(), revName)
			}
		}
	} else {
		sem := semaphore.NewWeighted(int64(cr.Spec.Waves.MaxConcurrent()))
		var wg sync.WaitGroup
		var mu sync.Mutex
		var firstErr error
		var failedRefs []string
		for i := range wave {
			c := wave[i]
			if err := sem.Acquire(ctx, 1); err != nil {
				reason := pauseReasonForPatch(err)
				msg := fmt.Sprintf("wave concurrency: %v", err)
				state.Phase = rolloutsv1alpha1.PhasePaused
				state.PhaseBeforePause = rolloutsv1alpha1.PhasePromoting
				state.PauseReason = &rolloutsv1alpha1.PauseReason{Reason: reason, Message: msg}
				metrics.IncPause(cc.cluster, cr.Name, target.Name, reason, r.MetricsAggregateOnly)
				cc.recorder.Eventf(cr, "Warning", "RolloutPaused", "composition %s paused: %s", target.Name, msg)
				wg.Wait()
				return nil
			}
			wg.Add(1)
			go func(c rollout.Candidate) {
				defer wg.Done()
				defer sem.Release(1)
				u, ok := findXR(pending, c.Namespace, c.Name)
				if !ok {
					return
				}
				ref := rolloutsv1alpha1.XRRef{Namespace: c.Namespace, Name: c.Name}
				waveNo := state.Wave.Current + 1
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
			reason := pauseReasonForPatch(firstErr)
			msg := fmt.Sprintf("%s (%d XR(s): %s)", firstErr.Error(), len(failedRefs), strings.Join(failedRefs, ","))
			state.Phase = rolloutsv1alpha1.PhasePaused
			state.PhaseBeforePause = rolloutsv1alpha1.PhasePromoting
			state.PauseReason = &rolloutsv1alpha1.PauseReason{Reason: reason, Message: msg}
			metrics.IncPause(cc.cluster, cr.Name, target.Name, reason, r.MetricsAggregateOnly)
			cc.recorder.Eventf(cr, "Warning", "RolloutPaused", "composition %s paused: %s", target.Name, msg)
			logger.Info("rollout paused", append([]any{"from", string(rolloutsv1alpha1.PhasePromoting), "failedXRs", len(failedRefs)}, fleetLogValues(state, 0)...)...)
			return nil
		}
	}

	state.Wave.Current++
	if state.Wave.Total == 0 {
		state.Wave.Total = r.waveTotal(len(nonCanaryPending), cr.Spec.Waves.BatchSize)
	}
	now := metav1.Now()
	end := metav1.NewTime(now.Add(cr.Spec.Waves.WaveSoak.Duration))
	state.Wave.WaveEndsAt = &end
	cc.recorder.Eventf(cr, "Normal", "WaveStarted", "composition %s wave %d", target.Name, state.Wave.Current)
	rolloutLogger(ctx, cc, cr, target.Name).Info("wave started", append([]any{
		"waveSize", len(wave),
		"remainingPending", len(nonCanaryPending) - len(wave),
		"waveEndsAt", end.Format(time.RFC3339),
	}, fleetLogValues(state, len(nonCanaryPending)-len(wave))...)...)
	return nil
}

func findXR(items []unstructured.Unstructured, ns, name string) (*unstructured.Unstructured, bool) {
	for i := range items {
		if items[i].GetNamespace() == ns && items[i].GetName() == name {
			return &items[i], true
		}
	}
	return nil, false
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
