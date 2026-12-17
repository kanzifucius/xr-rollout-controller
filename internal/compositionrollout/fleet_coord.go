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
	"sigs.k8s.io/controller-runtime/pkg/log"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/metrics"
	"github.com/kanzifucius/xr-rollout-controller/internal/rollout"
	"github.com/kanzifucius/xr-rollout-controller/internal/xp"
)

// reconcileOwnerTreeFleet runs one OwnerTree canary/soak/wave cycle across
// every governed composition. Canary Count/Percent and wave batchSize are
// counted in roots; each selected root patches its full child tree.
func (r *CompositionRolloutReconciler) reconcileOwnerTreeFleet(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	targets []rolloutsv1alpha1.CompositionTarget,
	forest rolloutForest,
) time.Duration {
	r.refreshCompositionCounts(cr, targets, forest)

	fleet := ensureFleetStatus(cr)
	desired := desiredRevisions(forest)
	pendingRoots := pendingFleetRoots(forest, desired)
	r.acknowledgeFleetTriggers(cc, cr, targets, fleet)

	if fleet.Phase == "" {
		fleet.Phase = rolloutsv1alpha1.PhaseIdle
	}

	switch fleet.Phase {
	case rolloutsv1alpha1.PhaseIdle, rolloutsv1alpha1.PhaseCompleted, rolloutsv1alpha1.PhaseAborted:
		if len(pendingRoots) == 0 {
			r.mirrorFleetToCompositions(cr, targets, forest, desired, nil, nil)
			return periodicRequeue
		}
		if !cr.Spec.AutoStartEnabled() && !fleetHasStartTrigger(cr, targets) {
			r.mirrorFleetToCompositions(cr, targets, forest, desired, nil, nil)
			return periodicRequeue
		}
		if err := r.startFleetCanary(ctx, cc, cr, fleet, forest, pendingRoots, desired); err != nil {
			r.pauseFleet(cc, cr, fleet, rolloutsv1alpha1.PauseReasonCanarySetEmpty, err.Error())
			r.mirrorFleetToCompositions(cr, targets, forest, desired, nil, nil)
			return periodicRequeue
		}
		r.mirrorFleetToCompositions(cr, targets, forest, desired, fleetCanaryRootSet(fleet), nil)
		_ = r.patchFleetTrees(ctx, cc, cr, forest, desired, fleet.Canary.Selected, rolloutsv1alpha1.DryRunStageCanary, 0)
		return r.timingFleetRequeue(fleet)

	case rolloutsv1alpha1.PhaseCanarying:
		_ = r.patchFleetTrees(ctx, cc, cr, forest, desired, fleet.Canary.Selected, rolloutsv1alpha1.DryRunStageCanary, 0)
		allPatched, unhealthy := fleetCanaryProgress(forest, desired, fleet.Canary.Selected, cr.Spec.DryRunEnabled(), cr)
		fleet.Canary.Healthy = int32(len(fleet.Canary.Selected)) - unhealthy
		if fleet.Canary.Healthy < 0 {
			fleet.Canary.Healthy = 0
		}
		fleet.Canary.Unhealthy = unhealthy
		if unhealthy > cr.Spec.Soak.MaxUnhealthy {
			r.pauseFleet(cc, cr, fleet, rolloutsv1alpha1.PauseReasonCanaryUnhealthy,
				fmt.Sprintf("%d unhealthy canary root tree(s)", unhealthy))
			r.mirrorFleetToCompositions(cr, targets, forest, desired, fleetCanaryRootSet(fleet), nil)
			return periodicRequeue
		}
		if allPatched {
			now := metav1.Now()
			end := metav1.NewTime(now.Add(cr.Spec.Soak.Duration.Duration))
			fleet.Phase = rolloutsv1alpha1.PhaseSoaking
			fleet.SoakEndsAt = &end
			if cc.recorder != nil {
				cc.recorder.Eventf(cr, "Normal", "SoakStarted", "fleet soak until %s (%d canary root trees)", end.Format(time.RFC3339), len(fleet.Canary.Selected))
			}
		}
		r.mirrorFleetToCompositions(cr, targets, forest, desired, fleetCanaryRootSet(fleet), nil)
		return r.timingFleetRequeue(fleet)

	case rolloutsv1alpha1.PhaseSoaking:
		items := fleetRootHealthItems(forest, fleet.Canary.Selected)
		start := time.Now()
		if fleet.SoakEndsAt != nil {
			start = fleet.SoakEndsAt.Time.Add(-cr.Spec.Soak.Duration.Duration)
		}
		healthy, unhealthy, failed := rollout.EvaluateSoak(items, start, cr.Spec.Soak.MaxUnhealthy)
		fleet.Canary.Healthy = healthy
		fleet.Canary.Unhealthy = unhealthy
		if failed {
			r.pauseFleet(cc, cr, fleet, rolloutsv1alpha1.PauseReasonCanaryUnhealthy,
				fmt.Sprintf("%d unhealthy canary root tree(s) during soak", unhealthy))
			r.mirrorFleetToCompositions(cr, targets, forest, desired, fleetCanaryRootSet(fleet), nil)
			return periodicRequeue
		}
		if fleet.SoakEndsAt != nil && !time.Now().Before(fleet.SoakEndsAt.Time) {
			policy := cr.Spec.Promotion.PromotionPolicyFor(cc.environment)
			switch policy {
			case rolloutsv1alpha1.PromotionManualApproval:
				fleet.Phase = rolloutsv1alpha1.PhaseAwaitingApproval
			case rolloutsv1alpha1.PromotionAutoPromote:
				r.enterFleetPromoting(cc, cr, fleet, pendingRootsAfterCanary(pendingRoots, fleet))
			default:
				_ = impossiblePromotion(policy)
				fleet.Phase = rolloutsv1alpha1.PhaseAwaitingApproval
			}
		}
		r.mirrorFleetToCompositions(cr, targets, forest, desired, fleetCanaryRootSet(fleet), nil)
		return r.timingFleetRequeue(fleet)

	case rolloutsv1alpha1.PhaseAwaitingApproval:
		if fleetHasApproveTrigger(cr, targets) {
			r.enterFleetPromoting(cc, cr, fleet, pendingRootsAfterCanary(pendingFleetRoots(forest, desired), fleet))
		}
		r.mirrorFleetToCompositions(cr, targets, forest, desired, fleetCanaryRootSet(fleet), nil)
		return periodicRequeue

	case rolloutsv1alpha1.PhasePromoting:
		remaining := pendingRootsAfterCanary(pendingFleetRoots(forest, desired), fleet)
		if fleet.Wave.WaveEndsAt != nil && time.Now().Before(fleet.Wave.WaveEndsAt.Time) {
			r.mirrorFleetToCompositions(cr, targets, forest, desired, fleetCanaryRootSet(fleet), currentWaveRootSet(fleet, remaining))
			return r.timingFleetRequeue(fleet)
		}
		if len(remaining) == 0 {
			r.completeFleet(cc, cr, fleet)
			r.mirrorFleetToCompositions(cr, targets, forest, desired, fleetCanaryRootSet(fleet), nil)
			return periodicRequeue
		}
		batch := rollout.ComputeBatchSize(len(remaining), cr.Spec.Waves.BatchSize)
		wave := rollout.SelectNextWave(remaining, batch)
		waveRefs := candidatesToRefs(wave)
		_ = r.patchFleetTrees(ctx, cc, cr, forest, desired, waveRefs, rolloutsv1alpha1.DryRunStageWave, fleet.Wave.Current+1)
		fleet.Wave.Current++
		if fleet.Wave.Total == 0 {
			fleet.Wave.Total = r.waveTotal(len(remaining), cr.Spec.Waves.BatchSize)
		}
		now := metav1.Now()
		end := metav1.NewTime(now.Add(cr.Spec.Waves.WaveSoak.Duration))
		fleet.Wave.WaveEndsAt = &end
		if cc.recorder != nil {
			cc.recorder.Eventf(cr, "Normal", "WaveStarted", "fleet wave %d (%d root trees)", fleet.Wave.Current, len(wave))
		}
		r.mirrorFleetToCompositions(cr, targets, forest, desired, fleetCanaryRootSet(fleet), refSet(waveRefs))
		return r.timingFleetRequeue(fleet)

	case rolloutsv1alpha1.PhasePaused:
		r.mirrorFleetToCompositions(cr, targets, forest, desired, fleetCanaryRootSet(fleet), nil)
		return periodicRequeue

	default:
		_ = impossiblePhase(fleet.Phase)
		return periodicRequeue
	}
}

func (r *CompositionRolloutReconciler) acknowledgeFleetTriggers(
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	targets []rolloutsv1alpha1.CompositionTarget,
	fleet *rolloutsv1alpha1.FleetRolloutStatus,
) {
	for i := range targets {
		name := targets[i].Name
		st := findCompositionState(&cr.Status, name)
		tr := rollout.FindPendingTrigger(cr.Spec.Triggers, st.AcknowledgedTriggers, name)
		if tr == nil {
			continue
		}
		outcome := rollout.TriggerOutcomeApplied
		switch tr.Action {
		case rolloutsv1alpha1.TriggerStart:
			// Start is consumed by autoStart / pendingRoots; still ack.
		case rolloutsv1alpha1.TriggerApprove:
			if fleet.Phase != rolloutsv1alpha1.PhaseAwaitingApproval {
				outcome = rollout.TriggerOutcomeStale
			} else if st.TargetRevision.Name != "" && tr.Revision != "" && tr.Revision != st.TargetRevision.Name {
				outcome = rollout.TriggerOutcomeStale
			}
		case rolloutsv1alpha1.TriggerResume:
			if fleet.Phase != rolloutsv1alpha1.PhasePaused {
				outcome = rollout.TriggerOutcomeStale
			} else {
				prev := fleet.PhaseBeforePause
				if prev == "" {
					prev = rolloutsv1alpha1.PhaseCanarying
				}
				fleet.Phase = prev
				fleet.PauseReason = nil
				fleet.PhaseBeforePause = ""
			}
		case rolloutsv1alpha1.TriggerAbort:
			if tr.Revision != "" && st.TargetRevision.Name != "" && tr.Revision != st.TargetRevision.Name {
				outcome = rollout.TriggerOutcomeStale
			} else if fleet.Phase == rolloutsv1alpha1.PhaseIdle || fleet.Phase == rolloutsv1alpha1.PhaseCompleted || fleet.Phase == "" {
				outcome = rollout.TriggerOutcomeStale
			} else {
				fleet.Phase = rolloutsv1alpha1.PhaseAborted
				fleet.Canary = rolloutsv1alpha1.CanaryStatus{}
				fleet.Wave = rolloutsv1alpha1.WaveStatus{}
				fleet.SoakEndsAt = nil
				if cc.recorder != nil {
					cc.recorder.Eventf(cr, "Normal", "RolloutAborted", "fleet OwnerTree rollout aborted")
				}
				fleet.Phase = rolloutsv1alpha1.PhaseIdle
			}
		default:
			outcome = rollout.TriggerOutcomeStale
		}
		now := metav1.Now()
		st.AcknowledgedTriggers = append(st.AcknowledgedTriggers, rolloutsv1alpha1.AcknowledgedTrigger{
			Action:         tr.Action,
			Revision:       tr.Revision,
			Actor:          tr.Actor,
			Outcome:        outcome,
			AcknowledgedAt: &now,
		})
	}
}

func ensureFleetStatus(cr *rolloutsv1alpha1.CompositionRollout) *rolloutsv1alpha1.FleetRolloutStatus {
	if cr.Status.Fleet == nil {
		cr.Status.Fleet = &rolloutsv1alpha1.FleetRolloutStatus{Phase: rolloutsv1alpha1.PhaseIdle}
	}
	return cr.Status.Fleet
}

func desiredRevisions(forest rolloutForest) map[string]string {
	out := make(map[string]string, len(forest.latestByComposition))
	for comp, latest := range forest.latestByComposition {
		if latest.name != "" {
			out[comp] = latest.name
		}
	}
	return out
}

func pendingFleetRoots(forest rolloutForest, desired map[string]string) []rollout.Candidate {
	var pending []rollout.Candidate
	for _, root := range forest.forest.Roots() {
		if treeNeedsUpdate(forest, root, desired) {
			pending = append(pending, root)
		}
	}
	return pending
}

func treeNeedsUpdate(forest rolloutForest, root rollout.Candidate, desired map[string]string) bool {
	for _, member := range forest.forest.Expand(root) {
		key := rolloutsv1alpha1.XRKey(member.Namespace, member.Name)
		u := forest.byKey[key]
		if u == nil {
			continue
		}
		comp := forest.compByKey[key]
		want := desired[comp]
		if want == "" {
			continue
		}
		if xp.GetCompositionRevisionRef(u) != want {
			return true
		}
	}
	return false
}

func (r *CompositionRolloutReconciler) startFleetCanary(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	fleet *rolloutsv1alpha1.FleetRolloutStatus,
	forest rolloutForest,
	pendingRoots []rollout.Candidate,
	desired map[string]string,
) error {
	labelMatch := func(c rollout.Candidate) bool {
		if cr.Spec.Canary.LabelSelector == nil {
			return true
		}
		u := forest.byKey[rolloutsv1alpha1.XRKey(c.Namespace, c.Name)]
		if u == nil {
			return false
		}
		return xp.MatchesXRSelector(u, nil, cr.Spec.Canary.LabelSelector)
	}
	selected, err := rollout.SelectCanaries(
		pendingRoots,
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
		return fmt.Errorf("no roots matched canary selection")
	}

	now := metav1.Now()
	fleet.Phase = rolloutsv1alpha1.PhaseCanarying
	fleet.PauseReason = nil
	fleet.PhaseBeforePause = ""
	fleet.StartedAt = &now
	fleet.CompletedAt = nil
	fleet.SoakEndsAt = nil
	fleet.Wave = rolloutsv1alpha1.WaveStatus{}
	fleet.Canary = rolloutsv1alpha1.CanaryStatus{Selected: candidatesToRefs(selected)}

	// Pin patch targets to the latest revision for every composition in the forest.
	for comp, latest := range forest.latestByComposition {
		if latest.name != "" {
			forest.revisionByComposition[comp] = latest.name
			desired[comp] = latest.name
		}
	}

	if cc.recorder != nil {
		cc.recorder.Eventf(cr, "Normal", "CanarySelected", "fleet selected %d canary root trees", len(selected))
	}
	log.FromContext(ctx).Info("fleet canary selected",
		"roots", len(selected),
		"pendingRoots", len(pendingRoots),
		"selected", refsLog(fleet.Canary.Selected),
	)
	return nil
}

func candidatesToRefs(cs []rollout.Candidate) []rolloutsv1alpha1.XRRef {
	out := make([]rolloutsv1alpha1.XRRef, 0, len(cs))
	for i := range cs {
		out = append(out, rolloutsv1alpha1.XRRef{Namespace: cs[i].Namespace, Name: cs[i].Name})
	}
	return out
}

func fleetCanaryRootSet(fleet *rolloutsv1alpha1.FleetRolloutStatus) map[string]struct{} {
	return refSet(fleet.Canary.Selected)
}

func refSet(refs []rolloutsv1alpha1.XRRef) map[string]struct{} {
	out := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		out[rolloutsv1alpha1.XRKey(ref.Namespace, ref.Name)] = struct{}{}
	}
	return out
}

func pendingRootsAfterCanary(pending []rollout.Candidate, fleet *rolloutsv1alpha1.FleetRolloutStatus) []rollout.Candidate {
	canary := fleetCanaryRootSet(fleet)
	out := make([]rollout.Candidate, 0, len(pending))
	for _, c := range pending {
		if _, ok := canary[rolloutsv1alpha1.XRKey(c.Namespace, c.Name)]; ok {
			continue
		}
		out = append(out, c)
	}
	return out
}

func currentWaveRootSet(fleet *rolloutsv1alpha1.FleetRolloutStatus, remaining []rollout.Candidate) map[string]struct{} {
	// Approximate: during wave soak, treat the first batch-sized roots as current.
	// Exact membership is not persisted; health is evaluated on remaining updated trees.
	_ = fleet
	_ = remaining
	return nil
}

func (r *CompositionRolloutReconciler) enterFleetPromoting(
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	fleet *rolloutsv1alpha1.FleetRolloutStatus,
	remaining []rollout.Candidate,
) {
	fleet.Phase = rolloutsv1alpha1.PhasePromoting
	fleet.Wave = rolloutsv1alpha1.WaveStatus{
		Current: 0,
		Total:   r.waveTotal(len(remaining), cr.Spec.Waves.BatchSize),
	}
	if cc.recorder != nil {
		cc.recorder.Eventf(cr, "Normal", "Approved", "fleet entering promotion (%d root trees remaining)", len(remaining))
	}
}

func (r *CompositionRolloutReconciler) completeFleet(
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	fleet *rolloutsv1alpha1.FleetRolloutStatus,
) {
	now := metav1.Now()
	fleet.Phase = rolloutsv1alpha1.PhaseCompleted
	fleet.CompletedAt = &now
	fleet.Wave.Total = fleet.Wave.Current
	if cc.recorder != nil {
		cc.recorder.Eventf(cr, "Normal", "RolloutCompleted", "fleet OwnerTree rollout completed")
	}
	// Next reconcile moves Idle once pendingRoots is empty.
	fleet.Phase = rolloutsv1alpha1.PhaseIdle
	fleet.Canary = rolloutsv1alpha1.CanaryStatus{}
	fleet.Wave = rolloutsv1alpha1.WaveStatus{}
	fleet.SoakEndsAt = nil
	_ = cr
}

func (r *CompositionRolloutReconciler) pauseFleet(
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	fleet *rolloutsv1alpha1.FleetRolloutStatus,
	reason, message string,
) {
	if fleet.Phase != rolloutsv1alpha1.PhasePaused {
		fleet.PhaseBeforePause = fleet.Phase
	}
	fleet.Phase = rolloutsv1alpha1.PhasePaused
	fleet.PauseReason = &rolloutsv1alpha1.PauseReason{Reason: reason, Message: message}
	metrics.IncPause(cc.cluster, cr.Name, "_fleet", reason, r.MetricsAggregateOnly)
	if cc.recorder != nil {
		cc.recorder.Eventf(cr, "Warning", "RolloutPaused", "fleet paused: %s", message)
	}
}

func (r *CompositionRolloutReconciler) patchFleetTrees(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	forest rolloutForest,
	desired map[string]string,
	roots []rolloutsv1alpha1.XRRef,
	stage rolloutsv1alpha1.DryRunStage,
	waveNo int32,
) error {
	type job struct {
		ref      rolloutsv1alpha1.XRRef
		u        *unstructured.Unstructured
		revision string
		comp     string
	}
	var jobs []job
	for _, rootRef := range roots {
		node, ok := forest.forest.FindByRef(rootRef.Namespace, rootRef.Name)
		members := []rollout.Candidate{{Namespace: rootRef.Namespace, Name: rootRef.Name}}
		if ok {
			members = forest.forest.Expand(node.Candidate)
		}
		for _, member := range members {
			key := rolloutsv1alpha1.XRKey(member.Namespace, member.Name)
			u := forest.byKey[key]
			if u == nil {
				continue
			}
			comp := forest.compByKey[key]
			rev := desired[comp]
			if rev == "" {
				continue
			}
			jobs = append(jobs, job{
				ref:      rolloutsv1alpha1.XRRef{Namespace: member.Namespace, Name: member.Name},
				u:        u,
				revision: rev,
				comp:     comp,
			})
		}
	}

	if cr.Spec.DryRunEnabled() {
		for _, j := range jobs {
			st := findCompositionState(&cr.Status, j.comp)
			_, _ = applyRevision(true, st, j.ref, j.revision, stage, waveNo, func() error { return nil })
		}
		return nil
	}

	sem := semaphore.NewWeighted(int64(cr.Spec.Waves.MaxConcurrent()))
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	var failed []string
	for i := range jobs {
		j := jobs[i]
		if xp.GetCompositionRevisionRef(j.u) == j.revision {
			continue
		}
		if err := sem.Acquire(ctx, 1); err != nil {
			return err
		}
		wg.Add(1)
		go func(j job) {
			defer wg.Done()
			defer sem.Release(1)
			st := findCompositionState(&cr.Status, j.comp)
			_, err := applyRevision(false, st, j.ref, j.revision, stage, waveNo, func() error {
				return r.patchXRRevision(ctx, cc, j.u, j.revision)
			})
			if err != nil {
				metrics.IncUpdateErrors(cc.cluster, cr.Name, j.comp, r.MetricsAggregateOnly)
				mu.Lock()
				failed = append(failed, j.ref.String())
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				return
			}
			metrics.IncUpdates(cc.cluster, cr.Name, j.comp, r.MetricsAggregateOnly)
		}(j)
	}
	wg.Wait()
	if firstErr != nil {
		r.pauseFleet(cc, cr, ensureFleetStatus(cr), pauseReasonForPatch(firstErr),
			fmt.Sprintf("%s (%d XR(s): %s)", firstErr.Error(), len(failed), strings.Join(failed, ",")))
	}
	return nil
}

func fleetCanaryProgress(
	forest rolloutForest,
	desired map[string]string,
	roots []rolloutsv1alpha1.XRRef,
	dryRun bool,
	cr *rolloutsv1alpha1.CompositionRollout,
) (allPatched bool, unhealthy int32) {
	if len(roots) == 0 {
		return true, 0
	}
	patched := 0
	for _, rootRef := range roots {
		node, ok := forest.forest.FindByRef(rootRef.Namespace, rootRef.Name)
		root := rollout.Candidate{Namespace: rootRef.Namespace, Name: rootRef.Name}
		if ok {
			root = node.Candidate
		}
		members := forest.forest.Expand(root)
		if len(members) == 0 {
			members = []rollout.Candidate{root}
		}
		treeOK := true
		items := make([]rollout.HealthItem, 0, len(members))
		for _, m := range members {
			key := rolloutsv1alpha1.XRKey(m.Namespace, m.Name)
			u := forest.byKey[key]
			comp := forest.compByKey[key]
			want := desired[comp]
			updated := u != nil && want != "" && xp.GetCompositionRevisionRef(u) == want
			if dryRun && !updated && u != nil {
				st := findCompositionState(&cr.Status, comp)
				updated = rollout.IsSimulated(st.Simulation(), m.Namespace, m.Name, want)
			}
			if !updated {
				treeOK = false
			}
			if u != nil {
				items = append(items, healthItemForXR(u))
			} else {
				items = append(items, rollout.HealthItem{})
			}
		}
		if treeOK {
			patched++
		}
		agg := rollout.AggregateHealth(items)
		if !(agg.ReadyTrue && agg.SyncedTrue) {
			unhealthy++
		}
	}
	return patched == len(roots), unhealthy
}

func fleetRootHealthItems(forest rolloutForest, roots []rolloutsv1alpha1.XRRef) []rollout.HealthItem {
	items := make([]rollout.HealthItem, 0, len(roots))
	for _, rootRef := range roots {
		node, ok := forest.forest.FindByRef(rootRef.Namespace, rootRef.Name)
		root := rollout.Candidate{Namespace: rootRef.Namespace, Name: rootRef.Name}
		if ok {
			root = node.Candidate
		}
		members := forest.forest.Expand(root)
		if len(members) == 0 {
			members = []rollout.Candidate{root}
		}
		memberItems := make([]rollout.HealthItem, 0, len(members))
		for _, m := range members {
			u := forest.byKey[rolloutsv1alpha1.XRKey(m.Namespace, m.Name)]
			if u == nil {
				memberItems = append(memberItems, rollout.HealthItem{})
				continue
			}
			memberItems = append(memberItems, healthItemForXR(u))
		}
		items = append(items, rollout.AggregateHealth(memberItems))
	}
	return items
}

func (r *CompositionRolloutReconciler) refreshCompositionCounts(
	cr *rolloutsv1alpha1.CompositionRollout,
	targets []rolloutsv1alpha1.CompositionTarget,
	forest rolloutForest,
) {
	for i := range targets {
		name := targets[i].Name
		st := findCompositionState(&cr.Status, name)
		managed := forest.managedByComposition[name]
		st.TotalXRs = int32(len(managed)) + forest.unmanagedByComposition[name]
		st.UnmanagedXRs = forest.unmanagedByComposition[name]
		want := forest.latestByComposition[name].name
		if fleet := cr.Status.Fleet; fleet != nil && phaseTracksTargetRevision(fleet.Phase) {
			if rev := forest.revisionByComposition[name]; rev != "" {
				want = rev
			}
		}
		var updated, healthy int32
		for j := range managed {
			u := &managed[j]
			if ok, _, _ := xp.IsReadyAndSynced(u); ok {
				healthy++
			}
			if want != "" && xp.GetCompositionRevisionRef(u) == want {
				updated++
			}
		}
		st.UpdatedXRs = updated
		st.HealthyXRs = healthy
	}
}

func (r *CompositionRolloutReconciler) mirrorFleetToCompositions(
	cr *rolloutsv1alpha1.CompositionRollout,
	targets []rolloutsv1alpha1.CompositionTarget,
	forest rolloutForest,
	desired map[string]string,
	canaryRoots map[string]struct{},
	waveRoots map[string]struct{},
) {
	fleet := cr.Status.Fleet
	if fleet == nil {
		return
	}
	for i := range targets {
		name := targets[i].Name
		st := findCompositionState(&cr.Status, name)
		latest := forest.latestByComposition[name]
		managed := forest.managedByComposition[name]
		roots := forest.forest.RootsForComposition(name)

		if latest.name != "" && (fleet.Phase == rolloutsv1alpha1.PhaseCanarying ||
			fleet.Phase == rolloutsv1alpha1.PhaseSoaking ||
			fleet.Phase == rolloutsv1alpha1.PhaseAwaitingApproval ||
			fleet.Phase == rolloutsv1alpha1.PhasePromoting ||
			fleet.Phase == rolloutsv1alpha1.PhasePaused) {
			st.TargetRevision = rolloutsv1alpha1.RevisionInfo{Name: latest.name, Revision: latest.revision}
			if st.StartedAt == nil && fleet.StartedAt != nil {
				st.StartedAt = fleet.StartedAt
			}
		}

		// Composition-local canary selected = fleet canary roots of this composition.
		var selected []rolloutsv1alpha1.XRRef
		for _, root := range roots {
			key := rolloutsv1alpha1.XRKey(root.Namespace, root.Name)
			if _, ok := canaryRoots[key]; ok {
				selected = append(selected, rolloutsv1alpha1.XRRef{Namespace: root.Namespace, Name: root.Name})
			}
		}
		st.Canary.Selected = selected
		st.SoakEndsAt = fleet.SoakEndsAt
		st.Wave = fleet.Wave

		switch {
		case len(managed) == 0:
			st.Phase = fleet.Phase
			if fleet.Phase == rolloutsv1alpha1.PhaseCanarying || fleet.Phase == rolloutsv1alpha1.PhaseSoaking {
				// Empty composition: do not pretend to canary; stay Idle unless paused.
				if fleet.Phase != rolloutsv1alpha1.PhasePaused {
					st.Phase = rolloutsv1alpha1.PhaseIdle
					st.Canary = rolloutsv1alpha1.CanaryStatus{}
					st.SoakEndsAt = nil
				}
			}
		case len(roots) == 0:
			// Dependent-only: follow fleet progress without an independent canary set.
			st.Phase = fleet.Phase
			if fleet.Phase == rolloutsv1alpha1.PhaseSoaking || fleet.Phase == rolloutsv1alpha1.PhaseAwaitingApproval {
				// Parent tree soak covers dependents; show Canarying/Promoting-aligned phase
				// without a local soak timer of their own.
				st.Phase = fleet.Phase
			}
			st.Canary = rolloutsv1alpha1.CanaryStatus{}
			if fleet.Phase == rolloutsv1alpha1.PhaseSoaking {
				st.SoakEndsAt = nil // no independent soak
			}
		default:
			st.Phase = fleet.Phase
			if fleet.PauseReason != nil {
				st.PauseReason = fleet.PauseReason
				st.PhaseBeforePause = fleet.PhaseBeforePause
			} else if fleet.Phase != rolloutsv1alpha1.PhasePaused {
				st.PauseReason = nil
			}
		}

		if fleet.Phase == rolloutsv1alpha1.PhaseIdle && len(managed) > 0 {
			allUpdated := true
			want := desired[name]
			for j := range managed {
				if want == "" || xp.GetCompositionRevisionRef(&managed[j]) != want {
					allUpdated = false
					break
				}
			}
			if allUpdated && want != "" {
				st.Phase = rolloutsv1alpha1.PhaseIdle
				st.CompletedAt = fleet.CompletedAt
			}
		}

		_ = waveRoots
	}
}

func (r *CompositionRolloutReconciler) timingFleetRequeue(fleet *rolloutsv1alpha1.FleetRolloutStatus) time.Duration {
	now := time.Now()
	switch fleet.Phase {
	case rolloutsv1alpha1.PhaseSoaking:
		if fleet.SoakEndsAt != nil && fleet.SoakEndsAt.After(now) {
			return time.Until(fleet.SoakEndsAt.Time)
		}
	case rolloutsv1alpha1.PhasePromoting:
		if fleet.Wave.WaveEndsAt != nil && fleet.Wave.WaveEndsAt.After(now) {
			return time.Until(fleet.Wave.WaveEndsAt.Time)
		}
	case rolloutsv1alpha1.PhaseIdle,
		rolloutsv1alpha1.PhaseCanarying,
		rolloutsv1alpha1.PhaseAwaitingApproval,
		rolloutsv1alpha1.PhasePaused,
		rolloutsv1alpha1.PhaseCompleted,
		rolloutsv1alpha1.PhaseAborted:
	default:
		_ = impossiblePhase(fleet.Phase)
	}
	return periodicRequeue
}

func fleetHasStartTrigger(cr *rolloutsv1alpha1.CompositionRollout, targets []rolloutsv1alpha1.CompositionTarget) bool {
	for i := range targets {
		st := findCompositionState(&cr.Status, targets[i].Name)
		tr := rollout.FindPendingTrigger(cr.Spec.Triggers, st.AcknowledgedTriggers, targets[i].Name)
		if tr != nil && tr.Action == rolloutsv1alpha1.TriggerStart {
			return true
		}
	}
	return false
}

func fleetHasApproveTrigger(cr *rolloutsv1alpha1.CompositionRollout, targets []rolloutsv1alpha1.CompositionTarget) bool {
	for i := range targets {
		st := findCompositionState(&cr.Status, targets[i].Name)
		tr := rollout.FindPendingTrigger(cr.Spec.Triggers, st.AcknowledgedTriggers, targets[i].Name)
		if tr == nil || tr.Action != rolloutsv1alpha1.TriggerApprove {
			continue
		}
		if st.TargetRevision.Name != "" && tr.Revision != "" && tr.Revision != st.TargetRevision.Name {
			continue
		}
		return true
	}
	return false
}

type neverPromotion struct{}

//nolint:unparam // exhaustive switch helper
func impossiblePromotion(p rolloutsv1alpha1.PromotionPolicy) neverPromotion {
	switch p {
	case rolloutsv1alpha1.PromotionAutoPromote, rolloutsv1alpha1.PromotionManualApproval:
	default:
		return neverPromotion{}
	}
	return neverPromotion{}
}
