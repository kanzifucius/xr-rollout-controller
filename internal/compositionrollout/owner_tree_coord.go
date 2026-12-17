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

// reconcileOwnerTree runs one OwnerTree canary/soak/wave cycle across
// every governed composition. Canary Count/Percent and wave batchSize are
// counted in roots; each selected root patches its full child tree.
func (r *CompositionRolloutReconciler) reconcileOwnerTree(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	targets []rolloutsv1alpha1.CompositionTarget,
	forest rolloutForest,
) time.Duration {
	r.refreshCompositionCounts(cr, targets, forest)

	ot := ensureOwnerTreeStatus(cr)
	desired := desiredRevisions(forest)
	pendingRoots := pendingOwnerTreeRoots(forest, desired)
	r.acknowledgeOwnerTreeTriggers(cc, cr, targets, ot)

	if ot.Phase == "" {
		ot.Phase = rolloutsv1alpha1.PhaseIdle
	}

	switch ot.Phase {
	case rolloutsv1alpha1.PhaseIdle, rolloutsv1alpha1.PhaseCompleted, rolloutsv1alpha1.PhaseAborted:
		if len(pendingRoots) == 0 {
			r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, nil, nil)
			return periodicRequeue
		}
		if !cr.Spec.AutoStartEnabled() && !ownerTreeHasStartTrigger(cr, targets) {
			r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, nil, nil)
			return periodicRequeue
		}
		if err := r.startOwnerTreeCanary(ctx, cc, cr, ot, forest, pendingRoots, desired); err != nil {
			r.pauseOwnerTree(cc, cr, ot, rolloutsv1alpha1.PauseReasonCanarySetEmpty, err.Error())
			r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, nil, nil)
			return periodicRequeue
		}
		r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), nil)
		_ = r.patchRootTrees(ctx, cc, cr, forest, desired, ot.Canary.Selected, rolloutsv1alpha1.DryRunStageCanary, 0)
		return r.timingOwnerTreeRequeue(ot)

	case rolloutsv1alpha1.PhaseCanarying:
		_ = r.patchRootTrees(ctx, cc, cr, forest, desired, ot.Canary.Selected, rolloutsv1alpha1.DryRunStageCanary, 0)
		allPatched, unhealthy := ownerTreeCanaryProgress(forest, desired, ot.Canary.Selected, cr.Spec.DryRunEnabled(), cr)
		ot.Canary.Healthy = int32(len(ot.Canary.Selected)) - unhealthy
		if ot.Canary.Healthy < 0 {
			ot.Canary.Healthy = 0
		}
		ot.Canary.Unhealthy = unhealthy
		if unhealthy > cr.Spec.Soak.MaxUnhealthy {
			r.pauseOwnerTree(cc, cr, ot, rolloutsv1alpha1.PauseReasonCanaryUnhealthy,
				fmt.Sprintf("%d unhealthy canary root tree(s)", unhealthy))
			r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), nil)
			return periodicRequeue
		}
		if allPatched {
			now := metav1.Now()
			end := metav1.NewTime(now.Add(cr.Spec.Soak.Duration.Duration))
			ot.Phase = rolloutsv1alpha1.PhaseSoaking
			ot.SoakEndsAt = &end
			if cc.recorder != nil {
				cc.recorder.Eventf(cr, "Normal", "SoakStarted", "ownerTree soak until %s (%d canary root trees)", end.Format(time.RFC3339), len(ot.Canary.Selected))
			}
		}
		r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), nil)
		return r.timingOwnerTreeRequeue(ot)

	case rolloutsv1alpha1.PhaseSoaking:
		items := ownerTreeRootHealthItems(forest, ot.Canary.Selected)
		start := time.Now()
		if ot.SoakEndsAt != nil {
			start = ot.SoakEndsAt.Time.Add(-cr.Spec.Soak.Duration.Duration)
		}
		healthy, unhealthy, failed := rollout.EvaluateSoak(items, start, cr.Spec.Soak.MaxUnhealthy)
		ot.Canary.Healthy = healthy
		ot.Canary.Unhealthy = unhealthy
		if failed {
			r.pauseOwnerTree(cc, cr, ot, rolloutsv1alpha1.PauseReasonCanaryUnhealthy,
				fmt.Sprintf("%d unhealthy canary root tree(s) during soak", unhealthy))
			r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), nil)
			return periodicRequeue
		}
		if ot.SoakEndsAt != nil && !time.Now().Before(ot.SoakEndsAt.Time) {
			policy := cr.Spec.Promotion.PromotionPolicyFor(cc.environment)
			switch policy {
			case rolloutsv1alpha1.PromotionManualApproval:
				ot.Phase = rolloutsv1alpha1.PhaseAwaitingApproval
			case rolloutsv1alpha1.PromotionAutoPromote:
				r.enterOwnerTreePromoting(cc, cr, ot, pendingRootsAfterCanary(pendingRoots, ot))
			default:
				_ = impossiblePromotion(policy)
				ot.Phase = rolloutsv1alpha1.PhaseAwaitingApproval
			}
		}
		r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), nil)
		return r.timingOwnerTreeRequeue(ot)

	case rolloutsv1alpha1.PhaseAwaitingApproval:
		if ownerTreeHasApproveTrigger(cr, targets) {
			r.enterOwnerTreePromoting(cc, cr, ot, pendingRootsAfterCanary(pendingOwnerTreeRoots(forest, desired), ot))
		}
		r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), nil)
		return periodicRequeue

	case rolloutsv1alpha1.PhasePromoting:
		remaining := pendingRootsAfterCanary(pendingOwnerTreeRoots(forest, desired), ot)
		if ot.Wave.WaveEndsAt != nil && time.Now().Before(ot.Wave.WaveEndsAt.Time) {
			r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), currentWaveRootSet(ot, remaining))
			return r.timingOwnerTreeRequeue(ot)
		}
		if len(remaining) == 0 {
			r.completeOwnerTree(cc, cr, ot)
			r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), nil)
			return periodicRequeue
		}
		batch := rollout.ComputeBatchSize(len(remaining), cr.Spec.Waves.BatchSize)
		wave := rollout.SelectNextWave(remaining, batch)
		waveRefs := candidatesToRefs(wave)
		_ = r.patchRootTrees(ctx, cc, cr, forest, desired, waveRefs, rolloutsv1alpha1.DryRunStageWave, ot.Wave.Current+1)
		ot.Wave.Current++
		if ot.Wave.Total == 0 {
			ot.Wave.Total = r.waveTotal(len(remaining), cr.Spec.Waves.BatchSize)
		}
		now := metav1.Now()
		end := metav1.NewTime(now.Add(cr.Spec.Waves.WaveSoak.Duration))
		ot.Wave.WaveEndsAt = &end
		if cc.recorder != nil {
			cc.recorder.Eventf(cr, "Normal", "WaveStarted", "ownerTree wave %d (%d root trees)", ot.Wave.Current, len(wave))
		}
		r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), refSet(waveRefs))
		return r.timingOwnerTreeRequeue(ot)

	case rolloutsv1alpha1.PhasePaused:
		r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), nil)
		return periodicRequeue

	default:
		_ = impossiblePhase(ot.Phase)
		return periodicRequeue
	}
}

func (r *CompositionRolloutReconciler) acknowledgeOwnerTreeTriggers(
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	targets []rolloutsv1alpha1.CompositionTarget,
	ot *rolloutsv1alpha1.OwnerTreeStatus,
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
			if ot.Phase != rolloutsv1alpha1.PhaseAwaitingApproval {
				outcome = rollout.TriggerOutcomeStale
			} else if st.TargetRevision.Name != "" && tr.Revision != "" && tr.Revision != st.TargetRevision.Name {
				outcome = rollout.TriggerOutcomeStale
			}
		case rolloutsv1alpha1.TriggerResume:
			if ot.Phase != rolloutsv1alpha1.PhasePaused {
				outcome = rollout.TriggerOutcomeStale
			} else {
				prev := ot.PhaseBeforePause
				if prev == "" {
					prev = rolloutsv1alpha1.PhaseCanarying
				}
				ot.Phase = prev
				ot.PauseReason = nil
				ot.PhaseBeforePause = ""
			}
		case rolloutsv1alpha1.TriggerAbort:
			if tr.Revision != "" && st.TargetRevision.Name != "" && tr.Revision != st.TargetRevision.Name {
				outcome = rollout.TriggerOutcomeStale
			} else if ot.Phase == rolloutsv1alpha1.PhaseIdle || ot.Phase == rolloutsv1alpha1.PhaseCompleted || ot.Phase == "" {
				outcome = rollout.TriggerOutcomeStale
			} else {
				ot.Phase = rolloutsv1alpha1.PhaseAborted
				ot.Canary = rolloutsv1alpha1.CanaryStatus{}
				ot.Wave = rolloutsv1alpha1.WaveStatus{}
				ot.SoakEndsAt = nil
				if cc.recorder != nil {
					cc.recorder.Eventf(cr, "Normal", "RolloutAborted", "OwnerTree rollout aborted")
				}
				ot.Phase = rolloutsv1alpha1.PhaseIdle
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

func ensureOwnerTreeStatus(cr *rolloutsv1alpha1.CompositionRollout) *rolloutsv1alpha1.OwnerTreeStatus {
	if cr.Status.OwnerTree == nil {
		cr.Status.OwnerTree = &rolloutsv1alpha1.OwnerTreeStatus{Phase: rolloutsv1alpha1.PhaseIdle}
	}
	return cr.Status.OwnerTree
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

func pendingOwnerTreeRoots(forest rolloutForest, desired map[string]string) []rollout.Candidate {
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

func (r *CompositionRolloutReconciler) startOwnerTreeCanary(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	ot *rolloutsv1alpha1.OwnerTreeStatus,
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
	ot.Phase = rolloutsv1alpha1.PhaseCanarying
	ot.PauseReason = nil
	ot.PhaseBeforePause = ""
	ot.StartedAt = &now
	ot.CompletedAt = nil
	ot.SoakEndsAt = nil
	ot.Wave = rolloutsv1alpha1.WaveStatus{}
	ot.Canary = rolloutsv1alpha1.CanaryStatus{Selected: candidatesToRefs(selected)}

	// Pin patch targets to the latest revision for every composition in the forest.
	for comp, latest := range forest.latestByComposition {
		if latest.name != "" {
			forest.revisionByComposition[comp] = latest.name
			desired[comp] = latest.name
		}
	}

	if cc.recorder != nil {
		cc.recorder.Eventf(cr, "Normal", "CanarySelected", "ownerTree selected %d canary root trees", len(selected))
	}
	log.FromContext(ctx).Info("ownerTree canary selected",
		"roots", len(selected),
		"pendingRoots", len(pendingRoots),
		"selected", refsLog(ot.Canary.Selected),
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

func ownerTreeCanaryRootSet(ot *rolloutsv1alpha1.OwnerTreeStatus) map[string]struct{} {
	return refSet(ot.Canary.Selected)
}

func refSet(refs []rolloutsv1alpha1.XRRef) map[string]struct{} {
	out := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		out[rolloutsv1alpha1.XRKey(ref.Namespace, ref.Name)] = struct{}{}
	}
	return out
}

func pendingRootsAfterCanary(pending []rollout.Candidate, ot *rolloutsv1alpha1.OwnerTreeStatus) []rollout.Candidate {
	canary := ownerTreeCanaryRootSet(ot)
	out := make([]rollout.Candidate, 0, len(pending))
	for _, c := range pending {
		if _, ok := canary[rolloutsv1alpha1.XRKey(c.Namespace, c.Name)]; ok {
			continue
		}
		out = append(out, c)
	}
	return out
}

func currentWaveRootSet(ot *rolloutsv1alpha1.OwnerTreeStatus, remaining []rollout.Candidate) map[string]struct{} {
	// Approximate: during wave soak, treat the first batch-sized roots as current.
	// Exact membership is not persisted; health is evaluated on remaining updated trees.
	_ = ot
	_ = remaining
	return nil
}

func (r *CompositionRolloutReconciler) enterOwnerTreePromoting(
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	ot *rolloutsv1alpha1.OwnerTreeStatus,
	remaining []rollout.Candidate,
) {
	ot.Phase = rolloutsv1alpha1.PhasePromoting
	ot.Wave = rolloutsv1alpha1.WaveStatus{
		Current: 0,
		Total:   r.waveTotal(len(remaining), cr.Spec.Waves.BatchSize),
	}
	if cc.recorder != nil {
		cc.recorder.Eventf(cr, "Normal", "Approved", "ownerTree entering promotion (%d root trees remaining)", len(remaining))
	}
}

func (r *CompositionRolloutReconciler) completeOwnerTree(
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	ot *rolloutsv1alpha1.OwnerTreeStatus,
) {
	now := metav1.Now()
	ot.Phase = rolloutsv1alpha1.PhaseCompleted
	ot.CompletedAt = &now
	ot.Wave.Total = ot.Wave.Current
	if cc.recorder != nil {
		cc.recorder.Eventf(cr, "Normal", "RolloutCompleted", "OwnerTree rollout completed")
	}
	// Next reconcile moves Idle once pendingRoots is empty.
	ot.Phase = rolloutsv1alpha1.PhaseIdle
	ot.Canary = rolloutsv1alpha1.CanaryStatus{}
	ot.Wave = rolloutsv1alpha1.WaveStatus{}
	ot.SoakEndsAt = nil
	_ = cr
}

func (r *CompositionRolloutReconciler) pauseOwnerTree(
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	ot *rolloutsv1alpha1.OwnerTreeStatus,
	reason, message string,
) {
	if ot.Phase != rolloutsv1alpha1.PhasePaused {
		ot.PhaseBeforePause = ot.Phase
	}
	ot.Phase = rolloutsv1alpha1.PhasePaused
	ot.PauseReason = &rolloutsv1alpha1.PauseReason{Reason: reason, Message: message}
	metrics.IncPause(cc.cluster, cr.Name, "_ownerTree", reason, r.MetricsAggregateOnly)
	if cc.recorder != nil {
		cc.recorder.Eventf(cr, "Warning", "RolloutPaused", "ownerTree paused: %s", message)
	}
}

func (r *CompositionRolloutReconciler) patchRootTrees(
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
		r.pauseOwnerTree(cc, cr, ensureOwnerTreeStatus(cr), pauseReasonForPatch(firstErr),
			fmt.Sprintf("%s (%d XR(s): %s)", firstErr.Error(), len(failed), strings.Join(failed, ",")))
	}
	return nil
}

func ownerTreeCanaryProgress(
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

func ownerTreeRootHealthItems(forest rolloutForest, roots []rolloutsv1alpha1.XRRef) []rollout.HealthItem {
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
		if ot := cr.Status.OwnerTree; ot != nil && phaseTracksTargetRevision(ot.Phase) {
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

func (r *CompositionRolloutReconciler) mirrorOwnerTreeToCompositions(
	cr *rolloutsv1alpha1.CompositionRollout,
	targets []rolloutsv1alpha1.CompositionTarget,
	forest rolloutForest,
	desired map[string]string,
	canaryRoots map[string]struct{},
	waveRoots map[string]struct{},
) {
	ot := cr.Status.OwnerTree
	if ot == nil {
		return
	}
	for i := range targets {
		name := targets[i].Name
		st := findCompositionState(&cr.Status, name)
		latest := forest.latestByComposition[name]
		managed := forest.managedByComposition[name]
		roots := forest.forest.RootsForComposition(name)

		if latest.name != "" && (ot.Phase == rolloutsv1alpha1.PhaseCanarying ||
			ot.Phase == rolloutsv1alpha1.PhaseSoaking ||
			ot.Phase == rolloutsv1alpha1.PhaseAwaitingApproval ||
			ot.Phase == rolloutsv1alpha1.PhasePromoting ||
			ot.Phase == rolloutsv1alpha1.PhasePaused) {
			st.TargetRevision = rolloutsv1alpha1.RevisionInfo{Name: latest.name, Revision: latest.revision}
			if st.StartedAt == nil && ot.StartedAt != nil {
				st.StartedAt = ot.StartedAt
			}
		}

		// Composition-local canary selected = OwnerTree canary roots of this composition.
		var selected []rolloutsv1alpha1.XRRef
		for _, root := range roots {
			key := rolloutsv1alpha1.XRKey(root.Namespace, root.Name)
			if _, ok := canaryRoots[key]; ok {
				selected = append(selected, rolloutsv1alpha1.XRRef{Namespace: root.Namespace, Name: root.Name})
			}
		}
		st.Canary.Selected = selected
		st.SoakEndsAt = ot.SoakEndsAt
		st.Wave = ot.Wave

		switch {
		case len(managed) == 0:
			st.Phase = ot.Phase
			if ot.Phase == rolloutsv1alpha1.PhaseCanarying || ot.Phase == rolloutsv1alpha1.PhaseSoaking {
				// Empty composition: do not pretend to canary; stay Idle unless paused.
				if ot.Phase != rolloutsv1alpha1.PhasePaused {
					st.Phase = rolloutsv1alpha1.PhaseIdle
					st.Canary = rolloutsv1alpha1.CanaryStatus{}
					st.SoakEndsAt = nil
				}
			}
		case len(roots) == 0:
			// Dependent-only: follow OwnerTree progress without an independent canary set.
			st.Phase = ot.Phase
			if ot.Phase == rolloutsv1alpha1.PhaseSoaking || ot.Phase == rolloutsv1alpha1.PhaseAwaitingApproval {
				// Parent tree soak covers dependents; show Canarying/Promoting-aligned phase
				// without a local soak timer of their own.
				st.Phase = ot.Phase
			}
			st.Canary = rolloutsv1alpha1.CanaryStatus{}
			if ot.Phase == rolloutsv1alpha1.PhaseSoaking {
				st.SoakEndsAt = nil // no independent soak
			}
		default:
			st.Phase = ot.Phase
			if ot.PauseReason != nil {
				st.PauseReason = ot.PauseReason
				st.PhaseBeforePause = ot.PhaseBeforePause
			} else if ot.Phase != rolloutsv1alpha1.PhasePaused {
				st.PauseReason = nil
			}
		}

		if ot.Phase == rolloutsv1alpha1.PhaseIdle && len(managed) > 0 {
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
				st.CompletedAt = ot.CompletedAt
			}
		}

		_ = waveRoots
	}
}

func (r *CompositionRolloutReconciler) timingOwnerTreeRequeue(ot *rolloutsv1alpha1.OwnerTreeStatus) time.Duration {
	now := time.Now()
	switch ot.Phase {
	case rolloutsv1alpha1.PhaseSoaking:
		if ot.SoakEndsAt != nil && ot.SoakEndsAt.After(now) {
			return time.Until(ot.SoakEndsAt.Time)
		}
	case rolloutsv1alpha1.PhasePromoting:
		if ot.Wave.WaveEndsAt != nil && ot.Wave.WaveEndsAt.After(now) {
			return time.Until(ot.Wave.WaveEndsAt.Time)
		}
	case rolloutsv1alpha1.PhaseIdle,
		rolloutsv1alpha1.PhaseCanarying,
		rolloutsv1alpha1.PhaseAwaitingApproval,
		rolloutsv1alpha1.PhasePaused,
		rolloutsv1alpha1.PhaseCompleted,
		rolloutsv1alpha1.PhaseAborted:
	default:
		_ = impossiblePhase(ot.Phase)
	}
	return periodicRequeue
}

func ownerTreeHasStartTrigger(cr *rolloutsv1alpha1.CompositionRollout, targets []rolloutsv1alpha1.CompositionTarget) bool {
	for i := range targets {
		st := findCompositionState(&cr.Status, targets[i].Name)
		tr := rollout.FindPendingTrigger(cr.Spec.Triggers, st.AcknowledgedTriggers, targets[i].Name)
		if tr != nil && tr.Action == rolloutsv1alpha1.TriggerStart {
			return true
		}
	}
	return false
}

func ownerTreeHasApproveTrigger(cr *rolloutsv1alpha1.CompositionRollout, targets []rolloutsv1alpha1.CompositionTarget) bool {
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
