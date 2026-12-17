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
// counted in roots (optionally scoped to spec.ownerTree.groupOrder); each
// selected root patches its full child tree.
func (r *CompositionRolloutReconciler) reconcileOwnerTree(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	targets []rolloutsv1alpha1.CompositionTarget,
	forest rolloutForest,
	persist statusPersister,
) time.Duration {
	after := r.reconcileOwnerTreeStep(ctx, cc, cr, targets, forest, persist)
	ot := ensureOwnerTreeStatus(cr)
	r.refreshOwnerTreeView(cr, ot, forest, desiredRevisions(forest))
	return after
}

func (r *CompositionRolloutReconciler) reconcileOwnerTreeStep(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	targets []rolloutsv1alpha1.CompositionTarget,
	forest rolloutForest,
	persist statusPersister,
) time.Duration {
	r.refreshCompositionCounts(cr, targets, forest)

	ot := ensureOwnerTreeStatus(cr)
	desired := desiredRevisions(forest)
	pendingRoots := pendingOwnerTreeRoots(forest, desired)
	r.acknowledgeOwnerTreeTriggers(cc, cr, targets, ot)

	if ot.Phase == "" {
		ot.Phase = rolloutsv1alpha1.PhaseIdle
	}

	if r.supersedeOwnerTreeCycle(cc, cr, ot, forest) {
		pendingRoots = pendingOwnerTreeRoots(forest, desired)
	}

	groupOf := ownerTreeRootGroupOf(forest)
	scopedPending := ownerTreeScopedPending(cr, ot, forest, pendingRoots, groupOf)

	switch ot.Phase {
	case rolloutsv1alpha1.PhaseIdle, rolloutsv1alpha1.PhaseCompleted, rolloutsv1alpha1.PhaseAborted:
		return r.reconcileOwnerTreeIdle(ctx, cc, cr, targets, forest, ot, desired, pendingRoots, groupOf, persist)

	case rolloutsv1alpha1.PhaseCanarying:
		selected := ot.CanarySelected()
		_ = r.patchRootTrees(ctx, cc, cr, forest, desired, selected, rolloutsv1alpha1.DryRunStageCanary, 0)
		allPatched, unhealthy := ownerTreeCanaryProgress(forest, desired, selected, cr.Spec.DryRunEnabled(), cr)
		canary := ot.EnsureCanary()
		canary.Healthy = int32(len(selected)) - unhealthy
		if canary.Healthy < 0 {
			canary.Healthy = 0
		}
		canary.Unhealthy = unhealthy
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
				cc.recorder.Eventf(cr, "Normal", "SoakStarted", "ownerTree soak until %s (%d canary root trees)", end.Format(time.RFC3339), len(selected))
			}
		}
		r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), nil)
		return r.timingOwnerTreeRequeue(ot)

	case rolloutsv1alpha1.PhaseSoaking:
		selected := ot.CanarySelected()
		items := ownerTreeRootHealthItems(forest, selected)
		start := time.Now()
		if ot.SoakEndsAt != nil {
			start = ot.SoakEndsAt.Time.Add(-cr.Spec.Soak.Duration.Duration)
		}
		healthy, unhealthy, failed := rollout.EvaluateSoak(items, start, cr.Spec.Soak.MaxUnhealthy)
		canary := ot.EnsureCanary()
		canary.Healthy = healthy
		canary.Unhealthy = unhealthy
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
				r.enterOwnerTreePromoting(cc, cr, ot, pendingRootsAfterCanary(scopedPending, ot))
			default:
				_ = impossiblePromotion(policy)
				ot.Phase = rolloutsv1alpha1.PhaseAwaitingApproval
			}
		}
		r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), nil)
		return r.timingOwnerTreeRequeue(ot)

	case rolloutsv1alpha1.PhaseAwaitingApproval:
		if ownerTreeHasApproveTrigger(cr, targets) {
			r.enterOwnerTreePromoting(cc, cr, ot, pendingRootsAfterCanary(scopedPending, ot))
		}
		r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), nil)
		return periodicRequeue

	case rolloutsv1alpha1.PhasePromoting:
		return r.reconcileOwnerTreePromoting(ctx, cc, cr, targets, forest, ot, desired, scopedPending, groupOf, persist)

	case rolloutsv1alpha1.PhasePaused:
		r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), nil)
		return periodicRequeue

	default:
		_ = impossiblePhase(ot.Phase)
		return periodicRequeue
	}
}

// supersedeOwnerTreeCycle ends a running cycle when onNewRevision is Restart
// and a composition has a newer revision than the one the cycle is rolling
// out. The cycle is recorded as Superseded and the phase returns to Idle, so
// the idle path can start a fresh cycle for the newer revision.
func (r *CompositionRolloutReconciler) supersedeOwnerTreeCycle(
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	ot *rolloutsv1alpha1.OwnerTreeStatus,
	forest rolloutForest,
) bool {
	if cr.Spec.OnNewRevision != rolloutsv1alpha1.NewRevisionRestart || !phaseTracksTargetRevision(ot.Phase) {
		return false
	}
	newer := false
	for comp, latest := range forest.latestByComposition {
		if cur := forest.revisionByComposition[comp]; latest.name != "" && cur != "" && cur != latest.name {
			newer = true
			break
		}
	}
	if !newer {
		return false
	}
	finishOwnerTreeCycle(ot, rolloutsv1alpha1.OwnerTreeOutcomeSuperseded, metav1.Now())
	clearOwnerTreeProgress(ot)
	ot.Phase = rolloutsv1alpha1.PhaseIdle
	if cc.recorder != nil {
		cc.recorder.Eventf(cr, "Normal", "RolloutRestarted", "OwnerTree cycle superseded by a newer revision")
	}
	return true
}

func (r *CompositionRolloutReconciler) reconcileOwnerTreeIdle(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	targets []rolloutsv1alpha1.CompositionTarget,
	forest rolloutForest,
	ot *rolloutsv1alpha1.OwnerTreeStatus,
	desired map[string]string,
	pendingRoots []rollout.Candidate,
	groupOf func(rollout.Candidate) string,
	persist statusPersister,
) time.Duration {
	idle := func() time.Duration {
		if c := ot.Cycle; c != nil && c.StartedAt != nil && c.Outcome == "" {
			finishOwnerTreeCycle(ot, rolloutsv1alpha1.OwnerTreeOutcomeSuperseded, metav1.Now())
		}
		clearOwnerTreeProgress(ot)
		ot.Phase = rolloutsv1alpha1.PhaseIdle
		r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, nil, nil)
		r.pruneEmptyOwnerTreeRollouts(cr)
		return periodicRequeue
	}
	if len(pendingRoots) == 0 {
		return idle()
	}
	if !cr.Spec.AutoStartEnabled() && !ownerTreeHasStartTrigger(cr, targets) {
		return idle()
	}
	scoped := r.selectOwnerTreeGroup(cr, ot, forest, pendingRoots, groupOf)
	if len(scoped) == 0 {
		return idle()
	}
	if wait := ownerTreeSettleWait(cr, forest, time.Now()); wait > 0 {
		// Revisions of related compositions are still arriving. Pinning now
		// would leave some trees on a stale revision for a whole cycle.
		r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, nil, nil)
		return min(wait+time.Second, periodicRequeue)
	}
	if err := r.startOwnerTreeCanary(ctx, cc, cr, ot, forest, scoped, desired); err != nil {
		r.pauseOwnerTree(cc, cr, ot, rolloutsv1alpha1.PauseReasonCanarySetEmpty, err.Error())
		r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, nil, nil)
		return periodicRequeue
	}
	r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), nil)
	if !persistBeforePatch(ctx, persist) {
		return persistRetryRequeue
	}
	_ = r.patchRootTrees(ctx, cc, cr, forest, desired, ot.CanarySelected(), rolloutsv1alpha1.DryRunStageCanary, 0)
	return r.timingOwnerTreeRequeue(ot)
}

func (r *CompositionRolloutReconciler) reconcileOwnerTreePromoting(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	targets []rolloutsv1alpha1.CompositionTarget,
	forest rolloutForest,
	ot *rolloutsv1alpha1.OwnerTreeStatus,
	desired map[string]string,
	scopedPending []rollout.Candidate,
	groupOf func(rollout.Candidate) string,
	persist statusPersister,
) time.Duration {
	remaining := pendingRootsAfterCanary(scopedPending, ot)
	wave := ot.EnsureWave()
	if wave.WaveEndsAt != nil && time.Now().Before(wave.WaveEndsAt.Time) {
		r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), refSet(wave.Selected))
		return r.timingOwnerTreeRequeue(ot)
	}
	if len(remaining) == 0 {
		pendingRoots := pendingOwnerTreeRoots(forest, desired)
		nextScoped := r.selectOwnerTreeGroup(cr, ot, forest, pendingRoots, groupOf)
		if len(nextScoped) > 0 {
			if err := r.startOwnerTreeCanary(ctx, cc, cr, ot, forest, nextScoped, desired); err != nil {
				r.pauseOwnerTree(cc, cr, ot, rolloutsv1alpha1.PauseReasonCanarySetEmpty, err.Error())
				r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, nil, nil)
				return periodicRequeue
			}
			r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), nil)
			if !persistBeforePatch(ctx, persist) {
				return persistRetryRequeue
			}
			_ = r.patchRootTrees(ctx, cc, cr, forest, desired, ot.CanarySelected(), rolloutsv1alpha1.DryRunStageCanary, 0)
			return r.timingOwnerTreeRequeue(ot)
		}
		r.completeOwnerTree(cc, cr, ot)
		r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, nil, nil)
		r.pruneEmptyOwnerTreeRollouts(cr)
		return periodicRequeue
	}
	batch := rollout.ComputeBatchSize(len(remaining), cr.Spec.Waves.BatchSize)
	next := rollout.SelectNextWave(remaining, batch)
	waveRefs := candidatesToRefs(next)
	prevWave := wave.DeepCopy()
	wave.Current++
	if wave.Total == 0 {
		wave.Total = r.waveTotal(len(remaining), cr.Spec.Waves.BatchSize)
	}
	wave.Selected = waveRefs
	now := metav1.Now()
	end := metav1.NewTime(now.Add(cr.Spec.Waves.WaveSoak.Duration))
	wave.WaveEndsAt = &end
	r.mirrorOwnerTreeToCompositions(cr, targets, forest, desired, ownerTreeCanaryRootSet(ot), refSet(waveRefs))
	if !persistBeforePatch(ctx, persist) {
		// Nothing was patched. Drop the wave so the next reconcile selects it again.
		*wave = *prevWave
		return persistRetryRequeue
	}
	_ = r.patchRootTrees(ctx, cc, cr, forest, desired, waveRefs, rolloutsv1alpha1.DryRunStageWave, wave.Current)
	if cc.recorder != nil {
		msg := fmt.Sprintf("ownerTree wave %d (%d root trees)", wave.Current, len(next))
		if currentGroup(ot) != "" {
			msg = fmt.Sprintf("ownerTree wave %d for group %s (%d root trees)", wave.Current, currentGroup(ot), len(next))
		}
		cc.recorder.Eventf(cr, "Normal", "WaveStarted", "%s", msg)
	}
	return r.timingOwnerTreeRequeue(ot)
}

// statusPersister writes the in-memory status to the API server. The OwnerTree
// coordinator calls it after choosing what to roll out and before it patches
// any XR, so the pinned selection is durable before it takes effect.
type statusPersister func(ctx context.Context) error

// persistRetryRequeue is the short retry after a failed pre-patch status write.
const persistRetryRequeue = 5 * time.Second

// persistBeforePatch reports whether the selection is durable and XR patches
// may go out. A nil persister (unit tests) always allows them.
func persistBeforePatch(ctx context.Context, persist statusPersister) bool {
	if persist == nil {
		return true
	}
	if err := persist(ctx); err != nil {
		log.FromContext(ctx).Error(err, "persist ownerTree selection before patching; will retry")
		return false
	}
	return true
}

// ownerTreeSettleWait returns how long to hold off starting a cycle: the
// remainder of spec.settleWindow since the newest governed CompositionRevision
// was published. Zero means the revisions have settled (or the wait is off).
func ownerTreeSettleWait(cr *rolloutsv1alpha1.CompositionRollout, forest rolloutForest, now time.Time) time.Duration {
	window := cr.Spec.SettleWindowDuration()
	if window <= 0 {
		return 0
	}
	var newest time.Time
	for _, latest := range forest.latestByComposition {
		if latest.publishedAt.After(newest) {
			newest = latest.publishedAt
		}
	}
	if newest.IsZero() {
		return 0
	}
	if wait := window - now.Sub(newest); wait > 0 {
		return wait
	}
	return 0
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
				finishOwnerTreeCycle(ot, rolloutsv1alpha1.OwnerTreeOutcomeAborted, metav1.Now())
				clearOwnerTreeProgress(ot)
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

func ownerTreeRootGroupOf(forest rolloutForest) func(rollout.Candidate) string {
	return func(c rollout.Candidate) string {
		if n, ok := forest.forest.Node(c.UID); ok && n.APIGroup != "" {
			return n.APIGroup
		}
		if n, ok := forest.forest.FindByRef(c.Namespace, c.Name); ok {
			return n.APIGroup
		}
		return ""
	}
}

func ownerTreeGroupOrder(cr *rolloutsv1alpha1.CompositionRollout) []rolloutsv1alpha1.OwnerTreeGroupOrder {
	if cr.Spec.OwnerTree == nil {
		return nil
	}
	return cr.Spec.OwnerTree.GroupOrder
}

func ownerTreeGroupPhases(
	cr *rolloutsv1alpha1.CompositionRollout,
	forest rolloutForest,
	groupOf func(rollout.Candidate) string,
) []rollout.GroupPhase {
	order := ownerTreeGroupOrder(cr)
	if len(order) == 0 {
		return nil
	}
	return rollout.BuildOwnerTreeGroupPhases(order, rollout.ConcreteRootGroups(forest.forest.Roots(), groupOf))
}

// selectOwnerTreeGroup sets status.currentGroup to the first phase with
// pending roots and returns those roots. With no groupOrder, returns all pending.
func (r *CompositionRolloutReconciler) selectOwnerTreeGroup(
	cr *rolloutsv1alpha1.CompositionRollout,
	ot *rolloutsv1alpha1.OwnerTreeStatus,
	forest rolloutForest,
	pending []rollout.Candidate,
	groupOf func(rollout.Candidate) string,
) []rollout.Candidate {
	phases := ownerTreeGroupPhases(cr, forest, groupOf)
	if len(phases) == 0 {
		setCurrentGroup(ot, "")
		return pending
	}
	phase, _, ok := rollout.FirstGroupPhaseWithPending(phases, pending, groupOf)
	if !ok {
		setCurrentGroup(ot, "")
		return nil
	}
	setCurrentGroup(ot, phase.Name)
	_ = r
	return rollout.FilterCandidatesByGroup(pending, groupOf, phase)
}

// ownerTreeScopedPending returns pending roots for the active groupOrder phase.
func ownerTreeScopedPending(
	cr *rolloutsv1alpha1.CompositionRollout,
	ot *rolloutsv1alpha1.OwnerTreeStatus,
	forest rolloutForest,
	pending []rollout.Candidate,
	groupOf func(rollout.Candidate) string,
) []rollout.Candidate {
	phases := ownerTreeGroupPhases(cr, forest, groupOf)
	if len(phases) == 0 {
		return pending
	}
	if currentGroup(ot) != "" {
		for _, phase := range phases {
			if phase.Name != currentGroup(ot) {
				continue
			}
			return rollout.FilterCandidatesByGroup(pending, groupOf, phase)
		}
	}
	phase, _, ok := rollout.FirstGroupPhaseWithPending(phases, pending, groupOf)
	if !ok {
		return nil
	}
	setCurrentGroup(ot, phase.Name)
	return rollout.FilterCandidatesByGroup(pending, groupOf, phase)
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
	if ownerTreeCycleIdle(ot) {
		beginOwnerTreeCycle(cr, ot, forest, now)
	}
	ot.Phase = rolloutsv1alpha1.PhaseCanarying
	ot.PauseReason = nil
	ot.PhaseBeforePause = ""
	ot.SoakEndsAt = nil
	ot.Wave = nil
	ot.Canary = &rolloutsv1alpha1.CanaryStatus{Selected: candidatesToRefs(selected)}

	// Pin patch targets to the latest revision for every composition in the forest.
	for comp, latest := range forest.latestByComposition {
		if latest.name != "" {
			forest.revisionByComposition[comp] = latest.name
			desired[comp] = latest.name
		}
	}

	if cc.recorder != nil {
		msg := fmt.Sprintf("ownerTree selected %d canary root trees", len(selected))
		if currentGroup(ot) != "" {
			msg = fmt.Sprintf("ownerTree selected %d canary root trees for group %s", len(selected), currentGroup(ot))
		}
		cc.recorder.Eventf(cr, "Normal", "CanarySelected", "%s", msg)
	}
	log.FromContext(ctx).Info("ownerTree canary selected",
		"roots", len(selected),
		"pendingRoots", len(pendingRoots),
		"currentGroup", currentGroup(ot),
		"selected", refsLog(ot.CanarySelected()),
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
	return refSet(ot.CanarySelected())
}

func (r *CompositionRolloutReconciler) pruneEmptyOwnerTreeRollouts(cr *rolloutsv1alpha1.CompositionRollout) {
	kept := cr.Status.Rollouts[:0]
	for i := range cr.Status.Rollouts {
		st := cr.Status.Rollouts[i]
		if st.Role == rolloutsv1alpha1.CompositionRoleEmpty && st.TotalXRs == 0 && st.Phase == rolloutsv1alpha1.PhaseIdle {
			continue
		}
		kept = append(kept, st)
	}
	cr.Status.Rollouts = kept
	_ = r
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

func (r *CompositionRolloutReconciler) enterOwnerTreePromoting(
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	ot *rolloutsv1alpha1.OwnerTreeStatus,
	remaining []rollout.Candidate,
) {
	ot.Phase = rolloutsv1alpha1.PhasePromoting
	ot.Wave = &rolloutsv1alpha1.WaveStatus{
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
	finishOwnerTreeCycle(ot, rolloutsv1alpha1.OwnerTreeOutcomeSucceeded, now)
	if wave := ot.Wave; wave != nil {
		wave.Total = wave.Current
	}
	if cc.recorder != nil {
		cc.recorder.Eventf(cr, "Normal", "RolloutCompleted", "OwnerTree rollout completed")
	}
	ot.Phase = rolloutsv1alpha1.PhaseIdle
	clearOwnerTreeProgress(ot)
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
	_ = desired
	ot := cr.Status.OwnerTree
	if ot == nil {
		return
	}
	active := phaseTracksTargetRevision(ot.Phase) || ot.Phase == rolloutsv1alpha1.PhasePaused

	for i := range targets {
		name := targets[i].Name
		st := findCompositionState(&cr.Status, name)
		managed := forest.managedByComposition[name]
		roots := forest.forest.RootsForComposition(name)
		st.Role = compositionRoleFor(len(managed), len(roots))

		if !active {
			st.Phase = rolloutsv1alpha1.PhaseIdle
			clearCompositionProgress(st)
			if ot.Cycle != nil && ot.Cycle.CompletedAt != nil {
				st.CompletedAt = ot.Cycle.CompletedAt
			}
			continue
		}

		mirrorActiveComposition(st, ot, forest.latestByComposition[name], roots, canaryRoots, waveRoots)
	}
}

func compositionRoleFor(managedCount, rootCount int) rolloutsv1alpha1.CompositionRole {
	switch {
	case managedCount == 0:
		return rolloutsv1alpha1.CompositionRoleEmpty
	case rootCount == 0:
		return rolloutsv1alpha1.CompositionRoleDependent
	default:
		return rolloutsv1alpha1.CompositionRoleRoot
	}
}

func mirrorActiveComposition(
	st *rolloutsv1alpha1.CompositionRolloutState,
	ot *rolloutsv1alpha1.OwnerTreeStatus,
	latest revisionRecord,
	roots []rollout.Candidate,
	canaryRoots, waveRoots map[string]struct{},
) {
	if latest.name != "" {
		st.TargetRevision = rolloutsv1alpha1.RevisionInfo{Name: latest.name, Revision: latest.revision}
		if st.StartedAt == nil && ot.Cycle != nil && ot.Cycle.StartedAt != nil {
			st.StartedAt = ot.Cycle.StartedAt
		}
	}

	st.Phase = ot.Phase
	st.SoakEndsAt = nil
	st.Canary = nil
	st.Wave = nil
	st.PauseReason = nil
	st.PhaseBeforePause = ""

	switch st.Role {
	case rolloutsv1alpha1.CompositionRoleEmpty:
		if ot.Phase != rolloutsv1alpha1.PhasePaused {
			st.Phase = rolloutsv1alpha1.PhaseIdle
		}
	case rolloutsv1alpha1.CompositionRoleDependent:
		if ot.Phase == rolloutsv1alpha1.PhasePaused && ot.PauseReason != nil {
			st.PauseReason = ot.PauseReason
			st.PhaseBeforePause = ot.PhaseBeforePause
		}
	case rolloutsv1alpha1.CompositionRoleRoot:
		mirrorRootCanaryAndWave(st, ot, roots, canaryRoots, waveRoots)
	default:
		_ = impossibleCompositionRole(st.Role)
	}
}

func mirrorRootCanaryAndWave(
	st *rolloutsv1alpha1.CompositionRolloutState,
	ot *rolloutsv1alpha1.OwnerTreeStatus,
	roots []rollout.Candidate,
	canaryRoots, waveRoots map[string]struct{},
) {
	var selected []rolloutsv1alpha1.XRRef
	for _, root := range roots {
		key := rolloutsv1alpha1.XRKey(root.Namespace, root.Name)
		if _, ok := canaryRoots[key]; ok {
			selected = append(selected, rolloutsv1alpha1.XRRef{Namespace: root.Namespace, Name: root.Name})
		}
	}
	if len(selected) > 0 {
		st.Canary = &rolloutsv1alpha1.CanaryStatus{Selected: selected}
		if ot.Canary != nil {
			st.Canary.Healthy = ot.Canary.Healthy
			st.Canary.Unhealthy = ot.Canary.Unhealthy
		}
	}
	if ot.Phase == rolloutsv1alpha1.PhaseSoaking {
		st.SoakEndsAt = ot.SoakEndsAt
	}
	if ot.Phase == rolloutsv1alpha1.PhasePromoting && ot.Wave != nil {
		st.Wave = &rolloutsv1alpha1.WaveStatus{
			Current:    ot.Wave.Current,
			Total:      ot.Wave.Total,
			Selected:   filterRefsForRoots(ot.Wave.Selected, roots, waveRoots),
			WaveEndsAt: ot.Wave.WaveEndsAt,
		}
	}
	if ot.PauseReason != nil {
		st.PauseReason = ot.PauseReason
		st.PhaseBeforePause = ot.PhaseBeforePause
	}
}

func filterRefsForRoots(
	refs []rolloutsv1alpha1.XRRef,
	roots []rollout.Candidate,
	waveRoots map[string]struct{},
) []rolloutsv1alpha1.XRRef {
	out := make([]rolloutsv1alpha1.XRRef, 0, len(refs))
	for _, ref := range refs {
		key := rolloutsv1alpha1.XRKey(ref.Namespace, ref.Name)
		if len(waveRoots) > 0 {
			if _, ok := waveRoots[key]; ok {
				out = append(out, ref)
			}
			continue
		}
		for _, root := range roots {
			if root.Namespace == ref.Namespace && root.Name == ref.Name {
				out = append(out, ref)
				break
			}
		}
	}
	return out
}

type neverCompositionRole struct{}

//nolint:unparam // the result exists only to force exhaustive switch handling
func impossibleCompositionRole(role rolloutsv1alpha1.CompositionRole) neverCompositionRole {
	switch role {
	case rolloutsv1alpha1.CompositionRoleRoot,
		rolloutsv1alpha1.CompositionRoleDependent,
		rolloutsv1alpha1.CompositionRoleEmpty,
		"":
	default:
		var n neverCompositionRole
		return n
	}
	var n neverCompositionRole
	return n
}

func (r *CompositionRolloutReconciler) timingOwnerTreeRequeue(ot *rolloutsv1alpha1.OwnerTreeStatus) time.Duration {
	now := time.Now()
	switch ot.Phase {
	case rolloutsv1alpha1.PhaseSoaking:
		if ot.SoakEndsAt != nil && ot.SoakEndsAt.After(now) {
			return time.Until(ot.SoakEndsAt.Time)
		}
	case rolloutsv1alpha1.PhasePromoting:
		if ot.Wave != nil && ot.Wave.WaveEndsAt != nil && ot.Wave.WaveEndsAt.After(now) {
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
