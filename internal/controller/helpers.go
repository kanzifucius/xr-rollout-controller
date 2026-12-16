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
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/rollout"
	"github.com/kanzifucius/xr-rollout-controller/internal/xp"
)

func (r *CompositionRolloutReconciler) listRolloutsForComposition(ctx context.Context, cc clusterClients, compName, group string) ([]rolloutsv1alpha1.CompositionRollout, error) {
	var all rolloutsv1alpha1.CompositionRolloutList
	if err := cc.client.List(ctx, &all); err != nil {
		return nil, err
	}
	if group == "" {
		for i := range all.Items {
			if len(all.Items[i].Spec.APIGroups) > 0 {
				if cc.dynamic != nil {
					comp, err := cc.dynamic.Resource(compositionGVR).Get(ctx, compName, metav1.GetOptions{})
					if err == nil {
						if ref, ok := compositionRefFromUnstructured(comp); ok {
							group = ref.group
						}
					}
				}
				break
			}
		}
	}
	out := make([]rolloutsv1alpha1.CompositionRollout, 0, len(all.Items))
	for i := range all.Items {
		if claimsComposition(&all.Items[i], compName, group) {
			out = append(out, all.Items[i])
		}
	}
	return out, nil
}

func canaryKeySet(selected []rolloutsv1alpha1.XRRef) map[string]struct{} {
	set := make(map[string]struct{}, len(selected))
	for i := range selected {
		ref := selected[i]
		set[rolloutsv1alpha1.XRKey(ref.Namespace, ref.Name)] = struct{}{}
	}
	return set
}

func indexXRsByKey(items []unstructured.Unstructured) map[string]*unstructured.Unstructured {
	idx := make(map[string]*unstructured.Unstructured, len(items))
	for i := range items {
		u := &items[i]
		idx[rolloutsv1alpha1.XRKey(u.GetNamespace(), u.GetName())] = u
	}
	return idx
}

func activeRevision(state *rolloutsv1alpha1.CompositionRolloutState, latestName string) string {
	if state.TargetRevision.Name != "" && (phaseTracksTargetRevision(state.Phase) || state.Phase == rolloutsv1alpha1.PhasePaused) {
		return state.TargetRevision.Name
	}
	return latestName
}

func (r *CompositionRolloutReconciler) patchXRRevision(ctx context.Context, cc clusterClients, u *unstructured.Unstructured, revName string) error {
	// Apply only the revision name. A full-object apply would claim every other field.
	patchBase := &unstructured.Unstructured{}
	patchBase.SetGroupVersionKind(u.GroupVersionKind())
	patchBase.SetNamespace(u.GetNamespace())
	patchBase.SetName(u.GetName())
	xp.SetCompositionRevisionRef(patchBase, revName)
	// Force is safe: the apply configuration holds only the revision ref, so it
	// can take that one field from other managers and nothing else.
	return cc.client.Patch(ctx, patchBase, client.Apply, client.FieldOwner(r.FieldManager), client.ForceOwnership)
}

func (r *CompositionRolloutReconciler) evaluateCanaryPatchState(
	_ context.Context,
	cr *rolloutsv1alpha1.CompositionRollout,
	_ rolloutsv1alpha1.CompositionTarget,
	state *rolloutsv1alpha1.CompositionRolloutState,
	managed []unstructured.Unstructured,
	targetRev string,
) (allPatched bool, failed bool) {
	if len(state.Canary.Selected) == 0 {
		return false, false
	}
	canarySet := canaryKeySet(state.Canary.Selected)

	var patched, healthy, unhealthy int32
	for i := range managed {
		u := &managed[i]
		key := rolloutsv1alpha1.XRKey(u.GetNamespace(), u.GetName())
		if _, ok := canarySet[key]; !ok {
			continue
		}
		patchedNow := xp.GetCompositionRevisionRef(u) == targetRev
		if !patchedNow && cr.Spec.DryRunEnabled() && rollout.IsSimulated(state.Simulation(), u.GetNamespace(), u.GetName(), targetRev) {
			patchedNow = true
		}
		if patchedNow {
			patched++
		}
		ok, _, _ := xp.IsReadyAndSynced(u)
		if ok {
			healthy++
		} else {
			unhealthy++
		}
	}
	state.Canary.Healthy = healthy
	state.Canary.Unhealthy = unhealthy

	allPatched = int(patched) == len(state.Canary.Selected)
	if state.Phase == rolloutsv1alpha1.PhaseCanarying && unhealthy > cr.Spec.Soak.MaxUnhealthy {
		failed = true
	}

	if state.StartedAt != nil {
		timeout := 30 * time.Minute
		if cr.Spec.Soak.StabilisationTimeout != nil {
			timeout = cr.Spec.Soak.StabilisationTimeout.Duration
		}
		if !allPatched && time.Since(state.StartedAt.Time) > timeout {
			failed = true
		}
	}
	return allPatched, failed
}

func healthItemForXR(u *unstructured.Unstructured) rollout.HealthItem {
	_, ready, synced := xp.IsReadyAndSynced(u)
	item := rollout.HealthItem{}
	if ready != nil {
		item.ReadyTrue = ready.Status == metav1.ConditionTrue
		item.ReadySince = ready.LastTransitionTime.Time
	}
	if synced != nil {
		item.SyncedTrue = synced.Status == metav1.ConditionTrue
		item.SyncedSince = synced.LastTransitionTime.Time
	}
	return item
}

func (r *CompositionRolloutReconciler) evaluateHealth(
	state *rolloutsv1alpha1.CompositionRolloutState,
	cr *rolloutsv1alpha1.CompositionRollout,
	managed []unstructured.Unstructured,
	targetRev string,
) (soakPassed, soakFailed, waveFailed, wavesComplete bool) {
	now := time.Now()
	canarySet := canaryKeySet(state.Canary.Selected)

	items := make([]rollout.HealthItem, 0, len(canarySet))
	for i := range managed {
		u := &managed[i]
		key := rolloutsv1alpha1.XRKey(u.GetNamespace(), u.GetName())
		if _, ok := canarySet[key]; !ok {
			continue
		}
		items = append(items, healthItemForXR(u))
	}

	if state.SoakEndsAt != nil && state.Phase == rolloutsv1alpha1.PhaseSoaking {
		soakStart := state.SoakEndsAt.Time.Add(-cr.Spec.Soak.Duration.Duration)
		healthy, unhealthy, failed := rollout.EvaluateSoak(items, soakStart, cr.Spec.Soak.MaxUnhealthy)
		state.Canary.Healthy = healthy
		state.Canary.Unhealthy = unhealthy
		soakFailed = failed
		if !now.Before(state.SoakEndsAt.Time) && !failed {
			// Require canaries (within MaxUnhealthy tolerance) to have remained
			// stable for the soak window; a mid-soak flap leaves healthy < required.
			if len(items) > 0 && int32(len(items))-healthy <= cr.Spec.Soak.MaxUnhealthy {
				soakPassed = true
			} else if len(items) > 0 {
				soakFailed = true
			}
		}
	}

	if state.Phase == rolloutsv1alpha1.PhasePromoting {
		waveItems := make([]rollout.HealthItem, 0, len(managed))
		for i := range managed {
			u := &managed[i]
			updatedNow := xp.GetCompositionRevisionRef(u) == targetRev
			if !updatedNow && cr.Spec.DryRunEnabled() && rollout.IsSimulated(state.Simulation(), u.GetNamespace(), u.GetName(), targetRev) {
				updatedNow = true
			}
			if !updatedNow {
				continue
			}
			waveItems = append(waveItems, healthItemForXR(u))
		}
		// The original wave estimate is not a completion gate: the live
		// remainder may have shrunk, or every XR may have been a canary.
		allUpdated := len(waveItems) > 0 && len(waveItems) == len(managed)
		if end := state.Wave.WaveEndsAt; end != nil {
			start := end.Time.Add(-cr.Spec.Waves.WaveSoak.Duration)
			healthy, _, failed := rollout.EvaluateSoak(waveItems, start, cr.Spec.Waves.MaxUnhealthy)
			elapsed := !now.Before(end.Time)
			waveFailed = failed || (elapsed && int32(len(waveItems))-healthy > cr.Spec.Waves.MaxUnhealthy)
			wavesComplete = allUpdated && elapsed && !waveFailed
		} else if allUpdated {
			// No wave started. Recheck live health after the approval gate.
			waveFailed = int32(len(managed))-state.HealthyXRs > cr.Spec.Waves.MaxUnhealthy
			wavesComplete = !waveFailed
		}
	}
	return soakPassed, soakFailed, waveFailed, wavesComplete
}

func phaseTracksTargetRevision(phase rolloutsv1alpha1.RolloutPhase) bool {
	switch phase {
	case rolloutsv1alpha1.PhaseCanarying,
		rolloutsv1alpha1.PhaseSoaking,
		rolloutsv1alpha1.PhaseAwaitingApproval,
		rolloutsv1alpha1.PhasePromoting:
		return true
	case rolloutsv1alpha1.PhaseIdle,
		rolloutsv1alpha1.PhasePaused,
		rolloutsv1alpha1.PhaseCompleted,
		rolloutsv1alpha1.PhaseAborted:
		return false
	default:
		_ = impossiblePhase(phase)
		return false
	}
}

func (r *CompositionRolloutReconciler) timingRequeue(state *rolloutsv1alpha1.CompositionRolloutState) time.Duration {
	now := time.Now()
	switch state.Phase {
	case rolloutsv1alpha1.PhaseSoaking:
		if state.SoakEndsAt != nil && state.SoakEndsAt.After(now) {
			return time.Until(state.SoakEndsAt.Time)
		}
	case rolloutsv1alpha1.PhasePromoting:
		if state.Wave.WaveEndsAt != nil && state.Wave.WaveEndsAt.After(now) {
			return time.Until(state.Wave.WaveEndsAt.Time)
		}
	case rolloutsv1alpha1.PhaseIdle,
		rolloutsv1alpha1.PhaseCanarying,
		rolloutsv1alpha1.PhaseAwaitingApproval,
		rolloutsv1alpha1.PhasePaused,
		rolloutsv1alpha1.PhaseCompleted,
		rolloutsv1alpha1.PhaseAborted:
	default:
		_ = impossiblePhase(state.Phase)
	}
	return periodicRequeue
}

func findCompositionState(status *rolloutsv1alpha1.CompositionRolloutStatus, name string) *rolloutsv1alpha1.CompositionRolloutState {
	for i := range status.Rollouts {
		if status.Rollouts[i].Composition == name {
			return &status.Rollouts[i]
		}
	}
	st := rolloutsv1alpha1.CompositionRolloutState{
		Composition:          name,
		Phase:                rolloutsv1alpha1.PhaseIdle,
		AcknowledgedTriggers: status.RetiredTriggers[name],
	}
	delete(status.RetiredTriggers, name)
	status.Rollouts = append(status.Rollouts, st)
	return &status.Rollouts[len(status.Rollouts)-1]
}

func overlapMessage(self *rolloutsv1alpha1.CompositionRollout, others []rolloutsv1alpha1.CompositionRollout, cluster string) string {
	selfNames := claimedCompositionNames(self)
	for i := range others {
		other := &others[i]
		if other.Name == self.Name {
			continue
		}
		if cluster != "" && other.Spec.Cluster != cluster {
			continue
		}
		if name, ok := nameSetsOverlap(selfNames, claimedCompositionNames(other)); ok {
			return "composition " + name + " is claimed by another CompositionRollout"
		}
	}
	return ""
}

func claimedCompositionNames(cr *rolloutsv1alpha1.CompositionRollout) []string {
	if len(cr.Status.GovernedCompositions) > 0 {
		return cr.Status.GovernedCompositions
	}
	return governedNames(cr.Spec.Compositions)
}

func nameSetsOverlap(a, b []string) (string, bool) {
	set := map[string]struct{}{}
	for _, name := range a {
		set[name] = struct{}{}
	}
	for _, name := range b {
		if _, ok := set[name]; ok {
			return name, true
		}
	}
	return "", false
}
