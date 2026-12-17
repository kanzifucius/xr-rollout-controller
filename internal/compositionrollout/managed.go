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
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/rollout"
	"github.com/kanzifucius/xr-rollout-controller/internal/xp"
)

type xrIndex map[string]*unstructured.Unstructured

// One observation feeds counts, canary shrink, health and patch selection.
// Only progress uses simulated updates; status counts are always live.
type managedSnapshot struct {
	managed       []unstructured.Unstructured
	byKey         xrIndex
	pendingWave   []rollout.Candidate
	canaryItems   []rollout.HealthItem
	patchedCanary int
	waveItems     []rollout.HealthItem
	// progressUpdated counts managed XRs that are on the target live or via
	// dry-run simulation. Status UpdatedXRs stays live-only.
	progressUpdated int
	// ownerTree is true only when observation used the OwnerTree path.
	ownerTree bool
}

func observeManaged(
	managed []unstructured.Unstructured,
	state *rolloutsv1alpha1.CompositionRolloutState,
	revision string,
	dryRun bool,
) managedSnapshot {
	return observeManagedOrdered(managed, state, revision, dryRun, rolloutsv1alpha1.OrderingFlat, rolloutForest{}, "")
}

func observeManagedOrdered(
	managed []unstructured.Unstructured,
	state *rolloutsv1alpha1.CompositionRolloutState,
	revision string,
	dryRun bool,
	ordering rolloutsv1alpha1.Ordering,
	rf rolloutForest,
	composition string,
) managedSnapshot {
	if ordering != rolloutsv1alpha1.OrderingOwnerTree {
		return observeManagedFlat(managed, state, revision, dryRun)
	}
	if len(managed) > 0 {
		inForest := false
		for i := range managed {
			if _, ok := rf.forest.FindByRef(managed[i].GetNamespace(), managed[i].GetName()); ok {
				inForest = true
				break
			}
		}
		if !inForest {
			return observeManagedFlat(managed, state, revision, dryRun)
		}
	}
	f := observeManagedOwnerTree(managed, state, revision, dryRun, rf, composition)
	f.ownerTree = true
	return f
}

func observeManagedFlat(
	managed []unstructured.Unstructured, state *rolloutsv1alpha1.CompositionRolloutState, revision string, dryRun bool,
) managedSnapshot {
	f := managedSnapshot{managed: managed, byKey: make(xrIndex, len(managed))}
	canary := state.EnsureCanary()
	canaries := make(map[string]bool, len(canary.Selected))
	for _, ref := range canary.Selected {
		canaries[rolloutsv1alpha1.XRKey(ref.Namespace, ref.Name)] = true
	}
	simulated := simulatedKeys(state, revision, dryRun)

	state.HealthyXRs, state.UpdatedXRs = 0, 0
	canary.Healthy, canary.Unhealthy = 0, 0
	for i := range managed {
		u := &managed[i]
		key := rolloutsv1alpha1.XRKey(u.GetNamespace(), u.GetName())
		f.byKey[key] = u
		item := healthItemForXR(u)
		healthy := item.ReadyTrue && item.SyncedTrue
		if healthy {
			state.HealthyXRs++
		}
		live := xp.GetCompositionRevisionRef(u) == revision
		if live {
			state.UpdatedXRs++
		}
		updated := live || simulated[key]
		if canaries[key] {
			if updated {
				f.patchedCanary++
			}
			if healthy {
				canary.Healthy++
			} else {
				canary.Unhealthy++
			}
			if state.Phase == rolloutsv1alpha1.PhaseSoaking {
				f.canaryItems = append(f.canaryItems, item)
			}
		} else if !updated {
			f.pendingWave = append(f.pendingWave, rollout.Candidate{Namespace: u.GetNamespace(), Name: u.GetName()})
		}
		if updated && state.Phase == rolloutsv1alpha1.PhasePromoting {
			f.waveItems = append(f.waveItems, item)
		}
	}
	return f
}

func observeManagedOwnerTree(
	managed []unstructured.Unstructured,
	state *rolloutsv1alpha1.CompositionRolloutState,
	revision string,
	dryRun bool,
	rf rolloutForest,
	composition string,
) managedSnapshot {
	f := managedSnapshot{managed: managed, byKey: make(xrIndex, len(managed))}
	canary := state.EnsureCanary()
	simulated := simulatedKeys(state, revision, dryRun)
	updatedKeys := make(map[string]bool, len(managed))

	state.HealthyXRs, state.UpdatedXRs = 0, 0
	canary.Healthy, canary.Unhealthy = 0, 0
	for i := range managed {
		u := &managed[i]
		key := rolloutsv1alpha1.XRKey(u.GetNamespace(), u.GetName())
		f.byKey[key] = u
		item := healthItemForXR(u)
		if item.ReadyTrue && item.SyncedTrue {
			state.HealthyXRs++
		}
		live := xp.GetCompositionRevisionRef(u) == revision
		if live {
			state.UpdatedXRs++
		}
		progress := live || simulated[key]
		updatedKeys[key] = progress
		if progress {
			f.progressUpdated++
		}
	}

	canaryRoots := resolveCanaryRoots(canary.Selected, f.byKey, rf)
	for _, root := range canaryRoots {
		observeOwnerTreeCanary(&f, state, rf, composition, root, updatedKeys)
	}

	observeOwnerTreeWaves(&f, state, rf, composition, canaryRoots, updatedKeys)
	return f
}

func resolveCanaryRoots(
	selected []rolloutsv1alpha1.XRRef,
	byKey xrIndex,
	rf rolloutForest,
) map[string]rollout.Candidate {
	canaryRoots := make(map[string]rollout.Candidate, len(selected))
	for _, ref := range selected {
		key := rolloutsv1alpha1.XRKey(ref.Namespace, ref.Name)
		node, ok := rf.forest.FindByRef(ref.Namespace, ref.Name)
		if !ok {
			if u := byKey[key]; u != nil {
				canaryRoots[key] = rollout.Candidate{Namespace: ref.Namespace, Name: ref.Name, UID: string(u.GetUID())}
			}
			continue
		}
		canaryRoots[key] = node.Candidate
	}
	return canaryRoots
}

func treeUpdated(members []rollout.Candidate, updatedKeys map[string]bool) bool {
	for _, c := range members {
		if !updatedKeys[rolloutsv1alpha1.XRKey(c.Namespace, c.Name)] {
			return false
		}
	}
	return true
}

func treeHealthItems(members []rollout.Candidate, local, fleet xrIndex) []rollout.HealthItem {
	items := make([]rollout.HealthItem, 0, len(members))
	for _, c := range members {
		ck := rolloutsv1alpha1.XRKey(c.Namespace, c.Name)
		u := local[ck]
		if u == nil {
			u = fleet[ck]
		}
		if u == nil {
			items = append(items, rollout.HealthItem{})
			continue
		}
		items = append(items, healthItemForXR(u))
	}
	return items
}

func sameCompositionTree(rf rolloutForest, root rollout.Candidate, composition string) []rollout.Candidate {
	sameComp := rf.forest.ExpandComposition(root, composition)
	if len(sameComp) == 0 {
		return []rollout.Candidate{{Namespace: root.Namespace, Name: root.Name, UID: root.UID}}
	}
	return sameComp
}

func fullTree(rf rolloutForest, root rollout.Candidate, fallback []rollout.Candidate) []rollout.Candidate {
	full := rf.forest.Expand(root)
	if len(full) == 0 {
		return fallback
	}
	return full
}

func observeOwnerTreeCanary(
	f *managedSnapshot,
	state *rolloutsv1alpha1.CompositionRolloutState,
	rf rolloutForest,
	composition string,
	root rollout.Candidate,
	updatedKeys map[string]bool,
) {
	sameComp := sameCompositionTree(rf, root, composition)
	if treeUpdated(sameComp, updatedKeys) {
		f.patchedCanary++
	}
	agg := rollout.AggregateHealth(treeHealthItems(fullTree(rf, root, sameComp), f.byKey, rf.byKey))
	canary := state.EnsureCanary()
	if agg.ReadyTrue && agg.SyncedTrue {
		canary.Healthy++
	} else {
		canary.Unhealthy++
	}
	if state.Phase == rolloutsv1alpha1.PhaseSoaking {
		f.canaryItems = append(f.canaryItems, agg)
	}
}

func observeOwnerTreeWaves(
	f *managedSnapshot,
	state *rolloutsv1alpha1.CompositionRolloutState,
	rf rolloutForest,
	composition string,
	canaryRoots map[string]rollout.Candidate,
	updatedKeys map[string]bool,
) {
	for _, root := range rf.forest.RootsForComposition(composition) {
		key := rolloutsv1alpha1.XRKey(root.Namespace, root.Name)
		if _, isCanary := canaryRoots[key]; isCanary {
			continue
		}
		sameComp := sameCompositionTree(rf, root, composition)
		if !treeUpdated(sameComp, updatedKeys) {
			f.pendingWave = append(f.pendingWave, root)
			continue
		}
		if state.Phase == rolloutsv1alpha1.PhasePromoting {
			f.waveItems = append(f.waveItems, rollout.AggregateHealth(
				treeHealthItems(fullTree(rf, root, sameComp), f.byKey, rf.byKey),
			))
		}
	}
}

func simulatedKeys(state *rolloutsv1alpha1.CompositionRolloutState, revision string, dryRun bool) map[string]bool {
	if !dryRun {
		return nil
	}
	simulated := make(map[string]bool, len(state.Simulation()))
	for _, update := range state.Simulation() {
		if update.Revision == revision {
			simulated[rolloutsv1alpha1.XRKey(update.Namespace, update.Name)] = true
		}
	}
	return simulated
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

// Evaluate after shrinking the frozen set, so departed members do not
// count against the number of patches required to enter soak.
func (f managedSnapshot) evaluateHealth(in *rollout.Input, state *rolloutsv1alpha1.CompositionRolloutState, spec *rolloutsv1alpha1.CompositionRolloutSpec) {
	now := time.Now()
	canary := state.EnsureCanary()
	if n := len(canary.Selected); n > 0 {
		in.CanaryAllPatched = f.patchedCanary == n
		in.CanaryFailed = state.Phase == rolloutsv1alpha1.PhaseCanarying && canary.Unhealthy > spec.Soak.MaxUnhealthy
		if !in.CanaryAllPatched && state.StartedAt != nil {
			timeout := 30 * time.Minute
			if spec.Soak.StabilisationTimeout != nil {
				timeout = spec.Soak.StabilisationTimeout.Duration
			}
			in.CanaryFailed = in.CanaryFailed || now.Sub(state.StartedAt.Time) > timeout
		}
	} else if f.ownerTree && len(f.managed) > 0 {
		// Dependent-only: parents drive patches; enter soak once the managed set is
		// current (live or simulated under dry-run).
		in.CanaryAllPatched = f.progressUpdated == len(f.managed)
	}
	if end := state.SoakEndsAt; state.Phase == rolloutsv1alpha1.PhaseSoaking && end != nil {
		if len(f.canaryItems) == 0 {
			if !now.Before(end.Time) {
				in.SoakPassed = true
			}
		} else {
			start := end.Time.Add(-spec.Soak.Duration.Duration)
			canary.Healthy, canary.Unhealthy, in.SoakFailed = rollout.EvaluateSoak(f.canaryItems, start, spec.Soak.MaxUnhealthy)
			if !now.Before(end.Time) {
				in.SoakFailed = int32(len(f.canaryItems))-canary.Healthy > spec.Soak.MaxUnhealthy
				in.SoakPassed = !in.SoakFailed
			}
		}
	}
	if state.Phase != rolloutsv1alpha1.PhasePromoting {
		return
	}
	// The original wave estimate is not a completion gate: the live
	// remainder may have shrunk, or every XR may have been a canary.
	allUpdated := len(f.waveItems) > 0 && len(f.waveItems) == len(f.managed)
	if f.ownerTree {
		// Roots drive waveItems; completion is "no pending roots" and every
		// managed XR of this composition is on the target for progress
		// (live or dry-run simulation). status.UpdatedXRs stays live-only.
		allUpdated = len(f.pendingWave) == 0 && f.progressUpdated == len(f.managed)
		if len(f.managed) == 0 {
			allUpdated = true
		}
	}
	wave := state.EnsureWave()
	if end := wave.WaveEndsAt; end != nil {
		start := end.Time.Add(-spec.Waves.WaveSoak.Duration)
		healthy, _, failed := rollout.EvaluateSoak(f.waveItems, start, spec.Waves.MaxUnhealthy)
		elapsed := !now.Before(end.Time)
		unhealthyBudget := int32(len(f.waveItems)) - healthy
		if f.ownerTree && len(f.waveItems) == 0 && allUpdated {
			unhealthyBudget = 0
		}
		in.WaveFailed = failed || (elapsed && unhealthyBudget > spec.Waves.MaxUnhealthy)
		in.WavesComplete = allUpdated && elapsed && !in.WaveFailed
	} else if allUpdated {
		// No wave started. Recheck live health after the approval gate.
		in.WaveFailed = int32(len(f.managed))-state.HealthyXRs > spec.Waves.MaxUnhealthy
		in.WavesComplete = !in.WaveFailed
	}
}
