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
type fleetSnapshot struct {
	managed       []unstructured.Unstructured
	byKey         xrIndex
	pendingWave   []rollout.Candidate
	canaryItems   []rollout.HealthItem
	patchedCanary int
	waveItems     []rollout.HealthItem
}

func observeFleet(
	managed []unstructured.Unstructured, state *rolloutsv1alpha1.CompositionRolloutState, revision string, dryRun bool,
) fleetSnapshot {
	f := fleetSnapshot{managed: managed, byKey: make(xrIndex, len(managed))}
	canaries := make(map[string]bool, len(state.Canary.Selected))
	for _, ref := range state.Canary.Selected {
		canaries[rolloutsv1alpha1.XRKey(ref.Namespace, ref.Name)] = true
	}
	var simulated map[string]bool
	if dryRun {
		simulated = make(map[string]bool, len(state.Simulation()))
		for _, update := range state.Simulation() {
			if update.Revision == revision {
				simulated[rolloutsv1alpha1.XRKey(update.Namespace, update.Name)] = true
			}
		}
	}

	state.HealthyXRs, state.UpdatedXRs = 0, 0
	state.Canary.Healthy, state.Canary.Unhealthy = 0, 0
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
				state.Canary.Healthy++
			} else {
				state.Canary.Unhealthy++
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
func (f fleetSnapshot) evaluateHealth(in *rollout.Input, state *rolloutsv1alpha1.CompositionRolloutState, spec *rolloutsv1alpha1.CompositionRolloutSpec) {
	now := time.Now()
	if n := len(state.Canary.Selected); n > 0 {
		in.CanaryAllPatched = f.patchedCanary == n
		in.CanaryFailed = state.Phase == rolloutsv1alpha1.PhaseCanarying && state.Canary.Unhealthy > spec.Soak.MaxUnhealthy
		if !in.CanaryAllPatched && state.StartedAt != nil {
			timeout := 30 * time.Minute
			if spec.Soak.StabilisationTimeout != nil {
				timeout = spec.Soak.StabilisationTimeout.Duration
			}
			in.CanaryFailed = in.CanaryFailed || now.Sub(state.StartedAt.Time) > timeout
		}
	}
	if end := state.SoakEndsAt; state.Phase == rolloutsv1alpha1.PhaseSoaking && end != nil && len(f.canaryItems) > 0 {
		start := end.Time.Add(-spec.Soak.Duration.Duration)
		state.Canary.Healthy, state.Canary.Unhealthy, in.SoakFailed = rollout.EvaluateSoak(f.canaryItems, start, spec.Soak.MaxUnhealthy)
		if !now.Before(end.Time) {
			in.SoakFailed = int32(len(f.canaryItems))-state.Canary.Healthy > spec.Soak.MaxUnhealthy
			in.SoakPassed = !in.SoakFailed
		}
	}
	if state.Phase != rolloutsv1alpha1.PhasePromoting {
		return
	}
	// The original wave estimate is not a completion gate: the live
	// remainder may have shrunk, or every XR may have been a canary.
	allUpdated := len(f.waveItems) > 0 && len(f.waveItems) == len(f.managed)
	if end := state.Wave.WaveEndsAt; end != nil {
		start := end.Time.Add(-spec.Waves.WaveSoak.Duration)
		healthy, _, failed := rollout.EvaluateSoak(f.waveItems, start, spec.Waves.MaxUnhealthy)
		elapsed := !now.Before(end.Time)
		in.WaveFailed = failed || (elapsed && int32(len(f.waveItems))-healthy > spec.Waves.MaxUnhealthy)
		in.WavesComplete = allUpdated && elapsed && !in.WaveFailed
	} else if allUpdated {
		// No wave started. Recheck live health after the approval gate.
		in.WaveFailed = int32(len(f.managed))-state.HealthyXRs > spec.Waves.MaxUnhealthy
		in.WavesComplete = !in.WaveFailed
	}
}
