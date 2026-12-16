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
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/rollout"
	"github.com/kanzifucius/xr-rollout-controller/internal/xp"
)

func TestObserveFleetOwnerTreeSelectsRoots(t *testing.T) {
	t.Parallel()

	root := treeManualXR("root", "uid-root", nil)
	child := treeManualXR("child", "uid-child", []metav1.OwnerReference{{
		UID: types.UID("uid-root"),
	}})
	managed := []unstructured.Unstructured{root, child}
	rf := forestFromManaged(managed, "comp-a")

	state := &rolloutsv1alpha1.CompositionRolloutState{
		Phase: rolloutsv1alpha1.PhaseCanarying,
		Canary: rolloutsv1alpha1.CanaryStatus{
			Selected: []rolloutsv1alpha1.XRRef{{Namespace: "ns", Name: "root"}},
		},
	}
	fleet := observeFleetOrdered(managed, state, "rev-2", false, rolloutsv1alpha1.FleetOrderingOwnerTree, rf, "comp-a")
	if fleet.patchedCanary != 0 {
		t.Fatalf("patchedCanary=%d want 0", fleet.patchedCanary)
	}
	if len(fleet.pendingWave) != 0 {
		t.Fatalf("pendingWave=%v want empty while canarying root covers child", fleet.pendingWave)
	}

	xp.SetCompositionRevisionRef(&managed[0], "rev-2")
	xp.SetCompositionRevisionRef(&managed[1], "rev-2")
	fleet = observeFleetOrdered(managed, state, "rev-2", false, rolloutsv1alpha1.FleetOrderingOwnerTree, rf, "comp-a")
	if fleet.patchedCanary != 1 {
		t.Fatalf("patchedCanary=%d want 1 after tree updated", fleet.patchedCanary)
	}
}

func TestObserveFleetOwnerTreePendingRoots(t *testing.T) {
	t.Parallel()

	a := treeManualXR("a", "uid-a", nil)
	b := treeManualXR("b", "uid-b", nil)
	managed := []unstructured.Unstructured{a, b}
	rf := forestFromManaged(managed, "comp-a")
	state := &rolloutsv1alpha1.CompositionRolloutState{Phase: rolloutsv1alpha1.PhasePromoting}
	fleet := observeFleetOrdered(managed, state, "rev-2", false, rolloutsv1alpha1.FleetOrderingOwnerTree, rf, "comp-a")
	if len(fleet.pendingWave) != 2 {
		t.Fatalf("pendingWave=%d want 2 roots", len(fleet.pendingWave))
	}
}

func TestEvaluateHealthOwnerTreeDryRunCompletesWithoutLiveRefs(t *testing.T) {
	t.Parallel()

	readySince := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	a := treeManualXR("a", "uid-a", nil)
	b := treeManualXR("b", "uid-b", nil)
	setTreeReadySynced(&a, readySince)
	setTreeReadySynced(&b, readySince)
	managed := []unstructured.Unstructured{a, b}
	rf := forestFromManaged(managed, "comp-a")
	waveEnd := metav1.NewTime(time.Now().Add(-time.Second))
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Phase: rolloutsv1alpha1.PhasePromoting,
		Canary: rolloutsv1alpha1.CanaryStatus{
			Selected: []rolloutsv1alpha1.XRRef{{Namespace: "ns", Name: "a"}},
		},
		Wave: rolloutsv1alpha1.WaveStatus{
			WaveEndsAt: &waveEnd,
			Current:    1,
			Total:      1,
		},
		DryRun: &rolloutsv1alpha1.DryRunStatus{
			Active: true,
			WouldUpdate: []rolloutsv1alpha1.DryRunUpdate{
				{Namespace: "ns", Name: "a", Revision: "rev-2", Stage: rolloutsv1alpha1.DryRunStageCanary},
				{Namespace: "ns", Name: "b", Revision: "rev-2", Stage: rolloutsv1alpha1.DryRunStageWave, Wave: 1},
			},
		},
	}
	spec := &rolloutsv1alpha1.CompositionRolloutSpec{
		Waves: rolloutsv1alpha1.WaveSpec{
			WaveSoak:     metav1.Duration{Duration: 2 * time.Second},
			MaxUnhealthy: 0,
		},
	}
	fleet := observeFleetOrdered(managed, state, "rev-2", true, rolloutsv1alpha1.FleetOrderingOwnerTree, rf, "comp-a")
	if state.UpdatedXRs != 0 {
		t.Fatalf("UpdatedXRs=%d want 0 (live counts only)", state.UpdatedXRs)
	}
	if fleet.progressUpdated != 2 {
		t.Fatalf("progressUpdated=%d want 2", fleet.progressUpdated)
	}
	if len(fleet.pendingWave) != 0 {
		t.Fatalf("pendingWave=%v want empty", fleet.pendingWave)
	}
	var in rollout.Input
	fleet.evaluateHealth(&in, state, spec)
	if !in.WavesComplete || in.WaveFailed {
		t.Fatalf("WavesComplete=%v WaveFailed=%v", in.WavesComplete, in.WaveFailed)
	}
}

func TestEvaluateHealthOwnerTreeDependentOnlyUsesSimulation(t *testing.T) {
	t.Parallel()

	child := treeManualXR("child", "uid-child", nil)
	managed := []unstructured.Unstructured{child}
	rf := forestFromManaged(managed, "comp-a")
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Phase:  rolloutsv1alpha1.PhaseCanarying,
		Canary: rolloutsv1alpha1.CanaryStatus{},
		DryRun: &rolloutsv1alpha1.DryRunStatus{
			Active: true,
			WouldUpdate: []rolloutsv1alpha1.DryRunUpdate{
				{Namespace: "ns", Name: "child", Revision: "rev-2", Stage: rolloutsv1alpha1.DryRunStageCanary},
			},
		},
	}
	spec := &rolloutsv1alpha1.CompositionRolloutSpec{}
	fleet := observeFleetOrdered(managed, state, "rev-2", true, rolloutsv1alpha1.FleetOrderingOwnerTree, rf, "comp-a")
	// Dependent-only branch: empty selected with managed members already current
	// via dry-run simulation (parents on other compositions would have logged them).
	state.Canary.Selected = nil
	var in rollout.Input
	fleet.evaluateHealth(&in, state, spec)
	if !in.CanaryAllPatched {
		t.Fatalf("CanaryAllPatched=%v want true via simulated progress", in.CanaryAllPatched)
	}
	if state.UpdatedXRs != 0 {
		t.Fatalf("UpdatedXRs=%d want 0", state.UpdatedXRs)
	}
}

func forestFromManaged(managed []unstructured.Unstructured, composition string) rolloutForest {
	rf := rolloutForest{
		byKey:                 make(map[string]*unstructured.Unstructured, len(managed)),
		compByKey:             make(map[string]string, len(managed)),
		revisionByComposition: map[string]string{composition: "rev-2"},
	}
	nodes := make([]rollout.TreeNode, 0, len(managed))
	for i := range managed {
		rf.stored = append(rf.stored, managed[i])
		u := &rf.stored[len(rf.stored)-1]
		key := rolloutsv1alpha1.XRKey(u.GetNamespace(), u.GetName())
		rf.byKey[key] = u
		rf.compByKey[key] = composition
		var owners []string
		for _, o := range u.GetOwnerReferences() {
			owners = append(owners, string(o.UID))
		}
		nodes = append(nodes, rollout.TreeNode{
			Candidate: rollout.Candidate{
				Namespace: u.GetNamespace(),
				Name:      u.GetName(),
				UID:       string(u.GetUID()),
			},
			Composition: composition,
			OwnerUIDs:   owners,
		})
	}
	rf.forest = rollout.BuildForest(nodes)
	return rf
}

func setTreeReadySynced(u *unstructured.Unstructured, since string) {
	_ = unstructured.SetNestedSlice(u.Object, []interface{}{
		map[string]interface{}{"type": "Ready", "status": "True", "lastTransitionTime": since},
		map[string]interface{}{"type": "Synced", "status": "True", "lastTransitionTime": since},
	}, "status", "conditions")
}

func treeManualXR(name, uid string, owners []metav1.OwnerReference) unstructured.Unstructured {
	u := unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "example.org/v1alpha1",
		"kind":       "XDatabase",
		"metadata": map[string]interface{}{
			"name":      name,
			"namespace": "ns",
			"uid":       uid,
		},
		"spec": map[string]interface{}{
			"crossplane": map[string]interface{}{
				"compositionRef":          map[string]interface{}{"name": "comp-a"},
				"compositionUpdatePolicy": "Manual",
				"compositionRevisionRef":  map[string]interface{}{"name": "rev-1"},
			},
		},
	}}
	if len(owners) > 0 {
		u.SetOwnerReferences(owners)
	}
	return u
}
