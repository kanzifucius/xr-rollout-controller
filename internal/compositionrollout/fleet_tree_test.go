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
