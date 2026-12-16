/*
Copyright 2026 Ricardo Pinto.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

    12|Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package compositionrollout

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/rollout"
)

func TestStartCanariesOwnerTreeEmptySelectorPauses(t *testing.T) {
	t.Parallel()

	a := treeManualXR("a", "uid-a", nil)
	b := treeManualXR("b", "uid-b", nil)
	managed := []unstructured.Unstructured{a, b}
	rf := forestFromManaged(managed, "comp-a")
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Phase:          rolloutsv1alpha1.PhaseCanarying,
		TargetRevision: rolloutsv1alpha1.RevisionInfo{Name: "rev-2", Revision: 2},
	}
	fleet := observeFleetOrdered(managed, state, "rev-2", false, rolloutsv1alpha1.FleetOrderingOwnerTree, rf, "comp-a")

	r := &CompositionRolloutReconciler{}
	rec := record.NewFakeRecorder(4)
	cc := clusterClients{recorder: rec, cluster: "local", environment: "dev"}
	cr := &rolloutsv1alpha1.CompositionRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "team"},
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			Ordering: rolloutsv1alpha1.FleetOrderingOwnerTree,
			Canary: rolloutsv1alpha1.CanarySpec{
				Strategy: rolloutsv1alpha1.CanaryStrategyLabelSelector,
				LabelSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"e2e.platform.example.org/canary": "missing"},
				},
			},
		},
	}

	err := r.startCanaries(context.Background(), cc, cr, rolloutsv1alpha1.CompositionTarget{Name: "comp-a"}, state, fleet, rf)
	if err != nil {
		t.Fatalf("startCanaries: %v", err)
	}
	if state.Phase != rolloutsv1alpha1.PhasePaused {
		t.Fatalf("phase=%s want Paused", state.Phase)
	}
	if state.PauseReason == nil || state.PauseReason.Reason != rolloutsv1alpha1.PauseReasonCanarySetEmpty {
		t.Fatalf("pause=%#v want CanarySetEmpty", state.PauseReason)
	}
}

func TestStartCanariesOwnerTreeDependentOnlySkips(t *testing.T) {
	t.Parallel()

	root := treeManualXR("root", "uid-root", nil)
	child := treeManualXR("child", "uid-child", []metav1.OwnerReference{{
		UID: types.UID("uid-root"),
	}})
	// Two compositions share one forest: roots for comp-b are empty while
	// managed XRs for comp-b still exist as dependents of comp-a.
	nodes := []unstructured.Unstructured{root, child}
	rf := forestFromManagedMulti(nodes, map[string]string{
		"ns/root":  "comp-a",
		"ns/child": "comp-b",
	}, map[string]string{"comp-a": "rev-2", "comp-b": "rev-2"})

	managed := []unstructured.Unstructured{child}
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Phase:          rolloutsv1alpha1.PhaseCanarying,
		TargetRevision: rolloutsv1alpha1.RevisionInfo{Name: "rev-2", Revision: 2},
	}
	fleet := observeFleetOrdered(managed, state, "rev-2", false, rolloutsv1alpha1.FleetOrderingOwnerTree, rf, "comp-b")

	r := &CompositionRolloutReconciler{}
	rec := record.NewFakeRecorder(4)
	cc := clusterClients{recorder: rec, cluster: "local", environment: "dev"}
	count := int32(1)
	cr := &rolloutsv1alpha1.CompositionRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "team"},
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			Ordering: rolloutsv1alpha1.FleetOrderingOwnerTree,
			Canary: rolloutsv1alpha1.CanarySpec{
				Strategy: rolloutsv1alpha1.CanaryStrategyCount,
				Count:    &count,
			},
		},
	}

	err := r.startCanaries(context.Background(), cc, cr, rolloutsv1alpha1.CompositionTarget{Name: "comp-b"}, state, fleet, rf)
	if err != nil {
		t.Fatalf("startCanaries: %v", err)
	}
	if state.Phase != rolloutsv1alpha1.PhaseCanarying {
		t.Fatalf("phase=%s want Canarying (dependent-only wait)", state.Phase)
	}
	if state.PauseReason != nil {
		t.Fatalf("pause=%#v want none", state.PauseReason)
	}
	if len(state.Canary.Selected) != 0 {
		t.Fatalf("selected=%#v want empty", state.Canary.Selected)
	}
}

func forestFromManagedMulti(
	managed []unstructured.Unstructured,
	compByKey map[string]string,
	revisions map[string]string,
) rolloutForest {
	rf := rolloutForest{
		byKey:                 make(map[string]*unstructured.Unstructured, len(managed)),
		compByKey:             make(map[string]string, len(managed)),
		revisionByComposition: revisions,
	}
	treeNodes := make([]rollout.TreeNode, 0, len(managed))
	for i := range managed {
		rf.stored = append(rf.stored, managed[i])
		u := &rf.stored[len(rf.stored)-1]
		key := rolloutsv1alpha1.XRKey(u.GetNamespace(), u.GetName())
		rf.byKey[key] = u
		comp := compByKey[key]
		rf.compByKey[key] = comp
		var owners []string
		for _, o := range u.GetOwnerReferences() {
			owners = append(owners, string(o.UID))
		}
		treeNodes = append(treeNodes, rollout.TreeNode{
			Candidate: rollout.Candidate{
				Namespace: u.GetNamespace(),
				Name:      u.GetName(),
				UID:       string(u.GetUID()),
			},
			Composition: comp,
			OwnerUIDs:   owners,
		})
	}
	rf.forest = rollout.BuildForest(treeNodes)
	return rf
}
