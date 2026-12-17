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
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/rollout"
	"github.com/kanzifucius/xr-rollout-controller/internal/xp"
)

func TestPendingOwnerTreeRootsIncludesParentTrees(t *testing.T) {
	t.Parallel()

	root := treeManualXR("root", "uid-root", nil)
	child := treeManualXR("child", "uid-child", []metav1.OwnerReference{{UID: types.UID("uid-root")}})
	xp.SetCompositionRevisionRef(&root, "rev-old")
	xp.SetCompositionRevisionRef(&child, "rev-old")

	// Put child on a different composition name in the forest nodes.
	rf := rolloutForest{
		byKey:     map[string]*unstructured.Unstructured{},
		compByKey: map[string]string{},
		latestByComposition: map[string]revisionRecord{
			"comp-a": {name: "rev-new", revision: 2},
			"comp-b": {name: "rev-new-b", revision: 2},
		},
	}
	rf.stored = append(rf.stored, root, child)
	rf.byKey["ns/root"] = &rf.stored[0]
	rf.byKey["ns/child"] = &rf.stored[1]
	rf.compByKey["ns/root"] = "comp-a"
	rf.compByKey["ns/child"] = "comp-b"
	rf.forest = rollout.BuildForest([]rollout.TreeNode{
		{Candidate: rollout.Candidate{Namespace: "ns", Name: "root", UID: "uid-root"}, Composition: "comp-a"},
		{Candidate: rollout.Candidate{Namespace: "ns", Name: "child", UID: "uid-child"}, Composition: "comp-b", OwnerUIDs: []string{"uid-root"}},
	})

	desired := map[string]string{"comp-a": "rev-new", "comp-b": "rev-new-b"}
	pending := pendingOwnerTreeRoots(rf, desired)
	if len(pending) != 1 || pending[0].Name != "root" {
		t.Fatalf("pending=%v want only root", pending)
	}
}

func TestStartOwnerTreeCanarySelectsPercentOfRoots(t *testing.T) {
	t.Parallel()

	names := []string{"a", "b", "c", "d", "e"}
	nodes := make([]rollout.TreeNode, 0, len(names))
	stored := make([]unstructured.Unstructured, 0, len(names))
	rf := rolloutForest{
		byKey:                  map[string]*unstructured.Unstructured{},
		compByKey:              map[string]string{},
		latestByComposition:    map[string]revisionRecord{"comp-a": {name: "rev-2", revision: 2}},
		revisionByComposition:  map[string]string{},
		managedByComposition:   map[string][]unstructured.Unstructured{},
		unmanagedByComposition: map[string]int32{},
	}
	for _, name := range names {
		u := treeManualXR(name, "uid-"+name, nil)
		xp.SetCompositionRevisionRef(&u, "rev-1")
		stored = append(stored, u)
		nodes = append(nodes, rollout.TreeNode{
			Candidate:   rollout.Candidate{Namespace: "ns", Name: name, UID: "uid-" + name},
			Composition: "comp-a",
		})
	}
	rf.stored = stored
	for i := range rf.stored {
		key := rolloutsv1alpha1.XRKey(rf.stored[i].GetNamespace(), rf.stored[i].GetName())
		rf.byKey[key] = &rf.stored[i]
		rf.compByKey[key] = "comp-a"
	}
	rf.forest = rollout.BuildForest(nodes)
	rf.managedByComposition["comp-a"] = rf.stored

	pending := pendingOwnerTreeRoots(rf, map[string]string{"comp-a": "rev-2"})
	if len(pending) != 5 {
		t.Fatalf("pending=%d want 5", len(pending))
	}

	cr := &rolloutsv1alpha1.CompositionRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "team"},
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			Ordering: rolloutsv1alpha1.FleetOrderingOwnerTree,
			Canary: rolloutsv1alpha1.CanarySpec{
				Strategy: rolloutsv1alpha1.CanaryStrategyPercent,
				Percent:  int32Ptr(20),
			},
		},
	}
	ot := &rolloutsv1alpha1.OwnerTreeStatus{Phase: rolloutsv1alpha1.PhaseIdle}
	r := &CompositionRolloutReconciler{}
	cc := clusterClients{recorder: record.NewFakeRecorder(4), cluster: "local", environment: "dev"}
	desired := map[string]string{"comp-a": "rev-2"}
	if err := r.startOwnerTreeCanary(context.Background(), cc, cr, ot, rf, pending, desired); err != nil {
		t.Fatalf("startOwnerTreeCanary: %v", err)
	}
	if ot.Phase != rolloutsv1alpha1.PhaseCanarying {
		t.Fatalf("phase=%s", ot.Phase)
	}
	// ceil(5*20%) = 1 root tree
	if len(ot.Canary.Selected) != 1 {
		t.Fatalf("selected=%d want 1", len(ot.Canary.Selected))
	}
}
