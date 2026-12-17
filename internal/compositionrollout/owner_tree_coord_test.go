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
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/rollout"
	"github.com/kanzifucius/xr-rollout-controller/internal/xp"
)

const compA = "comp-a"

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
	const parentComp = "parent-comp"
	const childComp = "child-comp"
	rf.compByKey["ns/root"] = parentComp
	rf.compByKey["ns/child"] = childComp
	rf.latestByComposition = map[string]revisionRecord{
		parentComp: {name: "rev-new", revision: 2},
		childComp:  {name: "rev-new-b", revision: 2},
	}
	rf.forest = rollout.BuildForest([]rollout.TreeNode{
		{Candidate: rollout.Candidate{Namespace: "ns", Name: "root", UID: "uid-root"}, Composition: parentComp},
		{Candidate: rollout.Candidate{Namespace: "ns", Name: "child", UID: "uid-child"}, Composition: childComp, OwnerUIDs: []string{"uid-root"}},
	})

	desired := map[string]string{parentComp: "rev-new", childComp: "rev-new-b"}
	pending := pendingOwnerTreeRoots(rf, desired)
	if len(pending) != 1 || pending[0].Name != "root" {
		t.Fatalf("pending=%v want only root", pending)
	}
}

func TestStartOwnerTreeCanarySelectsPercentOfRoots(t *testing.T) {
	t.Parallel()

	const composition = "workspace"
	names := []string{"a", "b", "c", "d", "e"}
	nodes := make([]rollout.TreeNode, 0, len(names))
	stored := make([]unstructured.Unstructured, 0, len(names))
	rf := rolloutForest{
		byKey:                  map[string]*unstructured.Unstructured{},
		compByKey:              map[string]string{},
		latestByComposition:    map[string]revisionRecord{composition: {name: "rev-2", revision: 2}},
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
			Composition: composition,
		})
	}
	rf.stored = stored
	for i := range rf.stored {
		key := rolloutsv1alpha1.XRKey(rf.stored[i].GetNamespace(), rf.stored[i].GetName())
		rf.byKey[key] = &rf.stored[i]
		rf.compByKey[key] = composition
	}
	rf.forest = rollout.BuildForest(nodes)
	rf.managedByComposition[composition] = rf.stored

	pending := pendingOwnerTreeRoots(rf, map[string]string{composition: "rev-2"})
	if len(pending) != 5 {
		t.Fatalf("pending=%d want 5", len(pending))
	}

	cr := &rolloutsv1alpha1.CompositionRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "team"},
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			Ordering: rolloutsv1alpha1.OrderingOwnerTree,
			Canary: rolloutsv1alpha1.CanarySpec{
				Strategy: rolloutsv1alpha1.CanaryStrategyPercent,
				Percent:  int32Ptr(20),
			},
		},
	}
	ot := &rolloutsv1alpha1.OwnerTreeStatus{Phase: rolloutsv1alpha1.PhaseIdle}
	r := &CompositionRolloutReconciler{}
	cc := clusterClients{recorder: record.NewFakeRecorder(4), cluster: "local", environment: "dev"}
	desired := map[string]string{composition: "rev-2"}
	if err := r.startOwnerTreeCanary(context.Background(), cc, cr, ot, rf, pending, desired); err != nil {
		t.Fatalf("startOwnerTreeCanary: %v", err)
	}
	if ot.Phase != rolloutsv1alpha1.PhaseCanarying {
		t.Fatalf("phase=%s", ot.Phase)
	}
	// ceil(5*20%) = 1 root tree
	if len(ot.CanarySelected()) != 1 {
		t.Fatalf("selected=%d want 1", len(ot.CanarySelected()))
	}
}

func TestRefreshOwnerTreeRootListsActionedAndPending(t *testing.T) {
	t.Parallel()

	rootA := treeManualXR("a", "uid-a", nil)
	rootB := treeManualXR("b", "uid-b", nil)
	xp.SetCompositionRevisionRef(&rootA, "rev-2")
	xp.SetCompositionRevisionRef(&rootB, "rev-1")

	rf := rolloutForest{
		byKey:     map[string]*unstructured.Unstructured{},
		compByKey: map[string]string{},
		latestByComposition: map[string]revisionRecord{
			compA: {name: "rev-2", revision: 2},
		},
	}
	rf.stored = append(rf.stored, rootA, rootB)
	rf.byKey["ns/a"] = &rf.stored[0]
	rf.byKey["ns/b"] = &rf.stored[1]
	rf.compByKey["ns/a"] = compA
	rf.compByKey["ns/b"] = compA
	rf.forest = rollout.BuildForest([]rollout.TreeNode{
		{Candidate: rollout.Candidate{Namespace: "ns", Name: "a", UID: "uid-a"}, Composition: compA},
		{Candidate: rollout.Candidate{Namespace: "ns", Name: "b", UID: "uid-b"}, Composition: compA},
	})

	desired := map[string]string{compA: "rev-2"}
	ot := &rolloutsv1alpha1.OwnerTreeStatus{Phase: rolloutsv1alpha1.PhaseCanarying}
	r := &CompositionRolloutReconciler{}
	r.refreshOwnerTreeView(&rolloutsv1alpha1.CompositionRollout{}, ot, rf, desired)

	sum := ot.Summary
	if sum == nil || sum.Roots.Total != 2 || sum.Roots.Pending != 1 || sum.Roots.Updated != 1 {
		t.Fatalf("summary=%+v want total=2 pending=1 updated=1", sum)
	}
	if sum.Members.Total != 2 || sum.Members.Updated != 1 || sum.RootsProgress != "1/2" {
		t.Fatalf("members=%+v progress=%q", sum.Members, sum.RootsProgress)
	}
	// a is on target but has no Ready/Synced conditions, so it sorts first as unhealthy.
	if r0 := ot.Roots[0]; r0.ID.UID != "uid-a" || len(r0.Unhealthy) != 1 || r0.RootReason != "NoOwner" || r0.Tree.Members != 1 || r0.Tree.Depth != 0 ||
		len(r0.Members.Compositions) != 1 || r0.Members.Compositions[0].Total != 1 {
		t.Fatalf("root identity/tree=%+v", r0)
	}
	if len(ot.Roots) != 2 || ot.Roots[1].ID.Name != "b" || ot.Roots[1].Stage != "Pending" {
		t.Fatalf("roots=%+v want pending b first", ot.Roots)
	}
}

func manyRootForest(n int) rolloutForest {
	rf := rolloutForest{
		byKey:               map[string]*unstructured.Unstructured{},
		compByKey:           map[string]string{},
		latestByComposition: map[string]revisionRecord{compA: {name: "rev-2", revision: 2}},
	}
	nodes := make([]rollout.TreeNode, 0, n)
	rf.stored = make([]unstructured.Unstructured, 0, n)
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("r%03d", i)
		x := treeManualXR(name, "uid-"+name, nil)
		xp.SetCompositionRevisionRef(&x, "rev-1")
		rf.stored = append(rf.stored, x)
	}
	for i := range rf.stored {
		name := rf.stored[i].GetName()
		rf.byKey["ns/"+name] = &rf.stored[i]
		rf.compByKey["ns/"+name] = compA
		nodes = append(nodes, rollout.TreeNode{
			Candidate:   rollout.Candidate{Namespace: "ns", Name: name, UID: "uid-" + name},
			Composition: compA,
		})
	}
	rf.forest = rollout.BuildForest(nodes)
	return rf
}

func TestRefreshOwnerTreeViewCapsRootsAndUnhealthy(t *testing.T) {
	t.Parallel()
	rf := manyRootForest(60)
	ot := &rolloutsv1alpha1.OwnerTreeStatus{Phase: rolloutsv1alpha1.PhaseIdle}
	r := &CompositionRolloutReconciler{}
	r.refreshOwnerTreeView(&rolloutsv1alpha1.CompositionRollout{}, ot, rf, map[string]string{compA: "rev-2"})
	if len(ot.Roots) != 50 || !ot.RootsTruncated {
		t.Fatalf("roots=%d truncated=%v want 50/true", len(ot.Roots), ot.RootsTruncated)
	}
	if ot.Summary.Roots.Total != 60 {
		t.Fatalf("total=%d want 60", ot.Summary.Roots.Total)
	}
	// Unhealthy roots (no conditions) sort first and cap their sample at 3.
	if got := len(ot.Roots[0].Unhealthy); got != 1 {
		t.Fatalf("unhealthy sample=%d want 1 (single-member tree)", got)
	}
}

func TestFinishedOwnerTreeCycleKeepsOutcomeAndRevisions(t *testing.T) {
	t.Parallel()
	rf := manyRootForest(1)
	cr := &rolloutsv1alpha1.CompositionRollout{
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			Ordering: rolloutsv1alpha1.OrderingOwnerTree,
			Canary:   rolloutsv1alpha1.CanarySpec{Strategy: rolloutsv1alpha1.CanaryStrategyCount, Count: int32Ptr(1)},
		},
	}
	targets := []rolloutsv1alpha1.CompositionTarget{{Name: compA}}
	rf.revisionByComposition = map[string]string{}
	rf.managedByComposition = map[string][]unstructured.Unstructured{compA: rf.stored}
	rf.latestByComposition = map[string]revisionRecord{compA: {name: "rev-2", revision: 2, revisions: map[string]int64{"rev-1": 1, "rev-2": 2}}}
	ot := ensureOwnerTreeStatus(cr)
	r := &CompositionRolloutReconciler{}
	cc := clusterClients{recorder: record.NewFakeRecorder(8), cluster: "local", environment: "dev"}
	desired := map[string]string{compA: "rev-2"}

	pending := pendingOwnerTreeRoots(rf, desired)
	if err := r.startOwnerTreeCanary(context.Background(), cc, cr, ot, rf, pending, desired); err != nil {
		t.Fatalf("start: %v", err)
	}
	r.mirrorOwnerTreeToCompositions(cr, targets, rf, desired, ownerTreeCanaryRootSet(ot), nil)
	st := findCompositionState(&cr.Status, compA)
	if st.SourceRevision.Name != "rev-1" || st.TargetRevision.Name != "rev-2" {
		t.Fatalf("active source=%+v target=%+v", st.SourceRevision, st.TargetRevision)
	}
	if ot.Cycle == nil || ot.Cycle.ID == "" || ot.Cycle.Outcome != "" {
		t.Fatalf("cycle=%+v want running with id", ot.Cycle)
	}

	r.completeOwnerTree(cc, cr, ot)
	r.mirrorOwnerTreeToCompositions(cr, targets, rf, desired, nil, nil)
	r.refreshOwnerTreeView(cr, ot, rf, desired)
	updateRolloutConditions(cr)

	if ot.Phase != rolloutsv1alpha1.PhaseIdle {
		t.Fatalf("phase=%s want Idle", ot.Phase)
	}
	if ot.Cycle.Outcome != rolloutsv1alpha1.OwnerTreeOutcomeSucceeded || ot.Cycle.CompletedAt == nil || ot.Cycle.Stage != "Done" {
		t.Fatalf("cycle=%+v", ot.Cycle)
	}
	if st.SourceRevision.Name != "rev-1" || st.TargetRevision.Name != "rev-2" || st.Phase != rolloutsv1alpha1.PhaseIdle {
		t.Fatalf("after idle phase=%s source=%+v target=%+v", st.Phase, st.SourceRevision, st.TargetRevision)
	}
	for _, typ := range []string{rolloutsv1alpha1.ConditionSucceeded, rolloutsv1alpha1.ConditionReady} {
		c := meta.FindStatusCondition(cr.Status.Conditions, typ)
		if c == nil || c.Status != metav1.ConditionTrue {
			t.Fatalf("condition %s=%+v want True", typ, c)
		}
	}
}

func TestSelectOwnerTreeGroupOrderSkipsEmptyAndScopesPercent(t *testing.T) {
	t.Parallel()

	const compX = "x-comp"
	const compY = "y-comp"
	groupX := "x.bob.platform.org"
	groupY := "y.bob.platform.org"

	namesX := []string{"x0", "x1", "x2", "x3", "x4"}
	nodes := make([]rollout.TreeNode, 0, len(namesX)+1)
	stored := make([]unstructured.Unstructured, 0, len(namesX)+1)
	rf := rolloutForest{
		byKey:     map[string]*unstructured.Unstructured{},
		compByKey: map[string]string{},
		latestByComposition: map[string]revisionRecord{
			compX: {name: "rev-x2", revision: 2},
			compY: {name: "rev-y2", revision: 2},
		},
		revisionByComposition: map[string]string{},
	}
	for _, name := range namesX {
		u := treeManualXR(name, "uid-"+name, nil)
		xp.SetCompositionRevisionRef(&u, "rev-x1")
		stored = append(stored, u)
		nodes = append(nodes, rollout.TreeNode{
			Candidate:   rollout.Candidate{Namespace: "ns", Name: name, UID: "uid-" + name},
			Composition: compX,
			APIGroup:    groupX,
		})
	}
	y := treeManualXR("y0", "uid-y0", nil)
	xp.SetCompositionRevisionRef(&y, "rev-y1")
	stored = append(stored, y)
	nodes = append(nodes, rollout.TreeNode{
		Candidate:   rollout.Candidate{Namespace: "ns", Name: "y0", UID: "uid-y0"},
		Composition: compY,
		APIGroup:    groupY,
	})
	rf.stored = stored
	for i := range rf.stored {
		key := rolloutsv1alpha1.XRKey(rf.stored[i].GetNamespace(), rf.stored[i].GetName())
		rf.byKey[key] = &rf.stored[i]
		if rf.stored[i].GetName() == "y0" {
			rf.compByKey[key] = compY
		} else {
			rf.compByKey[key] = compX
		}
	}
	rf.forest = rollout.BuildForest(nodes)

	desired := map[string]string{compX: "rev-x2", compY: "rev-y2"}
	pending := pendingOwnerTreeRoots(rf, desired)
	if len(pending) != 6 {
		t.Fatalf("pending=%d want 6", len(pending))
	}

	cr := &rolloutsv1alpha1.CompositionRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "team"},
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			Ordering: rolloutsv1alpha1.OrderingOwnerTree,
			OwnerTree: &rolloutsv1alpha1.OwnerTreeSpec{
				GroupOrder: []rolloutsv1alpha1.OwnerTreeGroupOrder{
					{Name: "missing.example.org"},
					{Name: groupX},
					{Name: groupY},
				},
			},
			Canary: rolloutsv1alpha1.CanarySpec{
				Strategy: rolloutsv1alpha1.CanaryStrategyPercent,
				Percent:  int32Ptr(20),
			},
		},
	}
	ot := &rolloutsv1alpha1.OwnerTreeStatus{Phase: rolloutsv1alpha1.PhaseIdle}
	r := &CompositionRolloutReconciler{}
	groupOf := ownerTreeRootGroupOf(rf)

	scoped := r.selectOwnerTreeGroup(cr, ot, rf, pending, groupOf)
	if currentGroup(ot) != groupX {
		t.Fatalf("currentGroup=%q want %s", currentGroup(ot), groupX)
	}
	if len(scoped) != 5 {
		t.Fatalf("scoped=%d want 5 x roots", len(scoped))
	}
	for _, c := range scoped {
		if c.Name == "y0" {
			t.Fatalf("y root should not be in x scope: %+v", scoped)
		}
	}

	cc := clusterClients{recorder: record.NewFakeRecorder(4), cluster: "local", environment: "dev"}
	if err := r.startOwnerTreeCanary(context.Background(), cc, cr, ot, rf, scoped, desired); err != nil {
		t.Fatalf("startOwnerTreeCanary: %v", err)
	}
	// ceil(5*20%) = 1 from x roots only
	if len(ot.CanarySelected()) != 1 {
		t.Fatalf("selected=%d want 1", len(ot.CanarySelected()))
	}
	if ot.CanarySelected()[0].Name == "y0" {
		t.Fatal("canary must not pick y while x is active")
	}

	// Simulate x finished: all x on target, y still pending.
	for i := range rf.stored {
		if rf.stored[i].GetName() == "y0" {
			continue
		}
		xp.SetCompositionRevisionRef(&rf.stored[i], "rev-x2")
	}
	pending = pendingOwnerTreeRoots(rf, desired)
	scoped = r.selectOwnerTreeGroup(cr, ot, rf, pending, groupOf)
	if currentGroup(ot) != groupY {
		t.Fatalf("after x: currentGroup=%q want %s", currentGroup(ot), groupY)
	}
	if len(scoped) != 1 || scoped[0].Name != "y0" {
		t.Fatalf("scoped after x=%+v want [y0]", scoped)
	}
}

func TestRestartSupersedesRunningOwnerTreeCycle(t *testing.T) {
	t.Parallel()
	rf := manyRootForest(1)
	rf.revisionByComposition = map[string]string{"comp-a": "rev-2"}
	rf.latestByComposition = map[string]revisionRecord{"comp-a": {name: "rev-3", revision: 3}}
	cr := &rolloutsv1alpha1.CompositionRollout{
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{OnNewRevision: rolloutsv1alpha1.NewRevisionRestart},
	}
	ot := ensureOwnerTreeStatus(cr)
	ot.Phase = rolloutsv1alpha1.PhaseSoaking
	ot.Cycle = &rolloutsv1alpha1.OwnerTreeCycle{ID: "c1", StartedAt: &metav1.Time{}}
	r := &CompositionRolloutReconciler{}
	cc := clusterClients{recorder: record.NewFakeRecorder(4)}

	if !r.supersedeOwnerTreeCycle(cc, cr, ot, rf) {
		t.Fatal("expected the running cycle to be superseded")
	}
	if ot.Phase != rolloutsv1alpha1.PhaseIdle || ot.Cycle.Outcome != rolloutsv1alpha1.OwnerTreeOutcomeSuperseded || ot.Cycle.CompletedAt == nil {
		t.Fatalf("phase=%s cycle=%+v", ot.Phase, ot.Cycle)
	}

	// Without Restart the cycle keeps running.
	cr.Spec.OnNewRevision = ""
	ot.Phase = rolloutsv1alpha1.PhaseSoaking
	if r.supersedeOwnerTreeCycle(cc, cr, ot, rf) {
		t.Fatal("must not supersede without onNewRevision Restart")
	}
}
