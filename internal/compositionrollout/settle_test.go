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
	"errors"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/xp"
)

const testRev2 = "rev-2"

func settleCR() *rolloutsv1alpha1.CompositionRollout {
	one := int32(1)
	return &rolloutsv1alpha1.CompositionRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "team"},
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			DryRun:   ptr.To(true),
			Ordering: rolloutsv1alpha1.OrderingOwnerTree,
			Canary:   rolloutsv1alpha1.CanarySpec{Strategy: rolloutsv1alpha1.CanaryStrategyCount, Count: &one},
		},
	}
}

// UCE case 2026-12-17: the child composition published at T, the root
// composition 8s later. The cycle must wait and then pin both.
func TestOwnerTreeCycleWaitsForRevisionsToSettle(t *testing.T) {
	t.Parallel()
	const compB = "comp-b"
	now := time.Now()
	rf := manyRootForest(1)
	rf.revisionByComposition = map[string]string{compA: "rev-1", compB: "rev-1"}
	rf.latestByComposition = map[string]revisionRecord{
		compB: {name: "rev-69", revision: 69, publishedAt: now.Add(-12 * time.Second)},
		compA: {name: "rev-64", revision: 64, publishedAt: now.Add(-4 * time.Second)},
	}
	cr := settleCR()
	targets := []rolloutsv1alpha1.CompositionTarget{{Name: compA}, {Name: compB}}
	r := &CompositionRolloutReconciler{}
	cc := clusterClients{recorder: record.NewFakeRecorder(16)}

	after := r.reconcileOwnerTreeStep(context.Background(), cc, cr, targets, rf, nil)
	ot := cr.Status.OwnerTree
	if ot.Phase != rolloutsv1alpha1.PhaseIdle || ot.Cycle != nil || len(ot.CanarySelected()) != 0 {
		t.Fatalf("cycle started inside the settle window: phase=%s cycle=%+v", ot.Phase, ot.Cycle)
	}
	if after <= 0 || after > rolloutsv1alpha1.DefaultSettleWindow+time.Second {
		t.Fatalf("requeue=%s want within the settle window", after)
	}

	// Window over: the cycle pins the root's late revision with the child's.
	rec := rf.latestByComposition[compA]
	rec.publishedAt = now.Add(-40 * time.Second)
	rf.latestByComposition[compA] = rec
	rec = rf.latestByComposition[compB]
	rec.publishedAt = now.Add(-48 * time.Second)
	rf.latestByComposition[compB] = rec
	r.reconcileOwnerTreeStep(context.Background(), cc, cr, targets, rf, nil)
	if ot.Phase != rolloutsv1alpha1.PhaseCanarying {
		t.Fatalf("phase=%s want Canarying after settle", ot.Phase)
	}
	if rf.revisionByComposition[compA] != "rev-64" || rf.revisionByComposition[compB] != "rev-69" {
		t.Fatalf("pinned targets = %v", rf.revisionByComposition)
	}
}

func TestSettleWindowZeroDisablesWait(t *testing.T) {
	t.Parallel()
	rf := manyRootForest(1)
	rf.revisionByComposition = map[string]string{compA: "rev-1"}
	rf.latestByComposition = map[string]revisionRecord{compA: {name: testRev2, revision: 2, publishedAt: time.Now()}}
	cr := settleCR()
	cr.Spec.SettleWindow = &metav1.Duration{}
	r := &CompositionRolloutReconciler{}
	r.reconcileOwnerTreeStep(context.Background(), clusterClients{recorder: record.NewFakeRecorder(16)}, cr,
		[]rolloutsv1alpha1.CompositionTarget{{Name: compA}}, rf, nil)
	if cr.Status.OwnerTree.Phase != rolloutsv1alpha1.PhaseCanarying {
		t.Fatalf("phase=%s want Canarying with settleWindow 0", cr.Status.OwnerTree.Phase)
	}
}

// Status must be persisted before any XR patch; a failed write means no patch.
func TestOwnerTreePersistsStatusBeforePatching(t *testing.T) {
	t.Parallel()
	rf := manyRootForest(1)
	rf.revisionByComposition = map[string]string{compA: "rev-1"}
	cr := settleCR()
	cr.Spec.DryRun = nil
	cr.Spec.SettleWindow = &metav1.Duration{}
	targets := []rolloutsv1alpha1.CompositionTarget{{Name: compA}}
	r := &CompositionRolloutReconciler{}
	// A nil dynamic client panics on any patch, so a patch attempt fails the test.
	cc := clusterClients{recorder: record.NewFakeRecorder(16)}
	calls := 0
	persist := func(context.Context) error {
		calls++
		return errors.New("conflict")
	}
	after := r.reconcileOwnerTreeStep(context.Background(), cc, cr, targets, rf, persist)
	if calls != 1 {
		t.Fatalf("persist calls=%d want 1", calls)
	}
	if after <= 0 {
		t.Fatalf("requeue=%s want a retry", after)
	}
	if v := rf.byKey["ns/r000"]; v == nil {
		t.Fatal("fixture missing")
	}
}

// onNewRevision Restart supersedes the running cycle; under autoStart the next
// reconcile starts a new cycle for the newer revision.
func TestSupersededCycleIsFollowedByNewCycle(t *testing.T) {
	t.Parallel()
	cr := settleCR()
	cr.Spec.Compositions = []rolloutsv1alpha1.CompositionTarget{{Name: "db"}}
	cr.Spec.OnNewRevision = rolloutsv1alpha1.NewRevisionRestart
	cr.Spec.SettleWindow = &metav1.Duration{}
	cr.Spec.Soak.Duration = metav1.Duration{Duration: time.Hour}

	scheme := runtime.NewScheme()
	if err := rolloutsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cr).WithObjects(cr).Build()
	xr := managedXR("one", "old")
	xr.SetUID("uid-one")
	r := testReconciler(testRev2, xr)
	r.Client = cl
	rec := record.NewFakeRecorder(64)
	r.Recorder = rec
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cr)}
	ctx := context.Background()
	reconcileOnce := func() *rolloutsv1alpha1.CompositionRollout {
		t.Helper()
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		got := &rolloutsv1alpha1.CompositionRollout{}
		if err := cl.Get(ctx, req.NamespacedName, got); err != nil {
			t.Fatal(err)
		}
		return got
	}

	got := reconcileOnce()
	if got.Status.OwnerTree == nil || got.Status.OwnerTree.Phase != rolloutsv1alpha1.PhaseCanarying ||
		got.Status.Rollouts[0].TargetRevision.Name != testRev2 {
		t.Fatalf("first cycle = %+v rollouts=%+v conds=%+v", got.Status.OwnerTree, got.Status.Rollouts, got.Status.Conditions)
	}

	rev3 := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": compositionRevisionGVR.GroupVersion().String(), "kind": "CompositionRevision",
		"metadata": map[string]any{"name": "rev-3", "labels": map[string]any{xp.CompositionNameLabel: "db"}},
		"spec":     map[string]any{"revision": int64(3)},
	}}
	if _, err := r.Dynamic.Resource(compositionRevisionGVR).Create(ctx, rev3, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	got = reconcileOnce()
	ot := got.Status.OwnerTree
	if ot.Phase != rolloutsv1alpha1.PhaseCanarying || ot.Cycle == nil || ot.Cycle.Outcome != "" {
		t.Fatalf("second cycle = phase %s cycle %+v", ot.Phase, ot.Cycle)
	}
	if got.Status.Rollouts[0].TargetRevision.Name != "rev-3" {
		t.Fatalf("target = %q want rev-3", got.Status.Rollouts[0].TargetRevision.Name)
	}
	var events []string
	for len(rec.Events) > 0 {
		events = append(events, <-rec.Events)
	}
	restarted, selected := -1, -1
	for i, e := range events {
		switch {
		case contains(e, "RolloutRestarted"):
			restarted = i
		case contains(e, "CanarySelected") && restarted >= 0:
			selected = i
		}
	}
	if restarted < 0 || selected < restarted {
		t.Fatalf("want RolloutRestarted then a new CanarySelected, events=%v", events)
	}
}

func contains(s, sub string) bool { return strings.Contains(s, sub) }

// Non-dry-run UCE case: the root's composition revision lands 8s after the
// child's. Nothing is patched inside the window; afterwards the root and its
// child both move to their new revisions in the same cycle.
func TestOwnerTreePatchesRootAndChildTogetherAfterSettle(t *testing.T) {
	t.Parallel()
	const compB = "comp-b"
	root := treeManualXR("root", "uid-root", nil)
	child := treeManualXR("child", "uid-child", []metav1.OwnerReference{{UID: types.UID("uid-root")}})
	xp.SetCompositionRevisionRef(&root, "rev-63")
	xp.SetCompositionRevisionRef(&child, "rev-68")
	rf := forestFromManagedMulti([]unstructured.Unstructured{root, child},
		map[string]string{"ns/root": compA, "ns/child": compB},
		map[string]string{compA: "rev-63", compB: "rev-68"})
	now := time.Now()
	rf.latestByComposition = map[string]revisionRecord{
		compB: {name: "rev-69", revision: 69, publishedAt: now.Add(-12 * time.Second)},
		compA: {name: "rev-64", revision: 64, publishedAt: now.Add(-4 * time.Second)},
	}
	patched := map[string]string{}
	cl := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Patch: func(_ context.Context, _ client.WithWatch, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
			u := obj.(*unstructured.Unstructured)
			patched[u.GetName()] = xp.GetCompositionRevisionRef(u)
			return nil
		},
	}).Build()
	cr := settleCR()
	cr.Spec.DryRun = nil
	cr.Spec.Soak.Duration = metav1.Duration{Duration: time.Hour}
	targets := []rolloutsv1alpha1.CompositionTarget{{Name: compA}, {Name: compB}}
	r := &CompositionRolloutReconciler{}
	cc := clusterClients{recorder: record.NewFakeRecorder(16), client: cl}

	r.reconcileOwnerTreeStep(context.Background(), cc, cr, targets, rf, nil)
	if len(patched) != 0 {
		t.Fatalf("patched inside the settle window: %v", patched)
	}

	for comp, age := range map[string]time.Duration{compA: 40 * time.Second, compB: 48 * time.Second} {
		rec := rf.latestByComposition[comp]
		rec.publishedAt = now.Add(-age)
		rf.latestByComposition[comp] = rec
	}
	r.reconcileOwnerTreeStep(context.Background(), cc, cr, targets, rf, nil)
	if patched["root"] != "rev-64" || patched["child"] != "rev-69" || len(patched) != 2 {
		t.Fatalf("patched = %v want root rev-64 and child rev-69", patched)
	}
}
