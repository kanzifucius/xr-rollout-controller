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
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

func TestShrinkCanarySelected(t *testing.T) {
	t.Parallel()
	managed := []unstructured.Unstructured{
		*xrObj("payments", "a"),
		*xrObj("payments", "c"),
	}
	selected := []rolloutsv1alpha1.XRRef{
		{Namespace: "payments", Name: "a"},
		{Namespace: "payments", Name: "b"},
		{Namespace: "payments", Name: "c"},
	}
	index := observeManaged(managed, &rolloutsv1alpha1.CompositionRolloutState{}, "rev-2", false).byKey
	kept, removed := shrinkCanarySelected(selected, index)
	if len(kept) != 2 || kept[0].Name != "a" || kept[1].Name != "c" {
		t.Fatalf("kept = %#v", kept)
	}
	if len(removed) != 1 || removed[0].Name != "b" {
		t.Fatalf("removed = %#v", removed)
	}

	same, none := shrinkCanarySelected(kept, index)
	if len(none) != 0 || len(same) != 2 {
		t.Fatalf("same=%#v none=%#v", same, none)
	}
}

func TestReconcileCanaryShrinkPartial(t *testing.T) {
	t.Parallel()
	r := &CompositionRolloutReconciler{}
	rec := record.NewFakeRecorder(4)
	cc := clusterClients{recorder: rec, cluster: "local", environment: "dev"}
	cr := &rolloutsv1alpha1.CompositionRollout{ObjectMeta: metav1.ObjectMeta{Name: "team"}}
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Composition: "platformdb",
		Phase:       rolloutsv1alpha1.PhaseCanarying,
		Canary: &rolloutsv1alpha1.CanaryStatus{
			Selected: []rolloutsv1alpha1.XRRef{
				{Namespace: "ns", Name: "keep"},
				{Namespace: "ns", Name: "gone"},
			},
		},
	}
	managed := []unstructured.Unstructured{*xrObj("ns", "keep")}
	gvk := schema.GroupVersionKind{Group: "example.org", Version: "v1alpha1", Kind: "XDB"}
	index := observeManaged(managed, state, "rev-2", false).byKey
	if r.reconcileCanaryShrink(context.Background(), cc, cr, rolloutsv1alpha1.CompositionTarget{Name: "platformdb"}, state, index, gvk) {
		t.Fatal("expected continue after partial shrink")
	}
	if len(state.CanarySelected()) != 1 || state.CanarySelected()[0].Name != "keep" {
		t.Fatalf("selected = %#v", state.Canary.Selected)
	}
	if state.Phase != rolloutsv1alpha1.PhaseCanarying {
		t.Fatalf("phase = %s", state.Phase)
	}
}

func TestReconcileCanaryShrinkEmptyPauses(t *testing.T) {
	t.Parallel()
	r := &CompositionRolloutReconciler{}
	rec := record.NewFakeRecorder(4)
	cc := clusterClients{recorder: rec, cluster: "local", environment: "dev"}
	cr := &rolloutsv1alpha1.CompositionRollout{ObjectMeta: metav1.ObjectMeta{Name: "team"}}
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Composition: "platformdb",
		Phase:       rolloutsv1alpha1.PhaseSoaking,
		Canary: &rolloutsv1alpha1.CanaryStatus{
			Selected: []rolloutsv1alpha1.XRRef{{Namespace: "ns", Name: "gone"}},
		},
	}
	gvk := schema.GroupVersionKind{Group: "example.org", Version: "v1alpha1", Kind: "XDB"}
	if !r.reconcileCanaryShrink(context.Background(), cc, cr, rolloutsv1alpha1.CompositionTarget{Name: "platformdb"}, state, nil, gvk) {
		t.Fatal("expected empty pause")
	}
	if state.Phase != rolloutsv1alpha1.PhasePaused {
		t.Fatalf("phase = %s", state.Phase)
	}
	if state.PhaseBeforePause != rolloutsv1alpha1.PhaseSoaking {
		t.Fatalf("phaseBeforePause = %s", state.PhaseBeforePause)
	}
	if state.PauseReason == nil || state.PauseReason.Reason != rolloutsv1alpha1.PauseReasonCanarySetEmpty {
		t.Fatalf("pauseReason = %#v", state.PauseReason)
	}
	if len(state.CanarySelected()) != 0 {
		t.Fatalf("selected = %#v", state.Canary.Selected)
	}
}

func TestReconcileCanaryShrinkEmptyKeepsSuspended(t *testing.T) {
	t.Parallel()
	r := &CompositionRolloutReconciler{}
	cc := clusterClients{recorder: record.NewFakeRecorder(2), cluster: "", environment: "dev"}
	cr := &rolloutsv1alpha1.CompositionRollout{ObjectMeta: metav1.ObjectMeta{Name: "team"}}
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Composition:      "platformdb",
		Phase:            rolloutsv1alpha1.PhasePaused,
		PhaseBeforePause: rolloutsv1alpha1.PhaseCanarying,
		PauseReason: &rolloutsv1alpha1.PauseReason{
			Reason:  rolloutsv1alpha1.PauseReasonSuspended,
			Message: "spec.suspend is true",
		},
		Canary: &rolloutsv1alpha1.CanaryStatus{
			Selected: []rolloutsv1alpha1.XRRef{{Name: "gone"}},
		},
	}
	gvk := schema.GroupVersionKind{Kind: "XDB"}
	if r.reconcileCanaryShrink(context.Background(), cc, cr, rolloutsv1alpha1.CompositionTarget{Name: "platformdb"}, state, nil, gvk) {
		t.Fatal("suspended must not become CanarySetEmpty stop")
	}
	if state.PauseReason.Reason != rolloutsv1alpha1.PauseReasonSuspended {
		t.Fatalf("pauseReason = %#v", state.PauseReason)
	}
	if len(state.CanarySelected()) != 0 {
		t.Fatalf("selected = %#v", state.Canary.Selected)
	}
}

func TestEvaluateCanaryPatchStateAfterShrink(t *testing.T) {
	t.Parallel()
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Phase: rolloutsv1alpha1.PhaseCanarying,
		Canary: &rolloutsv1alpha1.CanaryStatus{
			Selected: []rolloutsv1alpha1.XRRef{
				{Namespace: "ns", Name: "alive"},
				{Namespace: "ns", Name: "ghost"},
			},
		},
	}
	alive := xrObj("ns", "alive")
	_ = unstructured.SetNestedField(alive.Object, "rev-2", "spec", "crossplane", "compositionRevisionRef", "name")
	setReadySynced(alive, true, true)

	managed := []unstructured.Unstructured{*alive}
	index := observeManaged(managed, state, "rev-2", false).byKey
	kept, _ := shrinkCanarySelected(state.Canary.Selected, index)
	state.EnsureCanary().Selected = kept

	cr := &rolloutsv1alpha1.CompositionRollout{}
	in := observedHealth(cr, state, managed, "rev-2")
	if !in.CanaryAllPatched || in.CanaryFailed {
		t.Fatalf("allPatched=%v failed=%v selected=%#v", in.CanaryAllPatched, in.CanaryFailed, state.Canary.Selected)
	}
}

func xrObj(ns, name string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetNamespace(ns)
	u.SetName(name)
	u.SetUID(types.UID("uid-" + name))
	return u
}

func setReadySynced(u *unstructured.Unstructured, ready, synced bool) {
	status := func(ok bool) string {
		if ok {
			return "True"
		}
		return "False"
	}
	_ = unstructured.SetNestedSlice(u.Object, []interface{}{
		map[string]interface{}{"type": "Ready", "status": status(ready)},
		map[string]interface{}{"type": "Synced", "status": status(synced)},
	}, "status", "conditions")
}
