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
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/tools/record"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/rollout"
	"github.com/kanzifucius/xr-rollout-controller/internal/xp"
)

func managedXR(name, revision string) *unstructured.Unstructured {
	u := xrNamed("team", name)
	u.SetAPIVersion("example.org/v1")
	u.SetKind("XDatabase")
	_ = unstructured.SetNestedField(u.Object, "db", "spec", "crossplane", "compositionRef", "name")
	_ = unstructured.SetNestedField(u.Object, "Manual", "spec", "crossplane", "compositionUpdatePolicy")
	xp.SetCompositionRevisionRef(&u, revision)
	since := time.Now().Add(-time.Hour)
	setXRConditions(&u, "True", since, "True", since)
	return &u
}

// A nil patch client makes any unexpected live write fail the test.
func testReconciler(revision string, xrs ...runtime.Object) *CompositionRolloutReconciler {
	gv := schema.GroupVersion{Group: "example.org", Version: "v1"}
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{gv})
	mapper.Add(gv.WithKind("XDatabase"), meta.RESTScopeNamespace)
	comp := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": compositionGVR.GroupVersion().String(), "kind": "Composition",
		"metadata": map[string]any{"name": "db"},
		"spec":     map[string]any{"compositeTypeRef": map[string]any{"apiVersion": gv.String(), "kind": "XDatabase"}},
	}}
	objects := append(xrs, comp)
	if revision != "" {
		objects = append(objects, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": compositionRevisionGVR.GroupVersion().String(), "kind": "CompositionRevision",
			"metadata": map[string]any{"name": revision, "labels": map[string]any{xp.CompositionNameLabel: "db"}},
			"spec":     map[string]any{"revision": int64(2)},
		}})
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		compositionGVR: "CompositionList", compositionRevisionGVR: "CompositionRevisionList", gv.WithResource("xdatabases"): "XDatabaseList",
	}, objects...)
	return &CompositionRolloutReconciler{Dynamic: dyn, Mapper: mapper, Recorder: record.NewFakeRecorder(32)}
}

func TestMissingTargetDoesNotPatch(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		phase    rolloutsv1alpha1.RolloutPhase
		action   rolloutsv1alpha1.TriggerAction
		revision string
		latest   string
	}{
		{"approve", rolloutsv1alpha1.PhaseAwaitingApproval, rolloutsv1alpha1.TriggerApprove, "gone", "other"},
		{"resume", rolloutsv1alpha1.PhasePaused, rolloutsv1alpha1.TriggerResume, "gone", "other"},
		{"stale", rolloutsv1alpha1.PhasePromoting, rolloutsv1alpha1.TriggerApprove, "older", "other"},
		{"abort", rolloutsv1alpha1.PhaseAwaitingApproval, rolloutsv1alpha1.TriggerAbort, "gone", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := testReconciler(tc.latest, managedXR("pending", "old"))
			cr := &rolloutsv1alpha1.CompositionRollout{ObjectMeta: metav1.ObjectMeta{Name: "missing-target"}}
			cr.Spec.Waves.BatchSize = intstr.FromInt32(1)
			cr.Spec.Triggers = []rolloutsv1alpha1.RolloutTrigger{{Composition: "db", Action: tc.action, Revision: tc.revision}}
			state := &rolloutsv1alpha1.CompositionRolloutState{
				Composition: "db", Phase: tc.phase, TargetRevision: rolloutsv1alpha1.RevisionInfo{Name: "gone"},
			}
			if tc.phase == rolloutsv1alpha1.PhasePaused {
				state.PhaseBeforePause = rolloutsv1alpha1.PhasePromoting
			}
			r.reconcileComposition(context.Background(), localClients(r), cr, rolloutsv1alpha1.CompositionTarget{Name: "db"}, state, rolloutForest{})
			want := rollout.TriggerOutcomeStale
			if tc.action == rolloutsv1alpha1.TriggerAbort {
				want = rollout.TriggerOutcomeApplied
				if state.Phase != rolloutsv1alpha1.PhaseAborted || state.AbortedRevision != "gone" {
					t.Fatalf("abort = %#v", state)
				}
			} else if state.Phase != rolloutsv1alpha1.PhasePaused || state.PauseReason == nil ||
				state.PauseReason.Reason != rolloutsv1alpha1.PauseReasonTargetRevisionGone {
				t.Fatalf("missing target = %#v", state)
			}
			acks := state.AcknowledgedTriggers
			if len(acks) != 1 || acks[0].Revision != tc.revision || acks[0].Action != tc.action || acks[0].Outcome != want {
				t.Fatalf("acknowledgements = %#v", acks)
			}
		})
	}
}

func TestPromotionCompletesFromLiveManaged(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		dry    bool
		shrunk bool
	}{
		{"one canary", false, false},
		{"one simulated canary", true, false},
		{"remaining waves withdrawn", false, true},
		{"remaining simulated waves withdrawn", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cr := &rolloutsv1alpha1.CompositionRollout{ObjectMeta: metav1.ObjectMeta{Name: "completion"}}
			cr.Spec.DryRun = &tc.dry
			cr.Spec.Canary = rolloutsv1alpha1.CanarySpec{Strategy: rolloutsv1alpha1.CanaryStrategyCount, Count: int32Ptr(1)}
			cr.Spec.Promotion.DefaultPolicy = rolloutsv1alpha1.PromotionAutoPromote
			cr.Spec.Waves.WaveSoak.Duration = time.Minute
			cr.Spec.Waves.BatchSize = intstr.FromInt32(1)
			patches := &selectivePatchFailer{}
			live := "old"
			r := testReconciler("new", managedXR("canary", live))
			state := &rolloutsv1alpha1.CompositionRolloutState{Composition: "db", Phase: rolloutsv1alpha1.PhaseIdle}
			step := func() {
				r.Client = patches
				r.reconcileComposition(context.Background(), localClients(r), cr, rolloutsv1alpha1.CompositionTarget{Name: "db"}, state, rolloutForest{})
			}
			for _, phase := range []rolloutsv1alpha1.RolloutPhase{
				rolloutsv1alpha1.PhaseCanarying, rolloutsv1alpha1.PhaseSoaking, rolloutsv1alpha1.PhasePromoting,
			} {
				step()
				if state.Phase != phase {
					t.Fatalf("wanted %s before completion, got %#v", phase, state)
				}
				if phase == rolloutsv1alpha1.PhaseCanarying && !tc.dry {
					live = "new"
					r = testReconciler("new", managedXR("canary", live))
				}
				if phase == rolloutsv1alpha1.PhaseSoaking && tc.shrunk {
					r = testReconciler("new", managedXR("canary", live), managedXR("w1", "old"), managedXR("w2", "old"), managedXR("w3", "old"))
				}
			}
			wantUpdates := 1
			if tc.shrunk {
				if state.EnsureWave().Current != 1 || state.EnsureWave().Total != 3 || state.EnsureWave().WaveEndsAt == nil {
					t.Fatalf("initial wave = %#v", state.Wave)
				}
				wantUpdates++
				r = testReconciler("new", managedXR("canary", live), managedXR("w1", live))
				step()
				if state.Phase != rolloutsv1alpha1.PhasePromoting || state.CompletedAt != nil || (tc.dry && state.DryRun.CompletedAt != nil) {
					t.Fatalf("completed before final wave soak: %#v", state)
				}
				state.EnsureWave().WaveEndsAt = ptrTime(metav1.NewTime(time.Now().Add(-time.Second)))
			}
			step()
			if state.EnsureWave().Current != state.EnsureWave().Total {
				t.Fatalf("stale wave estimate: %#v", state.Wave)
			}
			if tc.dry {
				if state.Phase != rolloutsv1alpha1.PhaseIdle || state.CompletedAt != nil || state.DryRun.CompletedAt == nil ||
					len(state.Simulation()) != wantUpdates || state.UpdatedXRs != 0 || len(patches.patched) != 0 {
					t.Fatalf("simulated completion = %#v", state)
				}
			} else if state.Phase != rolloutsv1alpha1.PhaseCompleted || state.CompletedAt == nil ||
				int(state.UpdatedXRs) != wantUpdates || len(patches.patched) != wantUpdates {
				t.Fatalf("completion = %#v", state)
			}
		})
	}
}

func TestPromotionChecksHealthBeforeCompletion(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		wave bool
	}{
		{"unhealthy after approval with no waves", false},
		{"recovered during final wave", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cr := &rolloutsv1alpha1.CompositionRollout{}
			cr.Spec.Waves.WaveSoak.Duration = time.Minute
			state := &rolloutsv1alpha1.CompositionRolloutState{
				Composition: "db", Phase: rolloutsv1alpha1.PhasePromoting, TargetRevision: rolloutsv1alpha1.RevisionInfo{Name: "new"},
				Canary: &rolloutsv1alpha1.CanaryStatus{Selected: []rolloutsv1alpha1.XRRef{{Namespace: "team", Name: "canary"}}},
			}
			xr := managedXR("canary", "new")
			if tc.wave {
				end := metav1.NewTime(time.Now().Add(-time.Second))
				state.Wave = &rolloutsv1alpha1.WaveStatus{Current: 1, Total: 1, WaveEndsAt: &end}
				setXRConditions(xr, "True", time.Now().Add(-30*time.Second), "True", time.Now().Add(-time.Hour))
			} else {
				setReadySynced(xr, false, true)
			}
			r := testReconciler("new", xr)
			r.reconcileComposition(context.Background(), localClients(r), cr, rolloutsv1alpha1.CompositionTarget{Name: "db"}, state, rolloutForest{})
			if state.Phase != rolloutsv1alpha1.PhasePaused || state.CompletedAt != nil || state.PauseReason == nil ||
				state.PauseReason.Reason != rolloutsv1alpha1.PauseReasonWaveUnhealthy {
				t.Fatalf("unhealthy completion = %#v", state)
			}
		})
	}
}
