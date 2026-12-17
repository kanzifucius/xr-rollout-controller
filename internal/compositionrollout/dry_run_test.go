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
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/record"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/rollout"
	"github.com/kanzifucius/xr-rollout-controller/internal/xp"
)

func TestApplyRevisionDryRunDoesNotPatch(t *testing.T) {
	t.Parallel()
	state := &rolloutsv1alpha1.CompositionRolloutState{}
	called := false
	ref := rolloutsv1alpha1.XRRef{Namespace: "payments", Name: "orders"}
	added, err := applyRevision(true, state, ref, "rev-9", rolloutsv1alpha1.DryRunStageCanary, 0, func() error {
		called = true
		return nil
	})
	if err != nil || !added || called {
		t.Fatalf("applyRevision() = (%v, %v) called %v", added, err, called)
	}
	if len(state.Simulation()) != 1 || state.Simulation()[0].Revision != "rev-9" {
		t.Fatalf("log = %#v", state.DryRun)
	}
	added, err = applyRevision(true, state, ref, "rev-9", rolloutsv1alpha1.DryRunStageCanary, 0, func() error {
		called = true
		return nil
	})
	if err != nil || added || called || len(state.Simulation()) != 1 {
		t.Fatalf("second apply = (%v, %v) called %v log %d", added, err, called, len(state.Simulation()))
	}
}

func TestApplyRevisionRealRunCallsPatch(t *testing.T) {
	t.Parallel()
	state := &rolloutsv1alpha1.CompositionRolloutState{
		DryRun: &rolloutsv1alpha1.DryRunStatus{WouldUpdate: []rolloutsv1alpha1.DryRunUpdate{{
			Name: "keep", Revision: "old", Stage: rolloutsv1alpha1.DryRunStageCanary,
		}}},
	}
	called := false
	added, err := applyRevision(false, state, rolloutsv1alpha1.XRRef{Name: "orders"}, "rev-9", rolloutsv1alpha1.DryRunStageWave, 1, func() error {
		called = true
		return nil
	})
	if err != nil || added || !called {
		t.Fatalf("applyRevision() = (%v, %v) called %v", added, err, called)
	}
	if len(state.Simulation()) != 1 || state.Simulation()[0].Name != "keep" {
		t.Fatalf("real run changed the log: %#v", state.DryRun)
	}
}

func TestPatchCanariesDryRunLeavesTheXRUntouched(t *testing.T) {
	t.Parallel()
	rec := record.NewFakeRecorder(4)
	r := &CompositionRolloutReconciler{Recorder: rec}
	on := true
	cr := &rolloutsv1alpha1.CompositionRollout{}
	cr.Name = "team-payments"
	cr.Spec.DryRun = &on
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Canary: &rolloutsv1alpha1.CanaryStatus{Selected: []rolloutsv1alpha1.XRRef{{Namespace: "payments", Name: "orders"}}},
		DryRun: &rolloutsv1alpha1.DryRunStatus{Active: true},
	}
	xr := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "example.org/v1",
		"kind":       "XDatabase",
		"metadata": map[string]interface{}{
			"name":      "orders",
			"namespace": "payments",
		},
	}}
	xp.SetCompositionRevisionRef(xr, "rev-old")
	_ = unstructured.SetNestedField(xr.Object, "Manual", "spec", "crossplane", "compositionUpdatePolicy")

	managed := []unstructured.Unstructured{*xr}
	fleet := observeManaged(managed, state, "rev-new", true)
	err := r.patchCanaries(context.Background(), localClients(r), cr, rolloutsv1alpha1.CompositionTarget{Name: "platformdb.example.org"}, state, fleet.byKey, "rev-new", rolloutForest{})
	if err != nil {
		t.Fatalf("patchCanaries: %v", err)
	}
	if xp.GetCompositionRevisionRef(&managed[0]) != "rev-old" {
		t.Fatalf("revision ref = %s, want rev-old", xp.GetCompositionRevisionRef(&managed[0]))
	}
	if xp.GetCompositionUpdatePolicy(&managed[0]) != "Manual" {
		t.Fatalf("policy = %s, want Manual", xp.GetCompositionUpdatePolicy(&managed[0]))
	}
	if len(state.Simulation()) != 1 || state.Simulation()[0].Stage != rolloutsv1alpha1.DryRunStageCanary {
		t.Fatalf("log = %#v", state.DryRun)
	}
	select {
	case ev := <-rec.Events:
		if !strings.Contains(ev, "DryRun") {
			t.Fatalf("event = %s, want DryRun", ev)
		}
	default:
		t.Fatal("expected a DryRun event")
	}
}

func TestSimulatedPendingIgnoresTheLogWhenDryRunIsOff(t *testing.T) {
	t.Parallel()
	pending := []unstructured.Unstructured{xrNamed("payments", "a"), xrNamed("payments", "b")}
	log := []rolloutsv1alpha1.DryRunUpdate{{
		Namespace: "payments", Name: "a", Revision: "rev-new", Stage: rolloutsv1alpha1.DryRunStageCanary,
	}}
	state := &rolloutsv1alpha1.CompositionRolloutState{DryRun: &rolloutsv1alpha1.DryRunStatus{WouldUpdate: log}}
	if got := observeManaged(pending, state, "rev-new", false).pendingWave; len(got) != 2 {
		t.Fatalf("live pending = %d, want 2", len(got))
	}
	got := observeManaged(pending, state, "rev-new", true).pendingWave
	if len(got) != 1 || got[0].Name != "b" {
		t.Fatalf("virtual pending = %v", got)
	}
}

func TestEvaluateCanaryPatchStateTreatsSimulationAsPatched(t *testing.T) {
	t.Parallel()
	on := true
	cr := &rolloutsv1alpha1.CompositionRollout{}
	cr.Spec.DryRun = &on
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Phase: rolloutsv1alpha1.PhaseCanarying,
		Canary: &rolloutsv1alpha1.CanaryStatus{
			Selected: []rolloutsv1alpha1.XRRef{{Namespace: "payments", Name: "a"}},
		},
		DryRun: &rolloutsv1alpha1.DryRunStatus{
			Active: true,
			WouldUpdate: []rolloutsv1alpha1.DryRunUpdate{{
				Namespace: "payments", Name: "a", Revision: "rev-new", Stage: rolloutsv1alpha1.DryRunStageCanary,
			}},
		},
	}
	managed := []unstructured.Unstructured{xrNamed("payments", "a")}
	xp.SetCompositionRevisionRef(&managed[0], "rev-old")
	readySince := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	_ = unstructured.SetNestedSlice(managed[0].Object, []interface{}{
		map[string]interface{}{"type": "Ready", "status": "True", "lastTransitionTime": readySince},
		map[string]interface{}{"type": "Synced", "status": "True", "lastTransitionTime": readySince},
	}, "status", "conditions")

	in := observedHealth(cr, state, managed, "rev-new")
	if !in.CanaryAllPatched || in.CanaryFailed {
		t.Fatalf("dry run patched=%v failed=%v", in.CanaryAllPatched, in.CanaryFailed)
	}
	if xp.GetCompositionRevisionRef(&managed[0]) != "rev-old" {
		t.Fatalf("evaluation wrote the ref: %s", xp.GetCompositionRevisionRef(&managed[0]))
	}

	off := false
	cr.Spec.DryRun = &off
	in = observedHealth(cr, state, managed, "rev-new")
	if in.CanaryAllPatched || in.CanaryFailed {
		t.Fatalf("real evaluation treated the log as a patch (patched=%v failed=%v)", in.CanaryAllPatched, in.CanaryFailed)
	}
}

func TestSettleDryRunPublishesThePolicyWithoutCompleting(t *testing.T) {
	t.Parallel()
	on := true
	cr := &rolloutsv1alpha1.CompositionRollout{}
	cr.Spec.DryRun = &on
	cr.Spec.Promotion.DefaultPolicy = rolloutsv1alpha1.PromotionManualApproval
	cr.Spec.Promotion.Environments = map[string]rolloutsv1alpha1.PromotionPolicy{
		"dev": rolloutsv1alpha1.PromotionAutoPromote,
	}
	state := &rolloutsv1alpha1.CompositionRolloutState{Phase: rolloutsv1alpha1.PhaseIdle}
	if skip := settleDryRun("dev", cr, state); skip {
		t.Fatal("an active dry run must still reconcile")
	}
	if state.DryRun == nil || !state.DryRun.Active || state.DryRun.Promotion != rolloutsv1alpha1.PromotionAutoPromote {
		t.Fatalf("report = %#v", state.DryRun)
	}
	if state.CompletedAt != nil {
		t.Fatal("dry run set rollout completedAt")
	}
}

func TestSettleDryRunResetDoesNotKeepTheCanary(t *testing.T) {
	t.Parallel()
	cr := &rolloutsv1alpha1.CompositionRollout{}
	ack := rolloutsv1alpha1.AcknowledgedTrigger{Action: rolloutsv1alpha1.TriggerStart, Revision: "rev-1", Outcome: "Applied"}
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Phase:                rolloutsv1alpha1.PhaseSoaking,
		TargetRevision:       rolloutsv1alpha1.RevisionInfo{Name: "rev-1", Revision: 2},
		Canary:               &rolloutsv1alpha1.CanaryStatus{Selected: []rolloutsv1alpha1.XRRef{{Name: "a"}}},
		AbortedRevision:      "rev-0",
		AcknowledgedTriggers: []rolloutsv1alpha1.AcknowledgedTrigger{ack},
		DryRun: &rolloutsv1alpha1.DryRunStatus{
			Active: true,
			WouldUpdate: []rolloutsv1alpha1.DryRunUpdate{{
				Name: "a", Revision: "rev-1", Stage: rolloutsv1alpha1.DryRunStageCanary,
			}},
		},
	}
	if skip := settleDryRun("dev", cr, state); !skip {
		t.Fatal("clearing dry run must skip Transition")
	}
	if state.Phase != rolloutsv1alpha1.PhaseIdle || state.DryRun != nil || len(state.CanarySelected()) != 0 {
		t.Fatalf("reset state = %#v", state)
	}
	if state.TargetRevision.Name != "" || state.CompletedAt != nil {
		t.Fatalf("revision leftover = %#v completed %#v", state.TargetRevision, state.CompletedAt)
	}
	if len(state.AcknowledgedTriggers) != 1 || state.AbortedRevision != "rev-0" {
		t.Fatalf("acks = %#v aborted %s", state.AcknowledgedTriggers, state.AbortedRevision)
	}
}

func TestApplyTransitionDryRunCompletionDoesNotPublishCompleted(t *testing.T) {
	t.Parallel()
	r := &CompositionRolloutReconciler{Recorder: record.NewFakeRecorder(4), Environment: "dev"}
	on := true
	cr := &rolloutsv1alpha1.CompositionRollout{}
	cr.Spec.DryRun = &on
	cr.Spec.Promotion.DefaultPolicy = rolloutsv1alpha1.PromotionAutoPromote
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Phase:          rolloutsv1alpha1.PhasePromoting,
		TargetRevision: rolloutsv1alpha1.RevisionInfo{Name: "rev-9", Revision: 9},
		DryRun:         &rolloutsv1alpha1.DryRunStatus{Active: true},
	}
	out := rollout.Output{Phase: rolloutsv1alpha1.PhaseCompleted, MarkCompleted: true}
	err := r.applyTransition(context.Background(), localClients(r), cr, rolloutsv1alpha1.CompositionTarget{Name: "platformdb.example.org"}, state, out, nil, managedSnapshot{}, revisionRecord{name: "rev-9", revision: 9}, rolloutForest{})
	if err != nil {
		t.Fatalf("applyTransition: %v", err)
	}
	if state.Phase != rolloutsv1alpha1.PhaseIdle || state.CompletedAt != nil {
		t.Fatalf("phase %s completedAt %#v", state.Phase, state.CompletedAt)
	}
	if state.DryRun == nil || state.DryRun.CompletedAt == nil || !state.DryRun.Active {
		t.Fatalf("dry report = %#v", state.DryRun)
	}
}

func TestAbortKeepsTheDryRunLogAndDoesNotNeedAClient(t *testing.T) {
	t.Parallel()
	r := &CompositionRolloutReconciler{Recorder: record.NewFakeRecorder(4)}
	on := true
	cr := &rolloutsv1alpha1.CompositionRollout{}
	cr.Spec.DryRun = &on
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Phase:          rolloutsv1alpha1.PhasePaused,
		TargetRevision: rolloutsv1alpha1.RevisionInfo{Name: "rev-9", Revision: 9},
		DryRun: &rolloutsv1alpha1.DryRunStatus{
			Active: true,
			WouldUpdate: []rolloutsv1alpha1.DryRunUpdate{{
				Name: "a", Revision: "rev-9", Stage: rolloutsv1alpha1.DryRunStageCanary,
			}},
		},
	}
	trigger := &rolloutsv1alpha1.RolloutTrigger{Action: rolloutsv1alpha1.TriggerAbort, Revision: "rev-9", Composition: "platformdb.example.org"}
	out := rollout.Output{
		Phase:              rolloutsv1alpha1.PhaseAborted,
		MarkAborted:        true,
		AcknowledgeTrigger: true,
		TriggerOutcome:     rollout.TriggerOutcomeApplied,
	}
	err := r.applyTransition(context.Background(), localClients(r), cr, rolloutsv1alpha1.CompositionTarget{Name: "platformdb.example.org"}, state, out, trigger, managedSnapshot{}, revisionRecord{}, rolloutForest{})
	if err != nil {
		t.Fatalf("applyTransition: %v", err)
	}
	if len(state.Simulation()) != 1 || state.AbortedRevision != "rev-9" {
		t.Fatalf("state = %#v", state)
	}
	if len(state.AcknowledgedTriggers) != 1 || state.AcknowledgedTriggers[0].Outcome != rollout.TriggerOutcomeApplied {
		t.Fatalf("acks = %#v", state.AcknowledgedTriggers)
	}
}

func xrNamed(namespace, name string) unstructured.Unstructured {
	u := unstructured.Unstructured{}
	u.SetNamespace(namespace)
	u.SetName(name)
	return u
}
