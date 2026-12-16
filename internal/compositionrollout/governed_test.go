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
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/rollout"
)

func TestWithdrawAndRestoreTriggers(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	cr := &rolloutsv1alpha1.CompositionRollout{ObjectMeta: metav1.ObjectMeta{Name: "governance"}}
	auto := false
	cr.Spec.AutoStart = &auto
	cr.Spec.APIGroups = []rolloutsv1alpha1.APIGroupTarget{{Name: "other.example.org"}}
	cr.Spec.Notifications = []rolloutsv1alpha1.Notification{{
		URL: server.URL, Stages: []rolloutsv1alpha1.NotificationStage{rolloutsv1alpha1.NotificationStageTrigger},
	}}
	cr.Spec.Triggers = []rolloutsv1alpha1.RolloutTrigger{
		{Composition: "db", Action: rolloutsv1alpha1.TriggerStart},
		{Composition: "db", Action: rolloutsv1alpha1.TriggerApprove, Revision: "old"},
	}
	cr.Status.GovernedCompositions = []string{"db", "cache", "queue"}
	cr.Status.Rollouts = []rolloutsv1alpha1.CompositionRolloutState{
		{Composition: "db", Phase: rolloutsv1alpha1.PhasePaused, AcknowledgedTriggers: []rolloutsv1alpha1.AcknowledgedTrigger{
			{Action: rolloutsv1alpha1.TriggerStart, Outcome: rollout.TriggerOutcomeApplied, Actor: "ops"},
			{Action: rolloutsv1alpha1.TriggerApprove, Revision: "old", Outcome: rollout.TriggerOutcomeStale},
		}},
		{Composition: "cache", Phase: rolloutsv1alpha1.PhaseCompleted},
		{Composition: "queue", Phase: rolloutsv1alpha1.PhaseAwaitingApproval},
	}
	cr.Status.NotificationMisses = []rolloutsv1alpha1.NotificationMiss{{Composition: "queue"}}
	updateRolloutConditions(cr)

	scheme := runtime.NewScheme()
	if err := rolloutsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cr).WithObjects(cr).Build()
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cr)}
	ctx := context.Background()
	step := func() *rolloutsv1alpha1.CompositionRollout {
		t.Helper()
		r := fleetReconciler("new", fleetXR("one", "old"))
		r.Client = cl
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		got := &rolloutsv1alpha1.CompositionRollout{}
		if err := cl.Get(ctx, req.NamespacedName, got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	got := step()
	if len(got.Status.Rollouts) != 0 || len(got.Status.NotificationMisses) != 0 || len(got.Status.GovernedCompositions) != 0 ||
		len(got.Status.RetiredTriggers) != 1 || len(got.Status.RetiredTriggers["db"]) != 2 {
		t.Fatalf("empty discovery = %#v", got.Status)
	}
	for _, cond := range got.Status.Conditions {
		if cond.Status != metav1.ConditionFalse {
			t.Fatalf("stale condition after withdrawal = %#v", cond)
		}
	}
	got.Spec.APIGroups = nil
	got.Spec.Compositions = []rolloutsv1alpha1.CompositionTarget{{Name: "db"}}
	if err := cl.Update(ctx, got); err != nil {
		t.Fatal(err)
	}
	got = step()
	if len(got.Status.Rollouts) != 1 || got.Status.Rollouts[0].Phase != rolloutsv1alpha1.PhaseIdle ||
		len(got.Status.RetiredTriggers) != 0 || len(got.Spec.Triggers) != 2 {
		t.Fatalf("re-entry = %#v", got)
	}
	acks := got.Status.Rollouts[0].AcknowledgedTriggers
	if len(acks) != 2 || acks[0].Actor != "ops" || acks[1].Outcome != rollout.TriggerOutcomeStale || calls.Load() != 0 {
		t.Fatalf("restored acks = %#v, webhook calls = %d", acks, calls.Load())
	}
	got.Spec.Triggers = append(got.Spec.Triggers, rolloutsv1alpha1.RolloutTrigger{
		Composition: "db", Action: rolloutsv1alpha1.TriggerApprove, Revision: "new",
	})
	if err := cl.Update(ctx, got); err != nil {
		t.Fatal(err)
	}
	got = step()
	if len(got.Status.Rollouts[0].AcknowledgedTriggers) != 3 || calls.Load() != 1 {
		t.Fatalf("new trigger = %#v, webhook calls = %d", got.Status, calls.Load())
	}
}

func TestOnlySuccessfulTargetResolutionPrunes(t *testing.T) {
	t.Parallel()
	cr := &rolloutsv1alpha1.CompositionRollout{}
	cr.Spec.APIGroups = []rolloutsv1alpha1.APIGroupTarget{{Name: "example.org"}}
	cr.Spec.Compositions = []rolloutsv1alpha1.CompositionTarget{{Name: "keep"}}
	cr.Status.GovernedCompositions = []string{"db", "keep"}
	cr.Status.Rollouts = []rolloutsv1alpha1.CompositionRolloutState{
		{Composition: "db", Phase: rolloutsv1alpha1.PhasePaused},
		{Composition: "keep", Phase: rolloutsv1alpha1.PhaseSoaking},
	}
	r := fleetReconciler("")
	dyn := r.Dynamic.(*dynamicfake.FakeDynamicClient)
	dyn.PrependReactor("list", "compositions", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("discovery failed")
	})
	if _, err := r.resolveGovernedTargets(context.Background(), localClients(r), cr); err == nil ||
		len(cr.Status.Rollouts) != 2 || len(cr.Status.GovernedCompositions) != 2 {
		t.Fatalf("failed discovery = %#v, error = %v", cr.Status, err)
	}
	cr.Spec.APIGroups = nil
	if _, err := r.resolveGovernedTargets(context.Background(), localClients(r), cr); err != nil ||
		len(cr.Status.Rollouts) != 1 || cr.Status.Rollouts[0].Phase != rolloutsv1alpha1.PhaseSoaking {
		t.Fatalf("explicit targets = %#v, error = %v", cr.Status, err)
	}
}

func TestExpandGovernedTargetsDNSSubtree(t *testing.T) {
	t.Parallel()

	explicit := []rolloutsv1alpha1.CompositionTarget{
		{Name: "keep-explicit"},
	}
	apiGroups := []rolloutsv1alpha1.APIGroupTarget{
		{Name: "bob.platform.com", Match: rolloutsv1alpha1.APIGroupMatchDNSSubtree},
	}
	compositions := []compositionRef{
		{name: "apex-comp", group: "bob.platform.com"},
		{name: "star-comp", group: "star.bob.platform.com"},
		{name: "notbob-comp", group: "notbob.platform.com"},
		{name: "keep-explicit", group: "other.example.org"},
	}

	targets, discovered := expandGovernedTargets(explicit, apiGroups, compositions)
	gotNames := governedNames(targets)
	wantNames := []string{"apex-comp", "keep-explicit", "star-comp"}
	if len(gotNames) != len(wantNames) {
		t.Fatalf("names = %v, want %v", gotNames, wantNames)
	}
	for i := range wantNames {
		if gotNames[i] != wantNames[i] {
			t.Fatalf("names = %v, want %v", gotNames, wantNames)
		}
	}
	wantGroups := []string{"bob.platform.com", "star.bob.platform.com"}
	if len(discovered) != len(wantGroups) {
		t.Fatalf("discovered = %v, want %v", discovered, wantGroups)
	}
	for i := range wantGroups {
		if discovered[i] != wantGroups[i] {
			t.Fatalf("discovered = %v, want %v", discovered, wantGroups)
		}
	}

	for _, target := range targets {
		if target.Name == "keep-explicit" && target.XRSelector != nil {
			t.Fatalf("explicit entry should keep its own selector, got %#v", target.XRSelector)
		}
	}
}

func TestExpandGovernedTargetsExact(t *testing.T) {
	t.Parallel()

	apiGroups := []rolloutsv1alpha1.APIGroupTarget{
		{Name: "bob.platform.com", Match: rolloutsv1alpha1.APIGroupMatchExact},
	}
	compositions := []compositionRef{
		{name: "apex-comp", group: "bob.platform.com"},
		{name: "star-comp", group: "star.bob.platform.com"},
	}
	targets, discovered := expandGovernedTargets(nil, apiGroups, compositions)
	got := governedNames(targets)
	if len(got) != 1 || got[0] != "apex-comp" {
		t.Fatalf("names = %v, want [apex-comp]", got)
	}
	if len(discovered) != 1 || discovered[0] != "bob.platform.com" {
		t.Fatalf("discovered = %v, want [bob.platform.com]", discovered)
	}
}

func TestClaimsComposition(t *testing.T) {
	t.Parallel()

	cr := &rolloutsv1alpha1.CompositionRollout{}
	cr.Spec.Compositions = []rolloutsv1alpha1.CompositionTarget{{Name: "listed"}}
	cr.Spec.APIGroups = []rolloutsv1alpha1.APIGroupTarget{
		{Name: "bob.platform.com", Match: rolloutsv1alpha1.APIGroupMatchDNSSubtree},
	}
	cr.Status.GovernedCompositions = []string{"from-status"}

	if !claimsComposition(cr, "listed", "") {
		t.Fatal("expected explicit claim")
	}
	if !claimsComposition(cr, "from-status", "") {
		t.Fatal("expected status claim")
	}
	if !claimsComposition(cr, "new-star", "star.bob.platform.com") {
		t.Fatal("expected apiGroups claim")
	}
	if claimsComposition(cr, "other", "notbob.platform.com") {
		t.Fatal("did not expect unrelated group")
	}
}
