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

package controller

import (
	"context"
	"fmt"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

func TestNoteCompositionUnavailablePausesOneComposition(t *testing.T) {
	t.Parallel()
	r := &CompositionRolloutReconciler{}
	rec := record.NewFakeRecorder(4)
	cc := clusterClients{recorder: rec, cluster: "local", environment: "dev"}
	cr := &rolloutsv1alpha1.CompositionRollout{ObjectMeta: metav1.ObjectMeta{Name: "team"}}
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Composition: "payments",
		Phase:       rolloutsv1alpha1.PhaseCanarying,
	}
	err := fmt.Errorf("no composition revisions for %q", "payments")
	r.noteCompositionUnavailable(cc, cr, rolloutsv1alpha1.CompositionTarget{Name: "payments"}, state, err)
	if state.Phase != rolloutsv1alpha1.PhasePaused {
		t.Fatalf("phase = %s", state.Phase)
	}
	if state.PhaseBeforePause != rolloutsv1alpha1.PhaseCanarying {
		t.Fatalf("phaseBeforePause = %s", state.PhaseBeforePause)
	}
	if state.PauseReason == nil || state.PauseReason.Reason != rolloutsv1alpha1.PauseReasonCompositionUnavailable {
		t.Fatalf("pauseReason = %#v", state.PauseReason)
	}
	if state.PauseReason.Message != err.Error() {
		t.Fatalf("message = %q", state.PauseReason.Message)
	}
}

func TestClearCompositionUnavailable(t *testing.T) {
	t.Parallel()
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Phase:            rolloutsv1alpha1.PhasePaused,
		PhaseBeforePause: rolloutsv1alpha1.PhaseSoaking,
		PauseReason: &rolloutsv1alpha1.PauseReason{
			Reason:  rolloutsv1alpha1.PauseReasonCompositionUnavailable,
			Message: "temporary",
		},
	}
	clearCompositionUnavailable(state)
	if state.Phase != rolloutsv1alpha1.PhaseSoaking || state.PauseReason != nil || state.PhaseBeforePause != "" {
		t.Fatalf("state = %#v", state)
	}

	denied := &rolloutsv1alpha1.CompositionRolloutState{
		Phase: rolloutsv1alpha1.PhasePaused,
		PauseReason: &rolloutsv1alpha1.PauseReason{
			Reason:  rolloutsv1alpha1.PauseReasonCredentialDenied,
			Message: "forbidden",
		},
	}
	clearCompositionUnavailable(denied)
	if denied.Phase != rolloutsv1alpha1.PhasePaused || denied.PauseReason == nil {
		t.Fatalf("credential denied cleared: %#v", denied)
	}
}

func TestWriteGovernedExpandFailedPausesKnownCompositions(t *testing.T) {
	t.Parallel()
	scheme := runtime.NewScheme()
	if err := rolloutsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	cr := &rolloutsv1alpha1.CompositionRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "team", Generation: 3},
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			Compositions: []rolloutsv1alpha1.CompositionTarget{
				{Name: "a.example.org"},
				{Name: "b.example.org"},
			},
		},
		Status: rolloutsv1alpha1.CompositionRolloutStatus{
			Rollouts: []rolloutsv1alpha1.CompositionRolloutState{
				{Composition: "a.example.org", Phase: rolloutsv1alpha1.PhaseIdle},
				{Composition: "b.example.org", Phase: rolloutsv1alpha1.PhaseCanarying},
			},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cr).WithObjects(cr).Build()
	r := &CompositionRolloutReconciler{Client: cl, Recorder: record.NewFakeRecorder(4)}
	cc := clusterClients{client: cl, recorder: r.Recorder, cluster: "", environment: "dev"}
	before := cr.Status.DeepCopy()
	beforeRollouts := cloneRolloutStates(cr.Status.Rollouts)
	res, err := r.writeGovernedExpandFailed(context.Background(), cc, cr, beforeRollouts, before, fmt.Errorf("boom"))
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("requeue = %#v", res)
	}
	got := &rolloutsv1alpha1.CompositionRollout{}
	if err := cl.Get(context.Background(), client.ObjectKey{Name: cr.Name}, got); err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(got.Status.Rollouts) != 2 {
		t.Fatalf("rollouts = %#v", got.Status.Rollouts)
	}
	for _, st := range got.Status.Rollouts {
		if st.Phase != rolloutsv1alpha1.PhasePaused {
			t.Fatalf("composition %s phase = %s", st.Composition, st.Phase)
		}
		if st.PauseReason == nil || st.PauseReason.Reason != rolloutsv1alpha1.PauseReasonCompositionUnavailable {
			t.Fatalf("composition %s pause = %#v", st.Composition, st.PauseReason)
		}
	}
}
