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
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/cluster"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/rollout"
	"github.com/kanzifucius/xr-rollout-controller/internal/xp"
)

func setXRConditions(u *unstructured.Unstructured, readyStatus string, readySince time.Time, syncedStatus string, syncedSince time.Time) {
	_ = unstructured.SetNestedSlice(u.Object, []interface{}{
		map[string]interface{}{
			"type":               "Ready",
			"status":             readyStatus,
			"lastTransitionTime": readySince.UTC().Format(time.RFC3339),
		},
		map[string]interface{}{
			"type":               "Synced",
			"status":             syncedStatus,
			"lastTransitionTime": syncedSince.UTC().Format(time.RFC3339),
		},
	}, "status", "conditions")
}

func TestAcknowledgeEmptyRevisionStartDoesNotReTriggerAndCopiesActor(t *testing.T) {
	t.Parallel()
	r := &CompositionRolloutReconciler{Recorder: record.NewFakeRecorder(4), Environment: "dev"}
	one := int32(1)
	cr := &rolloutsv1alpha1.CompositionRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "team"},
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			Canary: rolloutsv1alpha1.CanarySpec{Strategy: rolloutsv1alpha1.CanaryStrategyCount, Count: &one},
			Triggers: []rolloutsv1alpha1.RolloutTrigger{{
				Action:      rolloutsv1alpha1.TriggerStart,
				Composition: "db.example.org",
				Revision:    "",
				Actor:       "alice",
			}},
		},
	}
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Composition: "db.example.org",
		Phase:       rolloutsv1alpha1.PhaseIdle,
	}
	trigger := rollout.FindPendingTrigger(cr.Spec.Triggers, state.AcknowledgedTriggers, "db.example.org")
	if trigger == nil {
		t.Fatal("expected pending Start trigger")
	}
	out := rollout.Output{
		Phase:              rolloutsv1alpha1.PhaseCanarying,
		StartRollout:       true,
		AcknowledgeTrigger: true,
		TriggerOutcome:     rollout.TriggerOutcomeApplied,
	}
	rev := revisionRecord{name: "db-rev-2", revision: 2, revisions: map[string]int64{"db-rev-1": 1, "db-rev-2": 2}}
	if err := r.applyTransition(context.Background(), localClients(r), cr, rolloutsv1alpha1.CompositionTarget{Name: "db.example.org"}, state, out, trigger, managedSnapshot{}, rev, rolloutForest{}); err != nil {
		t.Fatalf("applyTransition: %v", err)
	}
	if len(state.AcknowledgedTriggers) != 1 {
		t.Fatalf("acks = %#v", state.AcknowledgedTriggers)
	}
	ack := state.AcknowledgedTriggers[0]
	if ack.Revision != "" {
		t.Fatalf("ack.Revision = %q, want empty to match spec trigger", ack.Revision)
	}
	if ack.Actor != "alice" {
		t.Fatalf("ack.Actor = %q, want alice", ack.Actor)
	}
	if next := rollout.FindPendingTrigger(cr.Spec.Triggers, state.AcknowledgedTriggers, "db.example.org"); next != nil {
		t.Fatalf("trigger re-fired after acknowledgement: %#v", next)
	}
}

func TestActiveRevisionTracksTargetMidRollout(t *testing.T) {
	t.Parallel()
	for _, phase := range []rolloutsv1alpha1.RolloutPhase{
		rolloutsv1alpha1.PhaseCanarying,
		rolloutsv1alpha1.PhaseSoaking,
		rolloutsv1alpha1.PhaseAwaitingApproval,
		rolloutsv1alpha1.PhasePromoting,
		rolloutsv1alpha1.PhasePaused,
	} {
		state := &rolloutsv1alpha1.CompositionRolloutState{
			Phase:          phase,
			TargetRevision: rolloutsv1alpha1.RevisionInfo{Name: "db-rev-2", Revision: 2},
		}
		if got := activeRevision(state, "db-rev-3"); got != "db-rev-2" {
			t.Fatalf("phase %s: activeRevision = %q, want db-rev-2", phase, got)
		}
	}
	idle := &rolloutsv1alpha1.CompositionRolloutState{
		Phase:          rolloutsv1alpha1.PhaseIdle,
		TargetRevision: rolloutsv1alpha1.RevisionInfo{Name: "db-rev-2", Revision: 2},
	}
	if got := activeRevision(idle, "db-rev-3"); got != "db-rev-3" {
		t.Fatalf("idle activeRevision = %q, want db-rev-3", got)
	}
}

func observedHealth(cr *rolloutsv1alpha1.CompositionRollout, state *rolloutsv1alpha1.CompositionRolloutState, managed []unstructured.Unstructured, revision string) rollout.Input {
	var in rollout.Input
	observeManaged(managed, state, revision, cr.Spec.DryRunEnabled()).evaluateHealth(&in, state, &cr.Spec)
	return in
}

func TestEvaluateCanaryPatchStateCountsHealthyDirectlyAndRespectsMaxUnhealthy(t *testing.T) {
	t.Parallel()
	cr := &rolloutsv1alpha1.CompositionRollout{
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			Soak: rolloutsv1alpha1.SoakSpec{MaxUnhealthy: 1},
		},
	}
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Phase: rolloutsv1alpha1.PhaseCanarying,
		Canary: &rolloutsv1alpha1.CanaryStatus{
			Selected: []rolloutsv1alpha1.XRRef{
				{Namespace: "ns", Name: "a"},
				{Namespace: "ns", Name: "b"},
			},
		},
	}
	now := time.Now()
	a := xrNamed("ns", "a")
	xp.SetCompositionRevisionRef(&a, "rev-2")
	setXRConditions(&a, "True", now.Add(-time.Hour), "True", now.Add(-time.Hour))

	b := xrNamed("ns", "b")
	xp.SetCompositionRevisionRef(&b, "rev-1")
	setXRConditions(&b, "False", now.Add(-time.Minute), "True", now.Add(-time.Hour))

	in := observedHealth(cr, state, []unstructured.Unstructured{a, b}, "rev-2")
	if in.CanaryAllPatched || in.CanaryFailed {
		t.Fatalf("got allPatched=%v failed=%v, want false, false (within MaxUnhealthy=1)", in.CanaryAllPatched, in.CanaryFailed)
	}
	if state.EnsureCanary().Healthy != 1 || state.EnsureCanary().Unhealthy != 1 {
		t.Fatalf("canary counts = (%d healthy, %d unhealthy), want (1, 1)", state.EnsureCanary().Healthy, state.EnsureCanary().Unhealthy)
	}

	cr.Spec.Soak.MaxUnhealthy = 0
	in = observedHealth(cr, state, []unstructured.Unstructured{a, b}, "rev-2")
	if !in.CanaryFailed {
		t.Fatal("expected failure when unhealthy (1) exceeds MaxUnhealthy (0)")
	}
}

func TestEvaluateHealthSoakDetectsMidWindowFlapAndIgnoresPendingInWaves(t *testing.T) {
	t.Parallel()
	now := time.Now()
	cr := &rolloutsv1alpha1.CompositionRollout{
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			Soak:  rolloutsv1alpha1.SoakSpec{Duration: metav1.Duration{Duration: 10 * time.Minute}, MaxUnhealthy: 0},
			Waves: rolloutsv1alpha1.WaveSpec{WaveSoak: metav1.Duration{Duration: 5 * time.Minute}, MaxUnhealthy: 0},
		},
	}

	// Canary flapped mid-soak: currently True, but ReadySince is after soakStart.
	soakEnds := metav1.NewTime(now.Add(-time.Second))
	soakState := &rolloutsv1alpha1.CompositionRolloutState{
		Phase:      rolloutsv1alpha1.PhaseSoaking,
		SoakEndsAt: &soakEnds,
		Canary:     &rolloutsv1alpha1.CanaryStatus{Selected: []rolloutsv1alpha1.XRRef{{Namespace: "ns", Name: "c1"}}},
	}
	c1 := xrNamed("ns", "c1")
	xp.SetCompositionRevisionRef(&c1, "rev-2")
	setXRConditions(&c1, "True", now.Add(-2*time.Minute), "True", now.Add(-time.Hour))

	in := observedHealth(cr, soakState, []unstructured.Unstructured{c1}, "rev-2")
	if in.SoakPassed || !in.SoakFailed {
		t.Fatalf("mid-soak flap: soakPassed=%v soakFailed=%v, want false, true", in.SoakPassed, in.SoakFailed)
	}

	// Wave health ignores pending XRs still on rev-1 even if unhealthy.
	waveEnds := metav1.NewTime(now.Add(2 * time.Minute))
	waveState := &rolloutsv1alpha1.CompositionRolloutState{
		Phase: rolloutsv1alpha1.PhasePromoting,
		Wave:  &rolloutsv1alpha1.WaveStatus{Current: 1, Total: 2, WaveEndsAt: &waveEnds},
	}
	updatedXR := xrNamed("ns", "u1")
	xp.SetCompositionRevisionRef(&updatedXR, "rev-2")
	setXRConditions(&updatedXR, "True", now.Add(-time.Hour), "True", now.Add(-time.Hour))

	pendingXR := xrNamed("ns", "p1")
	xp.SetCompositionRevisionRef(&pendingXR, "rev-1")
	setXRConditions(&pendingXR, "False", now.Add(-time.Minute), "False", now.Add(-time.Minute))

	in = observedHealth(cr, waveState, []unstructured.Unstructured{updatedXR, pendingXR}, "rev-2")
	if in.WaveFailed || in.WavesComplete {
		t.Fatalf("pending XRs on rev-1: waveFailed=%t complete=%t", in.WaveFailed, in.WavesComplete)
	}
}

func TestPromoteWaveFailureSetsPhaseBeforePauseAndRecordsEvent(t *testing.T) {
	t.Parallel()
	scheme := runtime.NewScheme()
	if err := rolloutsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	patchErr := errors.New("webhook rejected patch")
	cl := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
			return patchErr
		},
	}).Build()

	rec := record.NewFakeRecorder(4)
	r := &CompositionRolloutReconciler{Client: cl, Recorder: rec, FieldManager: "xr-rollout-controller"}
	cr := &rolloutsv1alpha1.CompositionRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "team"},
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			Waves: rolloutsv1alpha1.WaveSpec{BatchSize: intstr.FromString("100%"), MaxConcurrentUpdates: 2},
		},
	}
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Composition: "db.example.org",
		Phase:       rolloutsv1alpha1.PhasePromoting,
	}
	u := xrNamed("ns", "a")
	u.SetGroupVersionKind(schema.GroupVersionKind{Group: "example.org", Version: "v1", Kind: "XDatabase"})
	u.SetUID(types.UID("uid-a"))

	fleet := observeManaged([]unstructured.Unstructured{u}, state, "rev-2", false)
	if err := r.promoteWave(context.Background(), localClients(r), cr, rolloutsv1alpha1.CompositionTarget{Name: "db.example.org"}, state, fleet, "rev-2", rolloutForest{}); err != nil {
		t.Fatalf("promoteWave: %v", err)
	}
	if state.Phase != rolloutsv1alpha1.PhasePaused || state.PhaseBeforePause != rolloutsv1alpha1.PhasePromoting {
		t.Fatalf("state = (%s, before=%s), want (Paused, Promoting)", state.Phase, state.PhaseBeforePause)
	}
	select {
	case <-rec.Events:
	default:
		t.Fatal("expected RolloutPaused event")
	}
}

func TestPauseWithReasonAndClearIdlePause(t *testing.T) {
	t.Parallel()
	active := &rolloutsv1alpha1.CompositionRolloutState{Phase: rolloutsv1alpha1.PhaseSoaking}
	pauseWithReason(active, rolloutsv1alpha1.PauseReasonSuspended, "spec.suspend is true")
	if active.Phase != rolloutsv1alpha1.PhasePaused || active.PhaseBeforePause != rolloutsv1alpha1.PhaseSoaking {
		t.Fatalf("active state = %#v", active)
	}
	clearIdlePause(active, rolloutsv1alpha1.PauseReasonSuspended)
	if active.Phase != rolloutsv1alpha1.PhasePaused {
		t.Fatalf("non-idle paused rollout should require Resume, got %s", active.Phase)
	}

	idle := &rolloutsv1alpha1.CompositionRolloutState{Phase: rolloutsv1alpha1.PhaseIdle}
	pauseWithReason(idle, rolloutsv1alpha1.PauseReasonSuspended, "spec.suspend is true")
	if idle.Phase != rolloutsv1alpha1.PhasePaused || idle.PhaseBeforePause != rolloutsv1alpha1.PhaseIdle {
		t.Fatalf("idle paused state = %#v", idle)
	}
	clearIdlePause(idle, rolloutsv1alpha1.PauseReasonSuspended)
	if idle.Phase != rolloutsv1alpha1.PhaseIdle || idle.PhaseBeforePause != "" || idle.PauseReason != nil {
		t.Fatalf("cleared idle state = %#v", idle)
	}
}

func TestFinalizeStatusSkipsWebhooksOnStatusUpdateError(t *testing.T) {
	t.Parallel()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	scheme := runtime.NewScheme()
	if err := rolloutsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	cr := &rolloutsv1alpha1.CompositionRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "team"},
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			Notifications: []rolloutsv1alpha1.Notification{{
				URL: srv.URL,
			}},
		},
		Status: rolloutsv1alpha1.CompositionRolloutStatus{
			Rollouts: []rolloutsv1alpha1.CompositionRolloutState{{
				Composition: "db.example.org",
				Phase:       rolloutsv1alpha1.PhaseSoaking,
			}},
		},
	}
	before := cr.Status.DeepCopy()
	before.Rollouts[0].Phase = rolloutsv1alpha1.PhaseCanarying
	cl := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cr).WithObjects(cr).WithInterceptorFuncs(interceptor.Funcs{
		SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
			return errors.New("optimistic lock conflict")
		},
	}).Build()

	r := &CompositionRolloutReconciler{Client: cl, Recorder: record.NewFakeRecorder(4)}
	cc := clusterClients{client: cl, recorder: r.Recorder, cluster: "local", environment: "dev"}
	if err := r.finalizeStatus(context.Background(), cc, cr, before); err == nil {
		t.Fatal("expected status update error")
	}
	if hits.Load() != 0 {
		t.Fatalf("webhook fired %d times despite failed status write", hits.Load())
	}
}

func TestSourceRevisionRefreshesOnNewCycleAndBreaksTiesDeterministically(t *testing.T) {
	t.Parallel()
	revs := map[string]int64{"rev-a": 1, "rev-b": 1, "rev-3": 3}
	a := xrNamed("ns", "a")
	xp.SetCompositionRevisionRef(&a, "rev-b")
	b := xrNamed("ns", "b")
	xp.SetCompositionRevisionRef(&b, "rev-a")

	got := managedSourceRevision([]unstructured.Unstructured{a, b}, revs)
	if got.Name != "rev-a" {
		t.Fatalf("tie-break = %q, want rev-a", got.Name)
	}

	r := &CompositionRolloutReconciler{Recorder: record.NewFakeRecorder(4)}
	on := true
	one := int32(1)
	cr := &rolloutsv1alpha1.CompositionRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "team"},
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			DryRun: &on,
			Canary: rolloutsv1alpha1.CanarySpec{Strategy: rolloutsv1alpha1.CanaryStrategyCount, Count: &one},
		},
	}
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Composition:    "db.example.org",
		Phase:          rolloutsv1alpha1.PhaseCompleted,
		SourceRevision: rolloutsv1alpha1.RevisionInfo{Name: "rev-0", Revision: 0},
	}
	out := rollout.Output{Phase: rolloutsv1alpha1.PhaseCanarying, StartRollout: true}
	fleet := observeManaged([]unstructured.Unstructured{a, b}, state, "rev-3", true)
	if err := r.applyTransition(context.Background(), localClients(r), cr, rolloutsv1alpha1.CompositionTarget{Name: "db.example.org"}, state, out, nil, fleet, revisionRecord{name: "rev-3", revision: 3, revisions: revs}, rolloutForest{}); err != nil {
		t.Fatalf("applyTransition: %v", err)
	}
	if state.SourceRevision.Name != "rev-a" {
		t.Fatalf("SourceRevision = %#v, want refreshed rev-a", state.SourceRevision)
	}
}

func TestEnqueueCompositionMatchesAPIGroupsWithoutDynamicGet(t *testing.T) {
	t.Parallel()
	scheme := runtime.NewScheme()
	if err := rolloutsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	cr := &rolloutsv1alpha1.CompositionRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "rollout-payments"},
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			APIGroups: []rolloutsv1alpha1.APIGroupTarget{{Name: "payments.example.org"}},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cr).Build()
	r := &CompositionRolloutReconciler{Client: cl}
	cc := clusterClients{client: cl, dynamic: nil} // nil dynamic proves no GET is attempted

	comp := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "apiextensions.crossplane.io/v1",
		"kind":       "Composition",
		"metadata":   map[string]interface{}{"name": "platformdb"},
		"spec": map[string]interface{}{
			"compositeTypeRef": map[string]interface{}{
				"apiVersion": "payments.example.org/v1",
				"kind":       "XDatabase",
			},
		},
	}}
	reqs := r.requestsForCompositionWithGroup(context.Background(), cc, comp.GetName(), "payments.example.org")
	if len(reqs) != 1 || reqs[0].Name != "rollout-payments" {
		t.Fatalf("requests = %#v, want [rollout-payments]", reqs)
	}
}

type fakeCluster struct {
	cluster.Cluster
	cfg *rest.Config
}

func (f *fakeCluster) GetConfig() *rest.Config { return f.cfg }

func TestSpokeDynamicReusesClientPerClusterInstance(t *testing.T) {
	t.Parallel()
	rr := &RemoteReconciler{}
	c1 := &fakeCluster{cfg: &rest.Config{Host: "https://spoke-a.invalid"}}
	d1, err := rr.dynamicFor("spoke-a", c1)
	if err != nil {
		t.Fatalf("first dynamicFor: %v", err)
	}
	d2, err := rr.dynamicFor("spoke-a", c1)
	if err != nil {
		t.Fatalf("second dynamicFor: %v", err)
	}
	if d1 != d2 {
		t.Fatal("expected cached dynamic client for identical cluster instance")
	}
	c2 := &fakeCluster{cfg: &rest.Config{Host: "https://spoke-a-rotated.invalid"}}
	d3, err := rr.dynamicFor("spoke-a", c2)
	if err != nil {
		t.Fatalf("rotated dynamicFor: %v", err)
	}
	if d3 == d1 {
		t.Fatal("expected fresh dynamic client when cluster instance changed")
	}
}
