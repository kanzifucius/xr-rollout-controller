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

package notify

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

func TestWantsEmptyStagesMatchEveryPhase(t *testing.T) {
	t.Parallel()
	phases := []rolloutsv1alpha1.NotificationStage{
		rolloutsv1alpha1.NotificationStageIdle,
		rolloutsv1alpha1.NotificationStageCanarying,
		rolloutsv1alpha1.NotificationStageSoaking,
		rolloutsv1alpha1.NotificationStageAwaitingApproval,
		rolloutsv1alpha1.NotificationStagePromoting,
		rolloutsv1alpha1.NotificationStagePaused,
		rolloutsv1alpha1.NotificationStageCompleted,
		rolloutsv1alpha1.NotificationStageAborted,
	}
	for _, stage := range phases {
		if !Wants(nil, stage) {
			t.Fatalf("empty stages should match %s", stage)
		}
	}
	if Wants(nil, rolloutsv1alpha1.NotificationStageWave) {
		t.Fatal("empty stages should not match wave progress")
	}
	if Wants(nil, rolloutsv1alpha1.NotificationStageTrigger) {
		t.Fatal("empty stages should not match an acknowledged trigger")
	}
}

func TestWantsStageFilter(t *testing.T) {
	t.Parallel()
	stages := []rolloutsv1alpha1.NotificationStage{
		rolloutsv1alpha1.NotificationStageSoaking,
		rolloutsv1alpha1.NotificationStageWave,
		rolloutsv1alpha1.NotificationStageTrigger,
	}
	if !Wants(stages, rolloutsv1alpha1.NotificationStageSoaking) {
		t.Fatal("listed phase should match")
	}
	if Wants(stages, rolloutsv1alpha1.NotificationStageCanarying) {
		t.Fatal("unlisted phase should not match")
	}
	if !Wants(stages, rolloutsv1alpha1.NotificationStageWave) {
		t.Fatal("listed wave should match")
	}
	if !Wants(stages, rolloutsv1alpha1.NotificationStageTrigger) {
		t.Fatal("listed trigger should match")
	}
	if Wants([]rolloutsv1alpha1.NotificationStage{rolloutsv1alpha1.NotificationStageWave}, rolloutsv1alpha1.NotificationStagePromoting) {
		t.Fatal("wave-only filter should not match a phase change")
	}
}

func TestDeliveriesPhaseWaveAndTrigger(t *testing.T) {
	t.Parallel()
	now := metav1.Now()
	before := []rolloutsv1alpha1.CompositionRolloutState{{
		Composition: "db",
		Phase:       rolloutsv1alpha1.PhasePromoting,
		TargetRevision: rolloutsv1alpha1.RevisionInfo{
			Name:     "db-1",
			Revision: 1,
		},
		Canary: &rolloutsv1alpha1.CanaryStatus{
			Selected:  []rolloutsv1alpha1.XRRef{{Name: "a"}, {Name: "b"}},
			Healthy:   2,
			Unhealthy: 0,
		},
		Wave: &rolloutsv1alpha1.WaveStatus{Current: 1, Total: 4},
		AcknowledgedTriggers: []rolloutsv1alpha1.AcknowledgedTrigger{{
			Action:   rolloutsv1alpha1.TriggerStart,
			Revision: "db-1",
			Outcome:  "Applied",
		}},
	}}
	ack := rolloutsv1alpha1.AcknowledgedTrigger{
		Action:         rolloutsv1alpha1.TriggerApprove,
		Revision:       "db-1",
		Actor:          "ada",
		Outcome:        "Applied",
		AcknowledgedAt: &now,
	}
	after := []rolloutsv1alpha1.CompositionRolloutState{{
		Composition: "db",
		Phase:       rolloutsv1alpha1.PhasePaused,
		TargetRevision: rolloutsv1alpha1.RevisionInfo{
			Name:     "db-1",
			Revision: 1,
		},
		PauseReason: &rolloutsv1alpha1.PauseReason{Reason: "WaveUnhealthy", Message: "wave failed"},
		Canary: &rolloutsv1alpha1.CanaryStatus{
			Selected:  []rolloutsv1alpha1.XRRef{{Name: "a"}, {Name: "b"}},
			Healthy:   1,
			Unhealthy: 1,
		},
		Wave:                 &rolloutsv1alpha1.WaveStatus{Current: 2, Total: 4},
		AcknowledgedTriggers: append(append([]rolloutsv1alpha1.AcknowledgedTrigger{}, before[0].AcknowledgedTriggers...), ack),
	}}

	got := Deliveries(before, after)
	if len(got) != 3 {
		t.Fatalf("deliveries = %d, want phase, wave, and trigger", len(got))
	}
	if got[0].Stage != rolloutsv1alpha1.NotificationStagePaused || got[0].PreviousPhase != rolloutsv1alpha1.PhasePromoting {
		t.Fatalf("phase delivery = %+v", got[0])
	}
	if got[0].Trigger != nil {
		t.Fatal("phase delivery should not carry a trigger")
	}
	if got[0].CanarySelected != 2 || got[0].CanaryHealthy != 1 || got[0].CanaryUnhealthy != 1 {
		t.Fatalf("canary counts = %d/%d/%d", got[0].CanarySelected, got[0].CanaryHealthy, got[0].CanaryUnhealthy)
	}
	if got[1].Stage != rolloutsv1alpha1.NotificationStageWave || got[1].WaveCurrent != 2 || got[1].WaveTotal != 4 {
		t.Fatalf("wave delivery = %+v", got[1])
	}
	if got[2].Stage != rolloutsv1alpha1.NotificationStageTrigger || got[2].Trigger == nil || got[2].Trigger.Action != rolloutsv1alpha1.TriggerApprove {
		t.Fatalf("trigger delivery = %+v", got[2])
	}
	if got[2].PreviousPhase != rolloutsv1alpha1.PhasePromoting || got[2].Phase != rolloutsv1alpha1.PhasePaused {
		t.Fatalf("trigger phases = %s -> %s", got[2].PreviousPhase, got[2].Phase)
	}
}

func TestDeliveriesCarryCycleChange(t *testing.T) {
	t.Parallel()
	meta := map[string]string{"service": "payments", "env": "dev"}
	before := []rolloutsv1alpha1.CompositionRolloutState{{
		Composition: "db",
		Phase:       rolloutsv1alpha1.PhasePromoting,
		Wave:        &rolloutsv1alpha1.WaveStatus{Current: 1, Total: 4},
	}}
	after := []rolloutsv1alpha1.CompositionRolloutState{{
		Composition:  "db",
		Phase:        rolloutsv1alpha1.PhasePaused,
		ChangeNumber: "CHG0012345",
		Metadata:     meta,
		Wave:         &rolloutsv1alpha1.WaveStatus{Current: 2, Total: 4},
		AcknowledgedTriggers: []rolloutsv1alpha1.AcknowledgedTrigger{{
			Action:   rolloutsv1alpha1.TriggerApprove,
			Revision: "db-1",
			Outcome:  "Applied",
		}},
	}}
	got := Deliveries(before, after)
	if len(got) != 3 {
		t.Fatalf("deliveries = %d, want phase, wave, and trigger", len(got))
	}
	for i := range got {
		if got[i].ChangeNumber != "CHG0012345" {
			t.Fatalf("delivery %d changeNumber = %q", i, got[i].ChangeNumber)
		}
		if !reflect.DeepEqual(got[i].Metadata, meta) {
			t.Fatalf("delivery %d metadata = %#v", i, got[i].Metadata)
		}
	}
	meta["service"] = "changed"
	if got[0].Metadata["service"] != "payments" {
		t.Fatalf("metadata = %#v, want a copy", got[0].Metadata)
	}
}

func TestDeliveriesSkipsUnchangedAndWaveDecrease(t *testing.T) {
	t.Parallel()
	state := rolloutsv1alpha1.CompositionRolloutState{
		Composition: "db",
		Phase:       rolloutsv1alpha1.PhasePromoting,
		Wave:        &rolloutsv1alpha1.WaveStatus{Current: 2, Total: 4},
	}
	if got := Deliveries([]rolloutsv1alpha1.CompositionRolloutState{state}, []rolloutsv1alpha1.CompositionRolloutState{state}); len(got) != 0 {
		t.Fatalf("unchanged deliveries = %d", len(got))
	}
	reset := state
	if reset.Wave != nil {
		reset.Wave.Current = 0
	}
	if got := Deliveries([]rolloutsv1alpha1.CompositionRolloutState{state}, []rolloutsv1alpha1.CompositionRolloutState{reset}); len(got) != 0 {
		t.Fatalf("wave decrease deliveries = %d", len(got))
	}
}

func TestDeliveriesFirstIdle(t *testing.T) {
	t.Parallel()
	got := Deliveries(nil, []rolloutsv1alpha1.CompositionRolloutState{{
		Composition: "db",
		Phase:       rolloutsv1alpha1.PhaseIdle,
	}})
	if len(got) != 1 || got[0].Stage != rolloutsv1alpha1.NotificationStageIdle || got[0].PreviousPhase != "" {
		t.Fatalf("first idle = %+v", got)
	}
}

func TestPayloadIncludesRolloutFields(t *testing.T) {
	t.Parallel()
	body, err := Payload("team-payments", "acc", "acceptance", Delivery{
		Stage:           rolloutsv1alpha1.NotificationStagePaused,
		Composition:     "db",
		PreviousPhase:   rolloutsv1alpha1.PhaseSoaking,
		Phase:           rolloutsv1alpha1.PhasePaused,
		PauseReason:     &rolloutsv1alpha1.PauseReason{Reason: "CanaryUnhealthy", Message: "canary failed"},
		TargetRevision:  rolloutsv1alpha1.RevisionInfo{Name: "db-4", Revision: 4},
		CanarySelected:  2,
		CanaryHealthy:   1,
		CanaryUnhealthy: 1,
		WaveCurrent:     0,
		WaveTotal:       3,
	})
	if err != nil {
		t.Fatalf("payload: %v", err)
	}
	dec := json.NewDecoder(strings.NewReader(string(body)))
	dec.DisallowUnknownFields()
	var got payloadView
	if err := dec.Decode(&got); err != nil {
		t.Fatalf("decode: %v body=%s", err, body)
	}
	if got.Rollout != "team-payments" || got.Composition != "db" || got.Cluster != "acc" || got.Environment != "acceptance" {
		t.Fatalf("identity = %+v", got)
	}
	if got.TargetRevision.Name != "db-4" || got.TargetRevision.Revision != 4 {
		t.Fatalf("revision = %+v", got.TargetRevision)
	}
	if got.PreviousPhase != "Soaking" || got.Phase != "Paused" || got.Stage != "Paused" {
		t.Fatalf("phases = %s %s %s", got.PreviousPhase, got.Phase, got.Stage)
	}
	if got.PauseReason == nil || got.PauseReason.Reason != "CanaryUnhealthy" || got.PauseReason.Message != "canary failed" {
		t.Fatalf("pause = %+v", got.PauseReason)
	}
	if got.Canary.Selected != 2 || got.Canary.Healthy != 1 || got.Canary.Unhealthy != 1 {
		t.Fatalf("canary = %+v", got.Canary)
	}
	if got.Wave.Current != 0 || got.Wave.Total != 3 {
		t.Fatalf("wave = %+v", got.Wave)
	}
	if got.Trigger != nil {
		t.Fatal("phase payload should omit the trigger")
	}
}

func TestPayloadIncludesTriggerWhenAcknowledged(t *testing.T) {
	t.Parallel()
	body, err := Payload("team-payments", "", "dev", Delivery{
		Stage:         rolloutsv1alpha1.NotificationStageTrigger,
		Composition:   "db",
		PreviousPhase: rolloutsv1alpha1.PhaseAwaitingApproval,
		Phase:         rolloutsv1alpha1.PhasePromoting,
		Trigger: &rolloutsv1alpha1.AcknowledgedTrigger{
			Action:   rolloutsv1alpha1.TriggerApprove,
			Revision: "db-4",
			Actor:    "ada",
			Outcome:  "Applied",
		},
	})
	if err != nil {
		t.Fatalf("payload: %v", err)
	}
	dec := json.NewDecoder(strings.NewReader(string(body)))
	dec.DisallowUnknownFields()
	var got payloadView
	if err := dec.Decode(&got); err != nil {
		t.Fatalf("decode: %v body=%s", err, body)
	}
	if got.Trigger == nil || got.Trigger.Action != "Approve" || got.Trigger.Revision != "db-4" || got.Trigger.Actor != "ada" || got.Trigger.Outcome != "Applied" {
		t.Fatalf("trigger = %+v", got.Trigger)
	}
	if got.Stage != "Trigger" || got.Cluster != "" || got.Environment != "dev" {
		t.Fatalf("stage payload = %+v", got)
	}
	if got.ChangeNumber != "" || got.Metadata != nil {
		t.Fatalf("empty cycle = %q %#v", got.ChangeNumber, got.Metadata)
	}
}

func TestPayloadIncludesCycleChangeOnEveryEvent(t *testing.T) {
	t.Parallel()
	meta := map[string]string{"service": "payments"}
	body, err := Payload("team-payments", "", "dev", Delivery{
		Stage:         rolloutsv1alpha1.NotificationStageSoaking,
		Composition:   "db",
		PreviousPhase: rolloutsv1alpha1.PhaseCanarying,
		Phase:         rolloutsv1alpha1.PhaseSoaking,
		ChangeNumber:  "CHG0012345",
		Metadata:      meta,
	})
	if err != nil {
		t.Fatalf("payload: %v", err)
	}
	dec := json.NewDecoder(strings.NewReader(string(body)))
	dec.DisallowUnknownFields()
	var got payloadView
	if err := dec.Decode(&got); err != nil {
		t.Fatalf("decode: %v body=%s", err, body)
	}
	if got.ChangeNumber != "CHG0012345" || !reflect.DeepEqual(got.Metadata, meta) {
		t.Fatalf("cycle = %q %#v", got.ChangeNumber, got.Metadata)
	}
	if strings.Contains(string(body), `"trigger"`) {
		t.Fatalf("phase body included a trigger: %s", body)
	}
}

func TestPostAuthAndSingleAttempt(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		kind   rolloutsv1alpha1.NotificationAuthType
		secret *corev1.Secret
		check  func(t *testing.T, r *http.Request)
	}{
		{
			name: "none",
			kind: rolloutsv1alpha1.NotificationAuthNone,
			check: func(t *testing.T, r *http.Request) {
				t.Helper()
				if got := r.Header.Get("Authorization"); got != "" {
					t.Fatalf("Authorization = %q", got)
				}
			},
		},
		{
			name: "bearer",
			kind: rolloutsv1alpha1.NotificationAuthBearer,
			secret: &corev1.Secret{Data: map[string][]byte{
				"token": []byte("s3cret"),
			}},
			check: func(t *testing.T, r *http.Request) {
				t.Helper()
				if got := r.Header.Get("Authorization"); got != "Bearer s3cret" {
					t.Fatalf("Authorization = %q", got)
				}
			},
		},
		{
			name: "header",
			kind: rolloutsv1alpha1.NotificationAuthHeader,
			secret: &corev1.Secret{Data: map[string][]byte{
				"X-Team": []byte("payments"),
				"X-Env":  []byte("dev"),
			}},
			check: func(t *testing.T, r *http.Request) {
				t.Helper()
				if r.Header.Get("X-Team") != "payments" || r.Header.Get("X-Env") != "dev" {
					t.Fatalf("headers = %v", r.Header)
				}
			},
		},
		{
			name: "basic",
			kind: rolloutsv1alpha1.NotificationAuthBasic,
			secret: &corev1.Secret{Data: map[string][]byte{
				"username": []byte("ada"),
				"password": []byte("p@ss"),
			}},
			check: func(t *testing.T, r *http.Request) {
				t.Helper()
				user, pass, ok := r.BasicAuth()
				if !ok || user != "ada" || pass != "p@ss" {
					t.Fatalf("basic = %q %q %v", user, pass, ok)
				}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				if r.Method != http.MethodPost {
					t.Errorf("method = %s", r.Method)
				}
				if r.Header.Get("Content-Type") != "application/json" {
					t.Errorf("content type = %s", r.Header.Get("Content-Type"))
				}
				tc.check(t, r)
				w.WriteHeader(http.StatusNoContent)
			}))
			t.Cleanup(srv.Close)
			if err := Post(context.Background(), NewClient(), srv.URL, []byte(`{"phase":"Idle"}`), tc.kind, tc.secret); err != nil {
				t.Fatalf("post: %v", err)
			}
			if hits.Load() != 1 {
				t.Fatalf("hits = %d", hits.Load())
			}
		})
	}
}

func TestPostDoesNotRetryOnFailure(t *testing.T) {
	t.Parallel()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		http.Error(w, "no", http.StatusBadGateway)
	}))
	t.Cleanup(srv.Close)
	err := Post(context.Background(), NewClient(), srv.URL, []byte(`{}`), rolloutsv1alpha1.NotificationAuthNone, nil)
	if err == nil || !strings.Contains(err.Error(), "502") {
		t.Fatalf("err = %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("hits = %d", hits.Load())
	}
}

func TestPostTimeout(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(200 * time.Millisecond)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	client := NewClient()
	client.Timeout = 20 * time.Millisecond
	err := Post(context.Background(), client, srv.URL, []byte(`{}`), rolloutsv1alpha1.NotificationAuthNone, nil)
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("err = %v", err)
	}
}

func TestPostDoesNotFollowRedirect(t *testing.T) {
	t.Parallel()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path == "/next" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.Redirect(w, r, "/next", http.StatusFound)
	}))
	t.Cleanup(srv.Close)
	err := Post(context.Background(), NewClient(), srv.URL, []byte(`{}`), rolloutsv1alpha1.NotificationAuthNone, nil)
	if err == nil || !strings.Contains(err.Error(), "302") {
		t.Fatalf("err = %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("hits = %d", hits.Load())
	}
}

func TestPostRejectsUserInfoAndMissingCredential(t *testing.T) {
	t.Parallel()
	if err := Post(context.Background(), NewClient(), "https://ada:s3cret@example.com/hook", []byte(`{}`), rolloutsv1alpha1.NotificationAuthNone, nil); err == nil {
		t.Fatal("user info should be rejected")
	}
	err := Post(context.Background(), NewClient(), "https://example.com/hook", []byte(`{}`), rolloutsv1alpha1.NotificationAuthBearer, &corev1.Secret{})
	if err == nil || !strings.Contains(err.Error(), "token") {
		t.Fatalf("err = %v", err)
	}
}

type payloadView struct {
	Rollout        string `json:"rollout"`
	Composition    string `json:"composition"`
	TargetRevision struct {
		Name     string `json:"name"`
		Revision int64  `json:"revision"`
	} `json:"targetRevision"`
	PreviousPhase string `json:"previousPhase"`
	Phase         string `json:"phase"`
	PauseReason   *struct {
		Reason  string `json:"reason"`
		Message string `json:"message"`
	} `json:"pauseReason"`
	Cluster     string `json:"cluster"`
	Environment string `json:"environment"`
	Canary      struct {
		Selected  int32 `json:"selected"`
		Healthy   int32 `json:"healthy"`
		Unhealthy int32 `json:"unhealthy"`
	} `json:"canary"`
	Wave struct {
		Current int32 `json:"current"`
		Total   int32 `json:"total"`
	} `json:"wave"`
	ChangeNumber string            `json:"changeNumber,omitempty"`
	Metadata     map[string]string `json:"metadata,omitempty"`
	Trigger      *struct {
		Action   string `json:"action"`
		Revision string `json:"revision"`
		Actor    string `json:"actor"`
		Outcome  string `json:"outcome"`
	} `json:"trigger"`
	Stage string `json:"stage"`
}
