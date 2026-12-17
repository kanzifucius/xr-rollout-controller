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
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/notify"
)

func TestDeliverNotificationsPostsPhaseOnce(t *testing.T) {
	t.Parallel()
	var hits atomic.Int32
	var body []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		var err error
		body, err = io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	cr := notificationRollout(srv.URL, nil)
	cr.Status.Rollouts = []rolloutsv1alpha1.CompositionRolloutState{{
		Composition:    "db",
		Phase:          rolloutsv1alpha1.PhaseCanarying,
		TargetRevision: rolloutsv1alpha1.RevisionInfo{Name: "db-2", Revision: 2},
		Canary:         &rolloutsv1alpha1.CanaryStatus{Selected: []rolloutsv1alpha1.XRRef{{Name: "a"}}, Healthy: 1},
		Wave:           &rolloutsv1alpha1.WaveStatus{Current: 0, Total: 3},
	}}
	before := []rolloutsv1alpha1.CompositionRolloutState{{
		Composition: "db",
		Phase:       rolloutsv1alpha1.PhaseIdle,
	}}
	r := &CompositionRolloutReconciler{HTTPClient: notify.NewClient(), Namespace: "xr-rollout"}
	r.deliverNotifications(context.Background(), fakeNotifyClient(t), record.NewFakeRecorder(4), "acc", "acceptance", before, cr)

	if hits.Load() != 1 {
		t.Fatalf("hits = %d", hits.Load())
	}
	if cr.Status.Rollouts[0].Phase != rolloutsv1alpha1.PhaseCanarying {
		t.Fatalf("phase = %s", cr.Status.Rollouts[0].Phase)
	}
	if len(cr.Status.NotificationMisses) != 0 {
		t.Fatalf("misses = %+v", cr.Status.NotificationMisses)
	}
	var got struct {
		Rollout       string `json:"rollout"`
		Composition   string `json:"composition"`
		PreviousPhase string `json:"previousPhase"`
		Phase         string `json:"phase"`
		Cluster       string `json:"cluster"`
		Environment   string `json:"environment"`
		Stage         string `json:"stage"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Rollout != "team-payments" || got.Composition != "db" || got.PreviousPhase != "Idle" || got.Phase != "Canarying" || got.Cluster != "acc" || got.Environment != "acceptance" || got.Stage != "Canarying" {
		t.Fatalf("body = %+v", got)
	}
}

func TestDeliverNotificationsRecordsMissWithoutPauseOrRetry(t *testing.T) {
	t.Parallel()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := hits.Add(1)
		if n == 1 {
			http.Error(w, "token=s3cret", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	cr := notificationRollout(srv.URL, nil)
	cr.Spec.Notifications[0].Stages = []rolloutsv1alpha1.NotificationStage{rolloutsv1alpha1.NotificationStageWave}
	cr.Status.Rollouts = []rolloutsv1alpha1.CompositionRolloutState{{
		Composition: "db",
		Phase:       rolloutsv1alpha1.PhasePromoting,
		Wave:        &rolloutsv1alpha1.WaveStatus{Current: 1, Total: 4},
	}}
	before := []rolloutsv1alpha1.CompositionRolloutState{{
		Composition: "db",
		Phase:       rolloutsv1alpha1.PhasePromoting,
		Wave:        &rolloutsv1alpha1.WaveStatus{Current: 0, Total: 4},
	}}
	r := &CompositionRolloutReconciler{HTTPClient: notify.NewClient()}
	r.deliverNotifications(context.Background(), fakeNotifyClient(t), nil, "", "dev", before, cr)
	if hits.Load() != 1 {
		t.Fatalf("hits = %d", hits.Load())
	}
	if cr.Status.Rollouts[0].Phase != rolloutsv1alpha1.PhasePromoting {
		t.Fatalf("phase = %s", cr.Status.Rollouts[0].Phase)
	}
	if len(cr.Status.NotificationMisses) != 1 {
		t.Fatalf("misses = %+v", cr.Status.NotificationMisses)
	}
	miss := cr.Status.NotificationMisses[0]
	if miss.URL != srv.URL || miss.Composition != "db" || miss.Stage != rolloutsv1alpha1.NotificationStageWave || miss.Message == "" {
		t.Fatalf("miss = %+v", miss)
	}
	if containsSecret(miss.Message) {
		t.Fatalf("miss message leaked the response: %s", miss.Message)
	}

	r.deliverNotifications(context.Background(), fakeNotifyClient(t), nil, "", "dev", cr.Status.Rollouts, cr)
	if hits.Load() != 1 {
		t.Fatalf("miss was retried, hits = %d", hits.Load())
	}

	cr.Status.Rollouts[0].Wave.Current = 2
	r.deliverNotifications(context.Background(), fakeNotifyClient(t), nil, "", "dev", []rolloutsv1alpha1.CompositionRolloutState{{
		Composition: "db",
		Phase:       rolloutsv1alpha1.PhasePromoting,
		Wave:        &rolloutsv1alpha1.WaveStatus{Current: 1, Total: 4},
	}}, cr)
	if hits.Load() != 2 {
		t.Fatalf("hits = %d", hits.Load())
	}
	if len(cr.Status.NotificationMisses) != 0 {
		t.Fatalf("success should clear the miss: %+v", cr.Status.NotificationMisses)
	}
	if cr.Status.Rollouts[0].Phase != rolloutsv1alpha1.PhasePromoting {
		t.Fatalf("phase = %s", cr.Status.Rollouts[0].Phase)
	}
}

func TestDeliverNotificationsStageFilter(t *testing.T) {
	t.Parallel()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	cr := notificationRollout(srv.URL, nil)
	cr.Status.Rollouts = []rolloutsv1alpha1.CompositionRolloutState{{
		Composition: "db",
		Phase:       rolloutsv1alpha1.PhasePromoting,
		Wave:        &rolloutsv1alpha1.WaveStatus{Current: 2, Total: 4},
		AcknowledgedTriggers: []rolloutsv1alpha1.AcknowledgedTrigger{{
			Action:   rolloutsv1alpha1.TriggerApprove,
			Revision: "db-2",
			Outcome:  "Applied",
		}},
	}}
	before := []rolloutsv1alpha1.CompositionRolloutState{{
		Composition: "db",
		Phase:       rolloutsv1alpha1.PhasePromoting,
		Wave:        &rolloutsv1alpha1.WaveStatus{Current: 1, Total: 4},
	}}
	r := &CompositionRolloutReconciler{HTTPClient: notify.NewClient()}
	r.deliverNotifications(context.Background(), fakeNotifyClient(t), nil, "", "dev", before, cr)
	if hits.Load() != 0 {
		t.Fatalf("empty stages posted %d wave or trigger events", hits.Load())
	}

	cr.Spec.Notifications[0].Stages = []rolloutsv1alpha1.NotificationStage{
		rolloutsv1alpha1.NotificationStageWave,
		rolloutsv1alpha1.NotificationStageTrigger,
	}
	r.deliverNotifications(context.Background(), fakeNotifyClient(t), nil, "", "dev", before, cr)
	if hits.Load() != 2 {
		t.Fatalf("hits = %d, want wave and trigger", hits.Load())
	}
	if cr.Status.Rollouts[0].Phase != rolloutsv1alpha1.PhasePromoting {
		t.Fatalf("phase = %s", cr.Status.Rollouts[0].Phase)
	}
}

func TestDeliverNotificationsBearerAndForeignSecret(t *testing.T) {
	t.Parallel()
	var auth string
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		auth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "hook", Namespace: "xr-rollout"},
		Data:       map[string][]byte{"token": []byte("s3cret")},
	}
	cr := notificationRollout(srv.URL, &rolloutsv1alpha1.NotificationAuth{
		Type:      rolloutsv1alpha1.NotificationAuthBearer,
		SecretRef: &rolloutsv1alpha1.NotificationSecretReference{Name: "hook"},
	})
	cr.Status.Rollouts = []rolloutsv1alpha1.CompositionRolloutState{{
		Composition: "db",
		Phase:       rolloutsv1alpha1.PhaseIdle,
	}}
	r := &CompositionRolloutReconciler{HTTPClient: notify.NewClient(), Namespace: "xr-rollout"}
	r.deliverNotifications(context.Background(), fakeNotifyClient(t, secret), nil, "", "dev", nil, cr)
	if hits.Load() != 1 || auth != "Bearer s3cret" {
		t.Fatalf("hits = %d Authorization = %q", hits.Load(), auth)
	}
	if len(cr.Status.NotificationMisses) != 0 {
		t.Fatalf("misses = %+v", cr.Status.NotificationMisses)
	}

	cr.Spec.Notifications[0].Auth.SecretRef.Namespace = "other"
	cr.Status.Rollouts[0].Phase = rolloutsv1alpha1.PhaseCanarying
	r.deliverNotifications(context.Background(), fakeNotifyClient(t, secret), nil, "", "dev", []rolloutsv1alpha1.CompositionRolloutState{{
		Composition: "db",
		Phase:       rolloutsv1alpha1.PhaseIdle,
	}}, cr)
	if len(cr.Status.NotificationMisses) != 1 {
		t.Fatalf("misses = %+v", cr.Status.NotificationMisses)
	}
	if cr.Status.NotificationMisses[0].Message == "" || containsSecret(cr.Status.NotificationMisses[0].Message) {
		t.Fatalf("miss = %+v", cr.Status.NotificationMisses[0])
	}
	if cr.Status.Rollouts[0].Phase != rolloutsv1alpha1.PhaseCanarying {
		t.Fatalf("phase = %s", cr.Status.Rollouts[0].Phase)
	}
	if hits.Load() != 1 {
		t.Fatalf("foreign secret was posted, hits = %d", hits.Load())
	}
}

func TestDeliverNotificationsSkipsEmptyList(t *testing.T) {
	t.Parallel()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	cr := notificationRollout(srv.URL, nil)
	cr.Spec.Notifications = nil
	cr.Status.Rollouts = []rolloutsv1alpha1.CompositionRolloutState{{
		Composition: "db",
		Phase:       rolloutsv1alpha1.PhaseCanarying,
	}}
	r := &CompositionRolloutReconciler{HTTPClient: notify.NewClient()}
	r.deliverNotifications(context.Background(), fakeNotifyClient(t), nil, "", "dev", nil, cr)
	if hits.Load() != 0 {
		t.Fatalf("hits = %d", hits.Load())
	}
}

func notificationRollout(url string, auth *rolloutsv1alpha1.NotificationAuth) *rolloutsv1alpha1.CompositionRollout {
	return &rolloutsv1alpha1.CompositionRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "team-payments"},
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			Notifications: []rolloutsv1alpha1.Notification{{
				URL:  url,
				Auth: auth,
			}},
		},
	}
}

func fakeNotifyClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := rolloutsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("core scheme: %v", err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
}

func containsSecret(message string) bool {
	return strings.Contains(message, "s3cret") || strings.Contains(message, "token=")
}
