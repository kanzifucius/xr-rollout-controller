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
	"os"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/notify"
)

const (
	serviceAccountNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
	notificationMissLimit       = 512
)

// ServiceAccountNamespace reads the in-cluster namespace file.
// An empty result means the file is absent.
func ServiceAccountNamespace() string {
	raw, err := os.ReadFile(serviceAccountNamespaceFile)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(raw))
}

// deliverNotifications posts one request per matching event.
// A failure is recorded on status. It is not retried and does not pause the rollout.
func (r *CompositionRolloutReconciler) deliverNotifications(
	ctx context.Context,
	cl client.Client,
	recorder record.EventRecorder,
	cluster, environment string,
	before []rolloutsv1alpha1.CompositionRolloutState,
	cr *rolloutsv1alpha1.CompositionRollout,
) {
	if cr == nil || len(cr.Spec.Notifications) == 0 {
		return
	}
	logger := log.FromContext(ctx)
	for _, delivery := range notify.Deliveries(before, cr.Status.Rollouts) {
		body, err := notify.Payload(cr.Name, cluster, environment, delivery)
		for i := range cr.Spec.Notifications {
			n := cr.Spec.Notifications[i]
			if !notify.Wants(n.Stages, delivery.Stage) {
				continue
			}
			postErr := err
			if postErr == nil {
				postErr = r.postNotification(ctx, cl, n, body)
			}
			if postErr != nil {
				msg := notificationMissMessage(postErr)
				upsertNotificationMiss(cr, rolloutsv1alpha1.NotificationMiss{
					URL:         n.URL,
					Composition: delivery.Composition,
					Stage:       delivery.Stage,
					Message:     msg,
					RecordedAt:  metav1.Now(),
				})
				logger.Info("notification missed", "url", n.URL, "composition", delivery.Composition, "stage", delivery.Stage, "error", msg)
				if recorder != nil {
					recorder.Eventf(cr, "Warning", "NotificationMissed", "notification %s for %s %s: %s", n.URL, delivery.Composition, delivery.Stage, msg)
				}
				continue
			}
			clearNotificationMiss(cr, n.URL, delivery.Composition, delivery.Stage)
		}
	}
}

func (r *CompositionRolloutReconciler) postNotification(ctx context.Context, cl client.Client, n rolloutsv1alpha1.Notification, body []byte) error {
	kind := rolloutsv1alpha1.NotificationAuthNone
	var ref *rolloutsv1alpha1.NotificationSecretReference
	if n.Auth != nil {
		if n.Auth.Type != "" {
			kind = n.Auth.Type
		}
		ref = n.Auth.SecretRef
	}
	secret, err := r.notificationSecret(ctx, cl, kind, ref)
	if err != nil {
		return err
	}
	return notify.Post(ctx, r.HTTPClient, n.URL, body, kind, secret)
}

func (r *CompositionRolloutReconciler) notificationSecret(
	ctx context.Context,
	cl client.Client,
	kind rolloutsv1alpha1.NotificationAuthType,
	ref *rolloutsv1alpha1.NotificationSecretReference,
) (*corev1.Secret, error) {
	switch kind {
	case "", rolloutsv1alpha1.NotificationAuthNone:
		return nil, nil
	case rolloutsv1alpha1.NotificationAuthBearer,
		rolloutsv1alpha1.NotificationAuthHeader,
		rolloutsv1alpha1.NotificationAuthBasic:
		if ref == nil || ref.Name == "" {
			return nil, fmt.Errorf("notification secretRef.name is required")
		}
		ns := ref.Namespace
		if ns == "" {
			ns = r.Namespace
		}
		if ns == "" {
			return nil, fmt.Errorf("notification secret namespace is empty")
		}
		if r.Namespace != "" && ns != r.Namespace {
			return nil, fmt.Errorf("notification secret %s/%s is not in namespace %s", ns, ref.Name, r.Namespace)
		}
		secret := &corev1.Secret{}
		if err := cl.Get(ctx, client.ObjectKey{Namespace: ns, Name: ref.Name}, secret); err != nil {
			return nil, fmt.Errorf("read notification secret %s/%s: %w", ns, ref.Name, err)
		}
		return secret, nil
	default:
		return nil, impossibleNotificationAuth(kind)
	}
}

type neverNotificationAuth struct{}

func impossibleNotificationAuth(kind rolloutsv1alpha1.NotificationAuthType) error {
	switch kind {
	case rolloutsv1alpha1.NotificationAuthNone,
		rolloutsv1alpha1.NotificationAuthBearer,
		rolloutsv1alpha1.NotificationAuthHeader,
		rolloutsv1alpha1.NotificationAuthBasic:
		return nil
	default:
		var n neverNotificationAuth
		_ = n
		return fmt.Errorf("notification auth %q is unknown", kind)
	}
}

func notificationMissMessage(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	if len(msg) > notificationMissLimit {
		msg = msg[:notificationMissLimit]
	}
	return msg
}

func upsertNotificationMiss(cr *rolloutsv1alpha1.CompositionRollout, miss rolloutsv1alpha1.NotificationMiss) {
	for i := range cr.Status.NotificationMisses {
		existing := &cr.Status.NotificationMisses[i]
		if existing.URL == miss.URL && existing.Composition == miss.Composition && existing.Stage == miss.Stage {
			*existing = miss
			return
		}
	}
	cr.Status.NotificationMisses = append(cr.Status.NotificationMisses, miss)
}

func clearNotificationMiss(cr *rolloutsv1alpha1.CompositionRollout, url, composition string, stage rolloutsv1alpha1.NotificationStage) {
	kept := make([]rolloutsv1alpha1.NotificationMiss, 0, len(cr.Status.NotificationMisses))
	for _, miss := range cr.Status.NotificationMisses {
		if miss.URL == url && miss.Composition == composition && miss.Stage == stage {
			continue
		}
		kept = append(kept, miss)
	}
	if len(kept) == 0 {
		cr.Status.NotificationMisses = nil
		return
	}
	cr.Status.NotificationMisses = kept
}

func cloneRolloutStates(in []rolloutsv1alpha1.CompositionRolloutState) []rolloutsv1alpha1.CompositionRolloutState {
	if len(in) == 0 {
		return nil
	}
	out := make([]rolloutsv1alpha1.CompositionRolloutState, len(in))
	for i := range in {
		in[i].DeepCopyInto(&out[i])
	}
	return out
}
