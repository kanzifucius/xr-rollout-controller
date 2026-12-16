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

	"github.com/prometheus/client_golang/prometheus/testutil"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

func TestRolloutGaugeLifecycle(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := rolloutsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	count := func(t *testing.T) int {
		t.Helper()
		n, err := testutil.GatherAndCount(crmetrics.Registry, "xr_rollout_canary_unhealthy")
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	for _, mode := range []string{ModeLocal, ModeHub} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			cr := rolloutForCluster("")
			cr.Name = "metrics-" + mode
			cr.Spec.Suspend = true
			cr.Spec.Compositions = append(cr.Spec.Compositions, rolloutsv1alpha1.CompositionTarget{Name: "cache"})
			if mode == ModeHub {
				cr.Spec.Cluster = "metrics-spoke"
				// Last successful discovery predates the credential failure and spec edit.
				cr.Status.GovernedCompositions = governedNames(cr.Spec.Compositions)
			}
			cl := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cr).WithObjects(cr).Build()
			r := &CompositionRolloutReconciler{Client: cl}
			if mode == ModeHub {
				// Even an unavailable credential must publish the pause and allow cleanup.
				r.remote = &RemoteReconciler{Inner: r, Clusters: &stubClusters{}, Hub: cl}
			}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cr)}
			before := count(t)
			reconcile := func(want int) {
				t.Helper()
				if _, err := r.Reconcile(ctx, req); err != nil {
					t.Fatal(err)
				}
				if got := count(t) - before; got != want {
					t.Fatalf("canary gauge series = %d, want %d", got, want)
				}
			}
			reconcile(2)
			if err := cl.Get(ctx, req.NamespacedName, cr); err != nil {
				t.Fatal(err)
			}
			cr.Spec.Compositions = cr.Spec.Compositions[:1]
			if err := cl.Update(ctx, cr); err != nil {
				t.Fatal(err)
			}
			reconcile(1)
			if err := cl.Delete(ctx, cr); err != nil {
				t.Fatal(err)
			}
			reconcile(0)
		})
	}
}
