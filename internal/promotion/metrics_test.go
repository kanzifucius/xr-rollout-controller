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

package promotion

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

func TestDeletedPipelineRemovesHopGauges(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := rolloutsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	count := func() int {
		t.Helper()
		n, err := testutil.GatherAndCount(crmetrics.Registry, "xr_rollout_promotion_hops")
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	before := count()
	r := &PromoterReconciler{Local: fake.NewClientBuilder().WithScheme(scheme).Build()}
	req := ctrl.Request{NamespacedName: client.ObjectKey{Name: "deleted-pipeline"}}
	r.recordMetrics(req.Name, []rolloutsv1alpha1.PromotionHopStatus{{
		From: fromCluster, To: toCluster, Composition: testComposition, Action: ActionRecorded, Reason: ReasonAlreadyWritten,
	}}, nil)
	if got := count() - before; got != 1 {
		t.Fatalf("hop gauges before deletion = %d, want 1", got)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if got := count() - before; got != 0 {
		t.Fatalf("hop gauges after deletion = %d, want 0", got)
	}
}
