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

package promoter

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/multicluster-runtime/pkg/multicluster"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

type selectiveWriter struct {
	failRollout string
	written     []string
}

func (w *selectiveWriter) AppendStart(_ context.Context, _ client.Client, rolloutName string, _ rolloutsv1alpha1.RolloutTrigger) error {
	if rolloutName == w.failRollout {
		return errors.New("write denied")
	}
	w.written = append(w.written, rolloutName)
	return nil
}

func TestReconcilePipelineIsolatesReadAndWriteErrorsPerHop(t *testing.T) {
	t.Parallel()
	pipeline := gatePipeline([]rolloutsv1alpha1.PromotionCluster{{Name: fromCluster}, {Name: "test"}}, nil)
	writer := &selectiveWriter{failRollout: "beta"}
	read := func(clusterName, rolloutName, _ string, _ string) (ClusterView, error) {
		if rolloutName == "alpha" && clusterName == fromCluster {
			return ClusterView{}, errors.New("api timeout")
		}
		if clusterName == fromCluster {
			return completedFrom(rolloutsv1alpha1.PhaseCompleted), nil
		}
		return readyTo(false), nil
	}
	hops, err := reconcilePipeline(context.Background(), &pipelineRun{
		pipeline: pipeline,
		source: &hopSource{
			rollouts: []string{"alpha", "beta", "gamma"},
			compositions: map[string][]string{
				"alpha": {testComposition},
				"beta":  {testComposition},
				"gamma": {testComposition},
			},
		},
		read:   read,
		writer: writer,
		clFor:  func(string) (client.Client, error) { return nil, nil },
	})
	if err == nil {
		t.Fatal("expected joined error from failing hops")
	}
	if len(hops) != 3 {
		t.Fatalf("hops = %d, want 3 (all hops recorded)", len(hops))
	}
	if hops[0].Rollout != "alpha" || hops[0].Reason != ReasonReadFailed {
		t.Fatalf("alpha hop = %#v, want ReadFailed", hops[0])
	}
	if hops[1].Rollout != "beta" || hops[1].Reason != ReasonStartWriteFailed {
		t.Fatalf("beta hop = %#v, want StartWriteFailed", hops[1])
	}
	if hops[2].Rollout != "gamma" || hops[2].Reason != ReasonAlreadyWritten {
		t.Fatalf("gamma hop = %#v, want AlreadyWritten", hops[2])
	}
	if len(writer.written) != 1 || writer.written[0] != "gamma" {
		t.Fatalf("written = %v, want [gamma]", writer.written)
	}
}

func TestWriteStatusSkipsUnchangedPipelineStatus(t *testing.T) {
	t.Parallel()
	scheme := runtime.NewScheme()
	if err := rolloutsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	pipeline := &rolloutsv1alpha1.PromotionPipeline{
		ObjectMeta: metav1.ObjectMeta{Name: "env", Generation: 2},
		Spec: rolloutsv1alpha1.PromotionPipelineSpec{
			Clusters: []rolloutsv1alpha1.PromotionCluster{{Name: fromCluster}},
		},
	}
	var updates atomic.Int32
	cl := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(pipeline).WithObjects(pipeline).WithInterceptorFuncs(interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			updates.Add(1)
			return c.Status().Update(ctx, obj, opts...)
		},
	}).Build()

	r := &PromoterReconciler{Local: cl}
	before := pipeline.Status.DeepCopy()
	if err := r.writeStatus(context.Background(), pipeline, before, nil, nil); err != nil {
		t.Fatalf("first writeStatus: %v", err)
	}
	if updates.Load() != 1 {
		t.Fatalf("first write updates = %d, want 1", updates.Load())
	}

	beforeSecond := pipeline.Status.DeepCopy()
	if err := r.writeStatus(context.Background(), pipeline, beforeSecond, nil, nil); err != nil {
		t.Fatalf("second writeStatus: %v", err)
	}
	if updates.Load() != 1 {
		t.Fatalf("unchanged second write triggered %d updates, want 1", updates.Load())
	}
}

type noopLogger struct{}

func (noopLogger) Error(error, string, ...any) {}

func TestProviderDisengageAllAndWatchClusterExit(t *testing.T) {
	t.Parallel()
	p := NewKubeconfigProvider(KubeconfigOptions{Namespace: "xr-rollout", PerSecretClient: true})

	ctx, cancel := context.WithCancel(context.Background())
	engaged := &engagedCluster{logical: "acc", environment: "acceptance", cancel: cancel}
	p.store("acc-payments", engaged)

	// Unexpected cache exit disengages and records credential failure.
	startErr := make(chan error, 1)
	startErr <- errors.New("connection refused")
	p.watchClusterExit("acc-payments", engaged, ctx, startErr, noopLogger{})
	if _, err := p.Get(context.Background(), "acc-payments"); !errors.Is(err, multicluster.ErrClusterNotFound) {
		t.Fatalf("expected acc-payments disengaged after exit, got err=%v", err)
	}
	if msg := p.CredentialFailure("acc-payments"); msg == "" {
		t.Fatal("expected credential failure message after unexpected cluster stop")
	}

	// Normal disengageAll cancels remaining clusters and blocks further stores.
	var cancelled atomic.Bool
	p.store("prod-payments", &engagedCluster{
		logical:     "prod",
		environment: "production",
		cancel:      func() { cancelled.Store(true) },
	})
	p.disengageAll()
	if !cancelled.Load() {
		t.Fatal("expected disengageAll to cancel engaged cluster context")
	}
	if _, stored := p.storeIfRunning("after-stop", &engagedCluster{}); stored {
		t.Fatal("expected storeIfRunning to refuse engagement after disengageAll")
	}
}
