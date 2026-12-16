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
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/multicluster-runtime/pkg/multicluster"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

const (
	testSpoke = "test"
	prodSpoke = "prod"
)

type catalogClient struct {
	client.Client
	names []string
	more  string
	err   error
}

func (c *catalogClient) List(_ context.Context, obj client.ObjectList, _ ...client.ListOption) error {
	list := obj.(*rolloutsv1alpha1.CompositionRolloutList)
	list.Continue = c.more
	for _, name := range c.names {
		cr := rolloutsv1alpha1.CompositionRollout{}
		cr.Name = name
		cr.Status.GovernedCompositions = []string{testComposition}
		list.Items = append(list.Items, cr)
	}
	return c.err
}

func TestRemoteCatalogIsolatesFailuresAndRecovers(t *testing.T) {
	t.Parallel()
	percent := int32(100)
	pipeline := gatePipeline([]rolloutsv1alpha1.PromotionCluster{
		{Name: fromCluster}, {Name: testSpoke}, {Name: toCluster, MinCompletedPercent: &percent}, {Name: prodSpoke, MinCompletedPercent: &percent},
	}, []rolloutsv1alpha1.PromotionTrigger{{
		Cluster: testSpoke, Action: rolloutsv1alpha1.PromotionTriggerSkip, Revision: testRevision,
	}})
	listErr := errors.New("list denied")
	healthy := &catalogClient{names: []string{testRollout}}
	spoke := &catalogClient{names: []string{"partial"}, err: listErr}
	writer := &memWriter{}
	run := &pipelineRun{
		pipeline: pipeline,
		writer:   writer,
		clFor: func(name string) (client.Client, error) {
			if name == testSpoke {
				return spoke, nil
			}
			return healthy, nil
		},
		read: func(name, _, _, _ string) (ClusterView, error) {
			if name == testSpoke && spoke != healthy {
				t.Fatal("attempted a point read after catalogue failure")
			}
			if name == testSpoke || (name == prodSpoke && len(writer.triggers) == 0) {
				return readyTo(false), nil
			}
			return completedDestination(), nil
		},
	}

	hops, err := reconcilePipeline(context.Background(), run)
	if !errors.Is(err, listErr) || strings.Count(err.Error(), listErr.Error()) != 1 {
		t.Fatalf("err = %v, want list error once", err)
	}
	if len(hops) != 3 || len(run.notes) != 1 || run.notes[0].to != prodSpoke || len(writer.triggers) != 1 {
		t.Fatalf("hops = %#v, writes = %#v, want only acc to prod", hops, run.notes)
	}
	for _, hop := range hops[:2] {
		if hop.Action != ActionWait || hop.Reason != ReasonReadFailed || !strings.Contains(hop.Message, testSpoke) {
			t.Fatalf("affected hop = %#v", hop)
		}
	}
	if hops[2].Reason != ReasonAlreadyWritten || len(pipeline.Status.AcknowledgedTriggers) != 0 {
		t.Fatalf("healthy hop = %#v, acks = %#v", hops[2], pipeline.Status.AcknowledgedTriggers)
	}

	spoke = healthy
	pipeline.Status.Hops = hops
	hops, err = reconcilePipeline(context.Background(), run)
	if err != nil || len(hops) != 3 || hops[0].Reason != ReasonAlreadyWritten || hops[1].Reason != ReasonAlreadyStarted {
		t.Fatalf("recovered hops = %#v, err = %v", hops, err)
	}
	if len(run.notes) != 2 || run.notes[1].to != testSpoke || len(writer.triggers) != 2 {
		t.Fatalf("writes = %#v, want only dev to test after recovery", run.notes)
	}
}

func TestRemoteCatalogClientFailuresAreJoined(t *testing.T) {
	t.Parallel()
	first, second := errors.New("first unavailable"), errors.New("second unavailable")
	pipeline := gatePipeline([]rolloutsv1alpha1.PromotionCluster{
		{Name: fromCluster}, {Name: testSpoke}, {Name: toCluster}, {Name: prodSpoke},
	}, nil)
	healthy := &catalogClient{names: []string{testRollout}}
	run := &pipelineRun{
		pipeline: pipeline,
		clFor: func(name string) (client.Client, error) {
			switch name {
			case fromCluster:
				return nil, first
			case testSpoke:
				return nil, second
			case toCluster:
				return nil, multicluster.ErrClusterNotFound
			default:
				return healthy, nil
			}
		},
		read: func(name, _, _, _ string) (ClusterView, error) {
			if name == toCluster {
				return ClusterView{}, nil
			}
			return readyTo(false), nil
		},
	}
	hops, err := reconcilePipeline(context.Background(), run)
	if !errors.Is(err, first) || !errors.Is(err, second) || errors.Is(err, multicluster.ErrClusterNotFound) {
		t.Fatalf("joined error = %v", err)
	}
	if len(hops) != 3 || hops[0].Reason != ReasonReadFailed || hops[1].Reason != ReasonReadFailed ||
		hops[2].Reason != ReasonClusterNotEngaged || !strings.Contains(hops[0].Message, fromCluster) || !strings.Contains(hops[0].Message, testSpoke) {
		t.Fatalf("hops = %#v", hops)
	}
}

func TestRemoteCatalogIncompleteFleetCannotPromote(t *testing.T) {
	t.Parallel()
	percent := int32(100)
	for _, tc := range []struct {
		name string
		from *catalogClient
	}{
		{name: "partial page", from: &catalogClient{names: []string{testRollout}, more: "next"}},
		{name: "engaged after discovery"},
		{name: "disengaged during count", from: &catalogClient{names: []string{testRollout, "second"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			writer := &memWriter{}
			hops, err := reconcilePipeline(context.Background(), &pipelineRun{
				pipeline: gatePipeline([]rolloutsv1alpha1.PromotionCluster{
					{Name: fromCluster}, {Name: toCluster, MinCompletedPercent: &percent},
				}, nil),
				writer: writer,
				clFor: func(name string) (client.Client, error) {
					if name == toCluster {
						return &catalogClient{names: []string{testRollout}}, nil
					}
					if tc.from == nil {
						return nil, multicluster.ErrClusterNotFound
					}
					return tc.from, nil
				},
				read: func(name, rollout, _, _ string) (ClusterView, error) {
					if name == toCluster {
						return readyTo(false), nil
					}
					if rollout != testRollout {
						return ClusterView{}, nil
					}
					return completedDestination(), nil
				},
			})
			if err == nil || len(writer.triggers) != 0 || len(hops) == 0 || hops[0].Reason != ReasonReadFailed {
				t.Fatalf("hops = %#v, err = %v, writes = %#v", hops, err, writer.triggers)
			}
		})
	}
}

func TestRemoteCatalogFailurePersistsWithoutFreshKeys(t *testing.T) {
	t.Parallel()
	scheme := runtime.NewScheme()
	if err := rolloutsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	pipeline := gatePipeline([]rolloutsv1alpha1.PromotionCluster{{Name: fromCluster}, {Name: testSpoke}}, nil)
	pipeline.Name = "no-catalogue"
	pipeline.Status.Hops = []rolloutsv1alpha1.PromotionHopStatus{{
		From: fromCluster, To: testSpoke, Rollout: testRollout, Composition: testComposition, Action: ActionRecorded, Revision: testRevision,
	}}
	local := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(pipeline).WithObjects(pipeline).Build()
	r := &PromoterReconciler{Local: local}
	req := ctrl.Request{NamespacedName: client.ObjectKey{Name: pipeline.Name}}
	ctx := context.Background()
	if _, err := r.Reconcile(ctx, req); err == nil {
		t.Fatal("expected unconfigured provider error")
	}
	if err := local.Get(ctx, req.NamespacedName, pipeline); err != nil {
		t.Fatalf("get pipeline: %v", err)
	}
	hops := pipeline.Status.Hops
	if len(hops) != 1 || hops[0].Reason != ReasonReadFailed || hops[0].Revision != "" || hops[0].Rollout != testRollout {
		t.Fatalf("hops = %#v, want last known key marked ReadFailed", hops)
	}
	for _, cond := range pipeline.Status.Conditions {
		if cond.Type == rolloutsv1alpha1.PipelineBlocked && cond.Status == metav1.ConditionTrue &&
			cond.Reason == ReasonReadFailed && strings.Contains(cond.Message, fromCluster) && strings.Contains(cond.Message, testSpoke) {
			return
		}
	}
	t.Fatalf("missing catalogue failure in conditions: %#v", pipeline.Status.Conditions)
}
