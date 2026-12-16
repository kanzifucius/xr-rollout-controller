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

package cli

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

func TestWatchCommandsReuseClusterClientAcrossTicks(t *testing.T) {
	prev := watchInterval
	watchInterval = 5 * time.Millisecond
	t.Cleanup(func() { watchInterval = prev })

	scheme := runtime.NewScheme()
	if err := rolloutsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	rollout := &rolloutsv1alpha1.CompositionRollout{ObjectMeta: metav1.ObjectMeta{Name: "payments"}}
	pipeline := &rolloutsv1alpha1.PromotionPipeline{ObjectMeta: metav1.ObjectMeta{Name: "environments"}}

	cases := []struct {
		name string
		args []string
	}{
		{name: "list", args: []string{"--watch"}},
		{name: "get", args: []string{"payments", "--watch"}},
		{name: "pipeline", args: []string{"--watch"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			var calls atomic.Int32
			cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(rollout, pipeline).WithInterceptorFuncs(interceptor.Funcs{
				List: func(c context.Context, cli client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if calls.Add(1) >= 3 {
						cancel()
					}
					return cli.List(c, list, opts...)
				},
				Get: func(c context.Context, cli client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if calls.Add(1) >= 3 {
						cancel()
					}
					return cli.Get(c, key, obj, opts...)
				},
			}).Build()

			var clientBuilds atomic.Int32
			clusterFn := func() (client.Client, error) {
				clientBuilds.Add(1)
				return cl, nil
			}
			outFmt := outputTable
			var out bytes.Buffer
			var cmdErr error
			switch tc.name {
			case "list":
				cmd := newListCommand(clusterFn, &outFmt)
				cmd.SetOut(&out)
				cmd.SetArgs(tc.args)
				cmdErr = cmd.ExecuteContext(ctx)
			case "get":
				cmd := newGetCommand(clusterFn, &outFmt)
				cmd.SetOut(&out)
				cmd.SetArgs(tc.args)
				cmdErr = cmd.ExecuteContext(ctx)
			case "pipeline":
				cmd := newPipelineCommand(clusterFn, &outFmt)
				cmd.SetOut(&out)
				cmd.SetArgs(tc.args)
				cmdErr = cmd.ExecuteContext(ctx)
			}
			if cmdErr != nil {
				t.Fatalf("execute %s: %v", tc.name, cmdErr)
			}
			if got := clientBuilds.Load(); got != 1 {
				t.Fatalf("%s --watch built client %d times across %d ticks, want 1", tc.name, got, calls.Load())
			}
		})
	}
}
