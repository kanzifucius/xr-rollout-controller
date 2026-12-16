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

package clusters

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"sigs.k8s.io/multicluster-runtime/pkg/multicluster"
)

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
