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

package main

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
)

func TestConfigureSecretAccess(t *testing.T) {
	t.Parallel()

	localOpts := ctrl.Options{}
	configureSecretAccess(&localOpts, false, "")
	if localOpts.Client.Cache == nil || len(localOpts.Client.Cache.DisableFor) != 1 {
		t.Fatalf("local mode DisableFor = %#v, want [&corev1.Secret{}]", localOpts.Client.Cache)
	}
	if _, ok := localOpts.Client.Cache.DisableFor[0].(*corev1.Secret); !ok {
		t.Fatalf("local mode DisableFor[0] = %T, want *corev1.Secret", localOpts.Client.Cache.DisableFor[0])
	}
	if len(localOpts.Cache.ByObject) != 0 {
		t.Fatalf("local mode should not set Cache.ByObject, got %#v", localOpts.Cache.ByObject)
	}

	remoteOpts := ctrl.Options{}
	configureSecretAccess(&remoteOpts, true, "xr-rollout-system")
	if remoteOpts.Client.Cache != nil {
		t.Fatalf("remote mode should cache Secrets in promoter namespace, got Client.Cache = %#v", remoteOpts.Client.Cache)
	}
	found := false
	for obj, cfg := range remoteOpts.Cache.ByObject {
		if _, ok := obj.(*corev1.Secret); ok {
			if _, ok := cfg.Namespaces["xr-rollout-system"]; ok && len(cfg.Namespaces) == 1 {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("remote mode Cache.ByObject = %#v, want Secret scoped to xr-rollout-system", remoteOpts.Cache.ByObject)
	}
}
