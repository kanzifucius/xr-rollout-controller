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
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

func TestSSAWriterPreservesSpecAndPriorPromoterTriggers(t *testing.T) {
	cl := startPromoterEnvtest(t)
	ctx := context.Background()

	percent := int32(5)
	rollout := &rolloutsv1alpha1.CompositionRollout{}
	rollout.SetGroupVersionKind(rolloutsv1alpha1.GroupVersion.WithKind("CompositionRollout"))
	rollout.Name = "payments-acc"
	rollout.Spec.Cluster = "acc"
	rollout.Spec.Compositions = []rolloutsv1alpha1.CompositionTarget{
		{Name: "platformdb.example.org"},
		{Name: "platformcache.example.org"},
	}
	rollout.Spec.Canary.Strategy = rolloutsv1alpha1.CanaryStrategyPercent
	rollout.Spec.Canary.Percent = &percent
	rollout.Spec.Soak.Duration.Duration = time.Hour
	rollout.Spec.Promotion.DefaultPolicy = rolloutsv1alpha1.PromotionManualApproval
	rollout.Spec.Waves.BatchSize = intstr.FromString("10%")
	rollout.Spec.Triggers = []rolloutsv1alpha1.RolloutTrigger{{
		Composition: "platformdb.example.org",
		Action:      rolloutsv1alpha1.TriggerApprove,
		Revision:    "db-rev-1",
		Actor:       "release-manager",
	}}
	if err := cl.Patch(ctx, rollout, client.Apply, client.FieldOwner("gitops")); err != nil {
		t.Fatalf("seed rollout: %v", err)
	}

	writer := NewSSAWriter()
	first := rolloutsv1alpha1.RolloutTrigger{
		Composition: "platformdb.example.org",
		Action:      rolloutsv1alpha1.TriggerStart,
		Revision:    "db-rev-2",
		Actor:       Actor,
	}
	if err := writer.AppendStart(ctx, cl, "payments-acc", first); err != nil {
		t.Fatalf("first AppendStart: %v", err)
	}
	second := rolloutsv1alpha1.RolloutTrigger{
		Composition: "platformcache.example.org",
		Action:      rolloutsv1alpha1.TriggerStart,
		Revision:    "cache-rev-3",
		Actor:       Actor,
	}
	if err := writer.AppendStart(ctx, cl, "payments-acc", second); err != nil {
		t.Fatalf("second AppendStart: %v", err)
	}

	got := &rolloutsv1alpha1.CompositionRollout{}
	if err := cl.Get(ctx, client.ObjectKey{Name: "payments-acc"}, got); err != nil {
		t.Fatalf("get rollout: %v", err)
	}
	if len(got.Spec.Triggers) != 3 {
		raw, _ := json.Marshal(got.GetManagedFields())
		t.Fatalf("triggers = %#v, want 3 (gitops Approve + both promoter Starts)\nmanagedFields: %s", got.Spec.Triggers, raw)
	}
	if got.Spec.Canary.Strategy != rolloutsv1alpha1.CanaryStrategyPercent || got.Spec.Soak.Duration.Duration != time.Hour || got.Spec.Promotion.DefaultPolicy != rolloutsv1alpha1.PromotionManualApproval {
		t.Fatalf("spec was clobbered by promoter SSA patch: %#v", got.Spec)
	}
	if promoterOwnsNonTriggerSpec(got.GetManagedFields()) {
		raw, _ := json.Marshal(got.GetManagedFields())
		t.Fatalf("promoter claimed non-trigger spec fields: %s", raw)
	}
}

func promoterOwnsNonTriggerSpec(entries []metav1.ManagedFieldsEntry) bool {
	for i := range entries {
		entry := entries[i]
		if entry.Manager != FieldManager || entry.FieldsV1 == nil {
			continue
		}
		var root map[string]any
		if err := json.Unmarshal(entry.FieldsV1.Raw, &root); err != nil {
			continue
		}
		spec, ok := root["f:spec"].(map[string]any)
		if !ok {
			continue
		}
		for k := range spec {
			if k != "f:triggers" {
				return true
			}
		}
	}
	return false
}

func startPromoterEnvtest(t *testing.T) client.Client {
	t.Helper()
	assets := promoterEnvtestAssets()
	if assets == "" && os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("envtest binaries not found; run make setup-envtest or set KUBEBUILDER_ASSETS")
	}
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}
	if assets != "" {
		env.BinaryAssetsDirectory = assets
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("envtest start: %v", err)
	}
	t.Cleanup(func() {
		if stopErr := env.Stop(); stopErr != nil {
			t.Errorf("envtest stop: %v", stopErr)
		}
	})
	scheme := runtime.NewScheme()
	if err := rolloutsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	cl, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	return cl
}

func promoterEnvtestAssets() string {
	base := filepath.Join("..", "..", "bin", "k8s")
	entries, err := os.ReadDir(base)
	if err != nil {
		return ""
	}
	for _, entry := range entries {
		if entry.IsDir() {
			return filepath.Join(base, entry.Name())
		}
	}
	return ""
}
