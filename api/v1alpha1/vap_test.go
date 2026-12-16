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

package v1alpha1

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admissionregistration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"
)

func TestApprovalVAPAllowsNonReleaseManagerUpdatesAfterPriorApprove(t *testing.T) {
	assets := envtestBinaries()
	if assets == "" && os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("envtest binaries not found")
	}

	raw, err := os.ReadFile(filepath.Join("..", "..", "config", "policy", "approval-vap.yaml"))
	if err != nil {
		t.Fatalf("read approval-vap.yaml: %v", err)
	}
	chartVAP, err := os.ReadFile(filepath.Join("..", "..", "charts", "xr-rollout-controller", "templates", "validatingadmissionpolicy.yaml"))
	if err != nil {
		t.Fatalf("read chart validatingadmissionpolicy.yaml: %v", err)
	}
	const expectedClause = "(oldObject != null && has(oldObject.spec.triggers) && t in oldObject.spec.triggers)"
	if !strings.Contains(string(raw), expectedClause) || !strings.Contains(string(chartVAP), expectedClause) {
		t.Fatal("config/policy/approval-vap.yaml and chart validatingadmissionpolicy.yaml must both guard only newly added/changed Approve/Resume triggers")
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
	if err := AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	if err := admissionv1.AddToScheme(scheme); err != nil {
		t.Fatalf("admissionv1.AddToScheme: %v", err)
	}

	adminClient, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("admin client: %v", err)
	}

	ctx := context.Background()
	docs := strings.Split(string(raw), "\n---\n")
	var policy admissionv1.ValidatingAdmissionPolicy
	if err := yaml.Unmarshal([]byte(docs[0]), &policy); err != nil {
		t.Fatalf("unmarshal policy: %v", err)
	}
	var binding admissionv1.ValidatingAdmissionPolicyBinding
	if err := yaml.Unmarshal([]byte(docs[1]), &binding); err != nil {
		t.Fatalf("unmarshal binding: %v", err)
	}
	if err := adminClient.Create(ctx, &policy); err != nil {
		t.Fatalf("create VAP: %v", err)
	}
	if err := adminClient.Create(ctx, &binding); err != nil {
		t.Fatalf("create VAP binding: %v", err)
	}

	// Impersonate a release manager and a regular operator/promoter.
	releaseCfg := rest.CopyConfig(cfg)
	releaseCfg.Impersonate = rest.ImpersonationConfig{
		UserName: "release-mgr",
		Groups:   []string{"system:masters", "xp.kanzifucius.io:release-managers"},
	}
	releaseClient, err := client.New(releaseCfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("release client: %v", err)
	}

	promoterCfg := rest.CopyConfig(cfg)
	promoterCfg.Impersonate = rest.ImpersonationConfig{
		UserName: "xr-rollout-promoter",
		Groups:   []string{"system:masters"},
	}
	promoterClient, err := client.New(promoterCfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("promoter client: %v", err)
	}

	percent := int32(5)
	cr := &CompositionRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "payments"},
		Spec: CompositionRolloutSpec{
			Compositions: []CompositionTarget{{Name: "platformdb.example.org"}},
			Canary:       CanarySpec{Strategy: CanaryStrategyPercent, Percent: &percent},
			Soak:         SoakSpec{Duration: metav1.Duration{Duration: time.Hour}},
			Promotion:    PromotionSpec{DefaultPolicy: PromotionManualApproval},
			Waves:        WaveSpec{BatchSize: intstr.FromString("10%")},
		},
	}
	if err := releaseClient.Create(ctx, cr); err != nil {
		t.Fatalf("create CompositionRollout: %v", err)
	}

	// Wait briefly until the VAP binding takes effect and rejects a non-release-manager Approve.
	deadline := time.Now().Add(5 * time.Second)
	for {
		var cur CompositionRollout
		if err := promoterClient.Get(ctx, client.ObjectKey{Name: cr.Name}, &cur); err != nil {
			t.Fatalf("get: %v", err)
		}
		cur.Spec.Triggers = []RolloutTrigger{{
			Composition: "platformdb.example.org",
			Action:      TriggerApprove,
			Revision:    "rev-1",
			Actor:       "unauthorized",
		}}
		err := promoterClient.Update(ctx, &cur)
		if err != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("expected VAP to reject Approve from non-release-manager")
		}
		// Reset triggers and retry until VAP informer syncs in apiserver.
		cur.Spec.Triggers = nil
		_ = releaseClient.Update(ctx, &cur)
		time.Sleep(100 * time.Millisecond)
	}

	// Release manager appends Approve for rev-1.
	var cur CompositionRollout
	if err := releaseClient.Get(ctx, client.ObjectKey{Name: cr.Name}, &cur); err != nil {
		t.Fatalf("get: %v", err)
	}
	cur.Spec.Triggers = []RolloutTrigger{{
		Composition: "platformdb.example.org",
		Action:      TriggerApprove,
		Revision:    "rev-1",
		Actor:       "release-mgr",
	}}
	if err := releaseClient.Update(ctx, &cur); err != nil {
		t.Fatalf("release manager Approve should succeed: %v", err)
	}

	// Promoter (non-release-manager) appends Start for rev-2 while historical Approve stays in spec.triggers.
	if err := promoterClient.Get(ctx, client.ObjectKey{Name: cr.Name}, &cur); err != nil {
		t.Fatalf("get: %v", err)
	}
	cur.Spec.Triggers = append(cur.Spec.Triggers, RolloutTrigger{
		Composition: "platformdb.example.org",
		Action:      TriggerStart,
		Revision:    "rev-2",
		Actor:       "xr-rollout-promoter",
	})
	if err := promoterClient.Update(ctx, &cur); err != nil {
		t.Fatalf("non-release-manager Start after historical Approve should succeed: %v", err)
	}

	// Non-release-manager still cannot add a second Approve or modify the existing Approve.
	if err := promoterClient.Get(ctx, client.ObjectKey{Name: cr.Name}, &cur); err != nil {
		t.Fatalf("get: %v", err)
	}
	cur.Spec.Triggers = append(cur.Spec.Triggers, RolloutTrigger{
		Composition: "platformdb.example.org",
		Action:      TriggerApprove,
		Revision:    "rev-2",
		Actor:       "unauthorized",
	})
	if err := promoterClient.Update(ctx, &cur); err == nil {
		t.Fatal("expected non-release-manager adding a new Approve to be denied")
	}
}

func envtestBinaries() string {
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
