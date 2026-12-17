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
	"fmt"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

type selectivePatchFailer struct {
	client.Client
	failName string
	patched  []string
}

func (p *selectivePatchFailer) Patch(_ context.Context, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
	name := obj.GetName()
	p.patched = append(p.patched, name)
	if name == p.failName {
		return fmt.Errorf("patch denied for %s", name)
	}
	return nil
}

func TestPatchCanariesContinuesAfterFailure(t *testing.T) {
	t.Parallel()
	failing := &selectivePatchFailer{failName: "a"}
	r := &CompositionRolloutReconciler{Client: failing, FieldManager: "test", Recorder: record.NewFakeRecorder(8)}
	cc := clusterClients{client: failing, recorder: r.Recorder, cluster: "", environment: "dev"}
	cr := &rolloutsv1alpha1.CompositionRollout{ObjectMeta: metav1.ObjectMeta{Name: "team"}}
	target := rolloutsv1alpha1.CompositionTarget{Name: "comp"}
	state := &rolloutsv1alpha1.CompositionRolloutState{
		Composition: "comp",
		Phase:       rolloutsv1alpha1.PhaseCanarying,
		Canary: &rolloutsv1alpha1.CanaryStatus{
			Selected: []rolloutsv1alpha1.XRRef{
				{Namespace: "ns", Name: "a"},
				{Namespace: "ns", Name: "b"},
			},
		},
	}
	managed := []unstructured.Unstructured{*manualXR("ns", "a", "old"), *manualXR("ns", "b", "old")}
	fleet := observeManaged(managed, state, "rev-2", false)
	if err := r.patchCanaries(context.Background(), cc, cr, target, state, fleet.byKey, "rev-2", rolloutForest{}); err != nil {
		t.Fatalf("patchCanaries: %v", err)
	}
	if len(failing.patched) != 2 {
		t.Fatalf("patched = %v, want both canaries attempted", failing.patched)
	}
	if state.Phase != rolloutsv1alpha1.PhasePaused || state.PauseReason == nil {
		t.Fatalf("state = %#v", state)
	}
	if state.PauseReason.Reason != rolloutsv1alpha1.PauseReasonPatchFailed {
		t.Fatalf("reason = %s", state.PauseReason.Reason)
	}
}

func manualXR(ns, name, rev string) *unstructured.Unstructured {
	u := xrObj(ns, name)
	_ = unstructured.SetNestedField(u.Object, "Manual", "spec", "crossplane", "compositionUpdatePolicy")
	_ = unstructured.SetNestedField(u.Object, "comp", "spec", "crossplane", "compositionRef", "name")
	if rev != "" {
		_ = unstructured.SetNestedField(u.Object, rev, "spec", "crossplane", "compositionRevisionRef", "name")
	}
	return u
}
