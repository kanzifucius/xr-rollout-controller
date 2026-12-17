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
	"testing"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

func TestManagedLogValues(t *testing.T) {
	t.Parallel()

	state := &rolloutsv1alpha1.CompositionRolloutState{
		Phase:        rolloutsv1alpha1.PhaseCanarying,
		TotalXRs:     10,
		UpdatedXRs:   2,
		HealthyXRs:   8,
		UnmanagedXRs: 1,
		TargetRevision: rolloutsv1alpha1.RevisionInfo{
			Name:     "platformdb-abc",
			Revision: 7,
		},
		SourceRevision: rolloutsv1alpha1.RevisionInfo{Name: "platformdb-old"},
		Canary: &rolloutsv1alpha1.CanaryStatus{
			Selected:  []rolloutsv1alpha1.XRRef{{Namespace: "ns", Name: "a"}, {Namespace: "ns", Name: "b"}},
			Healthy:   2,
			Unhealthy: 0,
		},
	}
	vals := managedLogValues(state, 8)
	got := map[string]any{}
	for i := 0; i+1 < len(vals); i += 2 {
		key, ok := vals[i].(string)
		if !ok {
			t.Fatalf("expected string key at %d, got %#v", i, vals[i])
		}
		got[key] = vals[i+1]
	}
	if got["phase"] != string(rolloutsv1alpha1.PhaseCanarying) {
		t.Fatalf("phase = %#v", got["phase"])
	}
	if got["totalXRs"] != int32(10) || got["pendingXRs"] != 8 || got["canaryXRs"] != 2 {
		t.Fatalf("counts = %#v", got)
	}
	if got["targetRevision"] != "platformdb-abc" {
		t.Fatalf("targetRevision = %#v", got["targetRevision"])
	}
}
