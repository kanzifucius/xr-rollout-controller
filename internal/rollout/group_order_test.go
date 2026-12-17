/*
Copyright 2026 Ricardo Pinto.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

    10|Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package rollout

import (
	"testing"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

func TestBuildOwnerTreeGroupPhases(t *testing.T) {
	t.Parallel()
	order := []rolloutsv1alpha1.OwnerTreeGroupOrder{
		{Name: "x.bob.platform.org"},
		{Name: "y.bob.platform.org"},
	}
	phases := BuildOwnerTreeGroupPhases(order, []string{
		"z.bob.platform.org",
		"x.bob.platform.org",
		"a.other.org",
		"y.bob.platform.org",
	})
	if len(phases) != 4 {
		t.Fatalf("phases=%d want 4: %+v", len(phases), phases)
	}
	want := []string{"x.bob.platform.org", "y.bob.platform.org", "a.other.org", "z.bob.platform.org"}
	for i, name := range want {
		if phases[i].Name != name {
			t.Fatalf("phase[%d]=%q want %q", i, phases[i].Name, name)
		}
	}
}

func TestBuildOwnerTreeGroupPhasesEmpty(t *testing.T) {
	t.Parallel()
	if got := BuildOwnerTreeGroupPhases(nil, []string{"x.bob.platform.org"}); got != nil {
		t.Fatalf("got %+v want nil", got)
	}
}

func TestBuildOwnerTreeGroupPhasesDNSSubtreeClaimsChildren(t *testing.T) {
	t.Parallel()
	order := []rolloutsv1alpha1.OwnerTreeGroupOrder{
		{Name: "bob.platform.org", Match: rolloutsv1alpha1.APIGroupMatchDNSSubtree},
	}
	phases := BuildOwnerTreeGroupPhases(order, []string{
		"x.bob.platform.org",
		"y.bob.platform.org",
		"other.org",
	})
	if len(phases) != 2 {
		t.Fatalf("phases=%d want 2: %+v", len(phases), phases)
	}
	if phases[0].Name != "bob.platform.org" || phases[0].Match != rolloutsv1alpha1.APIGroupMatchDNSSubtree {
		t.Fatalf("phase[0]=%+v", phases[0])
	}
	if phases[1].Name != "other.org" {
		t.Fatalf("phase[1]=%+v", phases[1])
	}
}

func TestFilterAndFirstGroupPhase(t *testing.T) {
	t.Parallel()
	groups := map[string]string{
		"uid-x": "x.bob.platform.org",
		"uid-y": "y.bob.platform.org",
		"uid-z": "z.bob.platform.org",
	}
	groupOf := func(c Candidate) string { return groups[c.UID] }
	pending := []Candidate{
		{Name: "x", UID: "uid-x"},
		{Name: "y", UID: "uid-y"},
		{Name: "z", UID: "uid-z"},
	}
	phases := BuildOwnerTreeGroupPhases([]rolloutsv1alpha1.OwnerTreeGroupOrder{
		{Name: "x.bob.platform.org"},
		{Name: "y.bob.platform.org"},
	}, ConcreteRootGroups(pending, groupOf))

	got := FilterCandidatesByGroup(pending, groupOf, phases[0])
	if len(got) != 1 || got[0].UID != "uid-x" {
		t.Fatalf("filter x: %+v", got)
	}

	phase, idx, ok := FirstGroupPhaseWithPending(phases, pending, groupOf)
	if !ok || idx != 0 || phase.Name != "x.bob.platform.org" {
		t.Fatalf("first=%+v idx=%d ok=%v", phase, idx, ok)
	}

	withoutX := pending[1:]
	phase, idx, ok = FirstGroupPhaseWithPending(phases, withoutX, groupOf)
	if !ok || idx != 1 || phase.Name != "y.bob.platform.org" {
		t.Fatalf("first after x=%+v idx=%d ok=%v", phase, idx, ok)
	}

	onlyZ := pending[2:]
	phase, idx, ok = FirstGroupPhaseWithPending(phases, onlyZ, groupOf)
	if !ok || idx != 2 || phase.Name != "z.bob.platform.org" {
		t.Fatalf("unlisted z=%+v idx=%d ok=%v", phase, idx, ok)
	}
}
