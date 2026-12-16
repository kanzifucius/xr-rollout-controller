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

package rollout

import (
	"testing"
	"time"
)

func TestBuildForestRootsAndExpand(t *testing.T) {
	t.Parallel()

	const rootA = "root-a"
	nodes := []TreeNode{
		{Candidate: Candidate{Namespace: "ns", Name: rootA, UID: "uid-a"}, Composition: "comp-a"},
		{
			Candidate:   Candidate{Namespace: "ns", Name: "child-b", UID: "uid-b"},
			Composition: "comp-b",
			OwnerUIDs:   []string{"uid-a"},
		},
		{
			Candidate:   Candidate{Namespace: "ns", Name: "grandchild", UID: "uid-c"},
			Composition: "comp-b",
			OwnerUIDs:   []string{"uid-b"},
		},
		{
			Candidate:   Candidate{Namespace: "ns", Name: "orphan", UID: "uid-d"},
			Composition: "comp-a",
			OwnerUIDs:   []string{"outside-fleet"},
		},
	}
	f := BuildForest(nodes)

	roots := f.Roots()
	if len(roots) != 2 {
		t.Fatalf("roots=%d want 2 got %#v", len(roots), roots)
	}
	if roots[0].Name != "orphan" || roots[1].Name != rootA {
		t.Fatalf("roots order=%v", names(roots))
	}

	compA := f.RootsForComposition("comp-a")
	if len(compA) != 2 {
		t.Fatalf("comp-a roots=%v", names(compA))
	}

	exp := f.Expand(Candidate{UID: "uid-a", Namespace: "ns", Name: rootA})
	if got := names(exp); len(got) != 3 || got[0] != rootA || got[1] != "child-b" || got[2] != "grandchild" {
		t.Fatalf("expand=%v", got)
	}

	same := f.ExpandComposition(Candidate{UID: "uid-a"}, "comp-a")
	if got := names(same); len(got) != 1 || got[0] != rootA {
		t.Fatalf("expand composition a=%v", got)
	}
}

func TestBuildForestBreaksCycles(t *testing.T) {
	t.Parallel()

	f := BuildForest([]TreeNode{
		{Candidate: Candidate{Name: "a", UID: "a"}, OwnerUIDs: []string{"b"}},
		{Candidate: Candidate{Name: "b", UID: "b"}, OwnerUIDs: []string{"a"}},
	})
	// The first edge is kept; the reverse edge that would close the cycle is dropped,
	// so exactly one of the pair remains a root.
	if len(f.Roots()) != 1 {
		t.Fatalf("cycle should yield one root after breaking the loop, got %v", names(f.Roots()))
	}
	if len(f.Expand(f.Roots()[0])) != 2 {
		t.Fatalf("expand root should still cover both nodes, got %v", names(f.Expand(f.Roots()[0])))
	}
}

func TestAggregateHealth(t *testing.T) {
	t.Parallel()

	t1 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Minute)
	got := AggregateHealth([]HealthItem{
		{ReadyTrue: true, SyncedTrue: true, ReadySince: t1, SyncedSince: t1},
		{ReadyTrue: true, SyncedTrue: true, ReadySince: t2, SyncedSince: t1},
	})
	if !got.ReadyTrue || !got.SyncedTrue || !got.ReadySince.Equal(t2) {
		t.Fatalf("aggregate=%#v", got)
	}

	got = AggregateHealth([]HealthItem{
		{ReadyTrue: true, SyncedTrue: true, ReadySince: t1, SyncedSince: t1},
		{ReadyTrue: false, SyncedTrue: true, ReadySince: t1, SyncedSince: t1},
	})
	if got.ReadyTrue {
		t.Fatalf("expected ReadyFalse, got %#v", got)
	}
}

func names(cs []Candidate) []string {
	out := make([]string, len(cs))
	for i := range cs {
		out[i] = cs[i].Name
	}
	return out
}
