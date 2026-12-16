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

package controller

import (
	"testing"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

func TestExpandGovernedTargetsDNSSubtree(t *testing.T) {
	t.Parallel()

	explicit := []rolloutsv1alpha1.CompositionTarget{
		{Name: "keep-explicit"},
	}
	apiGroups := []rolloutsv1alpha1.APIGroupTarget{
		{Name: "bob.platform.com", Match: rolloutsv1alpha1.APIGroupMatchDNSSubtree},
	}
	compositions := []compositionRef{
		{name: "apex-comp", group: "bob.platform.com"},
		{name: "star-comp", group: "star.bob.platform.com"},
		{name: "notbob-comp", group: "notbob.platform.com"},
		{name: "keep-explicit", group: "other.example.org"},
	}

	targets, discovered := expandGovernedTargets(explicit, apiGroups, compositions)
	gotNames := governedNames(targets)
	wantNames := []string{"apex-comp", "keep-explicit", "star-comp"}
	if len(gotNames) != len(wantNames) {
		t.Fatalf("names = %v, want %v", gotNames, wantNames)
	}
	for i := range wantNames {
		if gotNames[i] != wantNames[i] {
			t.Fatalf("names = %v, want %v", gotNames, wantNames)
		}
	}
	wantGroups := []string{"bob.platform.com", "star.bob.platform.com"}
	if len(discovered) != len(wantGroups) {
		t.Fatalf("discovered = %v, want %v", discovered, wantGroups)
	}
	for i := range wantGroups {
		if discovered[i] != wantGroups[i] {
			t.Fatalf("discovered = %v, want %v", discovered, wantGroups)
		}
	}

	for _, target := range targets {
		if target.Name == "keep-explicit" && target.XRSelector != nil {
			t.Fatalf("explicit entry should keep its own selector, got %#v", target.XRSelector)
		}
	}
}

func TestExpandGovernedTargetsExact(t *testing.T) {
	t.Parallel()

	apiGroups := []rolloutsv1alpha1.APIGroupTarget{
		{Name: "bob.platform.com", Match: rolloutsv1alpha1.APIGroupMatchExact},
	}
	compositions := []compositionRef{
		{name: "apex-comp", group: "bob.platform.com"},
		{name: "star-comp", group: "star.bob.platform.com"},
	}
	targets, discovered := expandGovernedTargets(nil, apiGroups, compositions)
	got := governedNames(targets)
	if len(got) != 1 || got[0] != "apex-comp" {
		t.Fatalf("names = %v, want [apex-comp]", got)
	}
	if len(discovered) != 1 || discovered[0] != "bob.platform.com" {
		t.Fatalf("discovered = %v, want [bob.platform.com]", discovered)
	}
}

func TestClaimsComposition(t *testing.T) {
	t.Parallel()

	cr := &rolloutsv1alpha1.CompositionRollout{}
	cr.Spec.Compositions = []rolloutsv1alpha1.CompositionTarget{{Name: "listed"}}
	cr.Spec.APIGroups = []rolloutsv1alpha1.APIGroupTarget{
		{Name: "bob.platform.com", Match: rolloutsv1alpha1.APIGroupMatchDNSSubtree},
	}
	cr.Status.GovernedCompositions = []string{"from-status"}

	if !claimsComposition(cr, "listed", "") {
		t.Fatal("expected explicit claim")
	}
	if !claimsComposition(cr, "from-status", "") {
		t.Fatal("expected status claim")
	}
	if !claimsComposition(cr, "new-star", "star.bob.platform.com") {
		t.Fatal("expected apiGroups claim")
	}
	if claimsComposition(cr, "other", "notbob.platform.com") {
		t.Fatal("did not expect unrelated group")
	}
}
