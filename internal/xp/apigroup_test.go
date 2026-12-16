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

package xp

import (
	"testing"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

func TestMatchesAPIGroup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		parent    string
		candidate string
		match     rolloutsv1alpha1.APIGroupMatch
		want      bool
	}{
		{name: "exact equal", parent: "bob.platform.com", candidate: "bob.platform.com", match: rolloutsv1alpha1.APIGroupMatchExact, want: true},
		{name: "exact empty match defaults", parent: "bob.platform.com", candidate: "bob.platform.com", match: "", want: true},
		{name: "exact rejects child", parent: "bob.platform.com", candidate: "star.bob.platform.com", match: rolloutsv1alpha1.APIGroupMatchExact, want: false},
		{name: "subtree apex", parent: "bob.platform.com", candidate: "bob.platform.com", match: rolloutsv1alpha1.APIGroupMatchDNSSubtree, want: true},
		{name: "subtree child", parent: "bob.platform.com", candidate: "star.bob.platform.com", match: rolloutsv1alpha1.APIGroupMatchDNSSubtree, want: true},
		{name: "subtree deep child", parent: "bob.platform.com", candidate: "a.b.bob.platform.com", match: rolloutsv1alpha1.APIGroupMatchDNSSubtree, want: true},
		{name: "subtree rejects sibling suffix", parent: "bob.platform.com", candidate: "notbob.platform.com", match: rolloutsv1alpha1.APIGroupMatchDNSSubtree, want: false},
		{name: "subtree rejects unrelated", parent: "bob.platform.com", candidate: "alice.platform.com", match: rolloutsv1alpha1.APIGroupMatchDNSSubtree, want: false},
		{name: "empty parent", parent: "", candidate: "bob.platform.com", match: rolloutsv1alpha1.APIGroupMatchDNSSubtree, want: false},
		{name: "empty candidate", parent: "bob.platform.com", candidate: "", match: rolloutsv1alpha1.APIGroupMatchDNSSubtree, want: false},
		{name: "trailing dots", parent: "bob.platform.com.", candidate: "star.bob.platform.com.", match: rolloutsv1alpha1.APIGroupMatchDNSSubtree, want: true},
		{name: "case insensitive", parent: "Bob.Platform.COM", candidate: "STAR.bob.platform.com", match: rolloutsv1alpha1.APIGroupMatchDNSSubtree, want: true},
		{name: "unknown match", parent: "bob.platform.com", candidate: "bob.platform.com", match: rolloutsv1alpha1.APIGroupMatch("Prefix"), want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := MatchesAPIGroup(tc.parent, tc.candidate, tc.match)
			if got != tc.want {
				t.Fatalf("MatchesAPIGroup(%q, %q, %q) = %v, want %v", tc.parent, tc.candidate, tc.match, got, tc.want)
			}
		})
	}
}
