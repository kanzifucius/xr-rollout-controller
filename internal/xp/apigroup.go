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
	"strings"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

// MatchesAPIGroup reports whether candidate is selected by parent under match.
// Empty parent or candidate never matches. Matching is case-insensitive and
// ignores a single trailing dot on either side.
//
// DNSSubtree matches the apex and DNS children (star.bob.platform.com under
// bob.platform.com). It does not match notbob.platform.com.
func MatchesAPIGroup(parent, candidate string, match rolloutsv1alpha1.APIGroupMatch) bool {
	parent = normaliseAPIGroup(parent)
	candidate = normaliseAPIGroup(candidate)
	if parent == "" || candidate == "" {
		return false
	}
	switch match {
	case rolloutsv1alpha1.APIGroupMatchExact, "":
		return candidate == parent
	case rolloutsv1alpha1.APIGroupMatchDNSSubtree:
		return candidate == parent || strings.HasSuffix(candidate, "."+parent)
	default:
		return impossibleAPIGroupMatch(match)
	}
}

func normaliseAPIGroup(g string) string {
	g = strings.TrimSpace(g)
	g = strings.TrimSuffix(g, ".")
	return strings.ToLower(g)
}

type neverAPIGroupMatch struct{}

func impossibleAPIGroupMatch(match rolloutsv1alpha1.APIGroupMatch) bool {
	switch match {
	case rolloutsv1alpha1.APIGroupMatchExact, "", rolloutsv1alpha1.APIGroupMatchDNSSubtree:
		return false
	default:
		var n neverAPIGroupMatch
		_ = n
		return false
	}
}
