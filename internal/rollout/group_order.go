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
	"sort"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/xp"
)

// GroupPhase is one OwnerTree API-group slice of a rollout.
type GroupPhase struct {
	Name  string
	Match rolloutsv1alpha1.APIGroupMatch
}

// BuildOwnerTreeGroupPhases returns listed groupOrder entries first, then
// concrete XR API groups that matched none of those entries, sorted by name.
// An empty order yields a nil slice (one forest-wide cycle).
func BuildOwnerTreeGroupPhases(order []rolloutsv1alpha1.OwnerTreeGroupOrder, concreteGroups []string) []GroupPhase {
	if len(order) == 0 {
		return nil
	}
	phases := make([]GroupPhase, 0, len(order)+len(concreteGroups))
	for _, o := range order {
		if o.Name == "" {
			continue
		}
		match := o.Match
		if match == "" {
			match = rolloutsv1alpha1.APIGroupMatchExact
		}
		phases = append(phases, GroupPhase{Name: o.Name, Match: match})
	}
	seen := map[string]struct{}{}
	var unlisted []string
	for _, g := range concreteGroups {
		if g == "" {
			continue
		}
		if _, ok := seen[g]; ok {
			continue
		}
		seen[g] = struct{}{}
		claimed := false
		for _, o := range order {
			if o.Name == "" {
				continue
			}
			match := o.Match
			if match == "" {
				match = rolloutsv1alpha1.APIGroupMatchExact
			}
			if xp.MatchesAPIGroup(o.Name, g, match) {
				claimed = true
				break
			}
		}
		if !claimed {
			unlisted = append(unlisted, g)
		}
	}
	sort.Strings(unlisted)
	for _, g := range unlisted {
		phases = append(phases, GroupPhase{Name: g, Match: rolloutsv1alpha1.APIGroupMatchExact})
	}
	return phases
}

// FilterCandidatesByGroup keeps candidates whose API group matches the phase.
func FilterCandidatesByGroup(cands []Candidate, groupOf func(Candidate) string, phase GroupPhase) []Candidate {
	if phase.Name == "" {
		out := make([]Candidate, len(cands))
		copy(out, cands)
		return out
	}
	out := make([]Candidate, 0, len(cands))
	for _, c := range cands {
		if xp.MatchesAPIGroup(phase.Name, groupOf(c), phase.Match) {
			out = append(out, c)
		}
	}
	return out
}

// FirstGroupPhaseWithPending returns the first phase that still has pending
// roots, and its index. ok is false when none remain.
func FirstGroupPhaseWithPending(phases []GroupPhase, pending []Candidate, groupOf func(Candidate) string) (GroupPhase, int, bool) {
	for i, phase := range phases {
		if len(FilterCandidatesByGroup(pending, groupOf, phase)) > 0 {
			return phase, i, true
		}
	}
	return GroupPhase{}, 0, false
}

// ConcreteRootGroups returns unique non-empty API groups for the given roots.
func ConcreteRootGroups(roots []Candidate, groupOf func(Candidate) string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(roots))
	for _, r := range roots {
		g := groupOf(r)
		if g == "" {
			continue
		}
		if _, ok := seen[g]; ok {
			continue
		}
		seen[g] = struct{}{}
		out = append(out, g)
	}
	sort.Strings(out)
	return out
}
