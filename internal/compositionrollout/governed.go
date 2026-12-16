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
	"slices"
	"sort"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/xp"
)

// compositionRef carries a Composition name and its XR API group.
type compositionRef struct {
	name  string
	group string
}

// expandGovernedTargets builds the CompositionTarget list this rollout governs.
// Explicit compositions win over apiGroups discovery for the same name.
// discoveredGroups lists XR API groups that matched at least one apiGroups entry.
func expandGovernedTargets(
	explicit []rolloutsv1alpha1.CompositionTarget,
	apiGroups []rolloutsv1alpha1.APIGroupTarget,
	compositions []compositionRef,
) (targets []rolloutsv1alpha1.CompositionTarget, discoveredGroups []string) {
	byName := make(map[string]rolloutsv1alpha1.CompositionTarget, len(explicit)+len(compositions))
	for i := range explicit {
		t := explicit[i]
		byName[t.Name] = t
	}

	groupSet := map[string]struct{}{}
	for _, ag := range apiGroups {
		match := ag.Match
		if match == "" {
			match = rolloutsv1alpha1.APIGroupMatchExact
		}
		for _, comp := range compositions {
			if !xp.MatchesAPIGroup(ag.Name, comp.group, match) {
				continue
			}
			groupSet[comp.group] = struct{}{}
			if _, exists := byName[comp.name]; exists {
				continue
			}
			byName[comp.name] = rolloutsv1alpha1.CompositionTarget{
				Name:       comp.name,
				XRSelector: ag.XRSelector,
			}
		}
	}

	names := make([]string, 0, len(byName))
	for name := range byName {
		names = append(names, name)
	}
	sort.Strings(names)
	targets = make([]rolloutsv1alpha1.CompositionTarget, 0, len(names))
	for _, name := range names {
		targets = append(targets, byName[name])
	}

	discoveredGroups = make([]string, 0, len(groupSet))
	for g := range groupSet {
		discoveredGroups = append(discoveredGroups, g)
	}
	sort.Strings(discoveredGroups)
	return targets, discoveredGroups
}

func governedNames(targets []rolloutsv1alpha1.CompositionTarget) []string {
	names := make([]string, 0, len(targets))
	for i := range targets {
		names = append(names, targets[i].Name)
	}
	return names
}

func (r *CompositionRolloutReconciler) listCompositionRefs(ctx context.Context, cc clusterClients) ([]compositionRef, error) {
	ul, err := cc.dynamic.Resource(compositionGVR).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list Compositions: %w", err)
	}
	out := make([]compositionRef, 0, len(ul.Items))
	for i := range ul.Items {
		ref, ok := compositionRefFromUnstructured(&ul.Items[i])
		if !ok {
			continue
		}
		out = append(out, ref)
	}
	return out, nil
}

func compositionRefFromUnstructured(u *unstructured.Unstructured) (compositionRef, bool) {
	apiVersion, _, _ := unstructured.NestedString(u.Object, "spec", "compositeTypeRef", "apiVersion")
	if apiVersion == "" {
		return compositionRef{}, false
	}
	gv, err := schema.ParseGroupVersion(apiVersion)
	if err != nil || gv.Group == "" {
		return compositionRef{}, false
	}
	return compositionRef{name: u.GetName(), group: gv.Group}, true
}

func (r *CompositionRolloutReconciler) resolveGovernedTargets(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
) ([]rolloutsv1alpha1.CompositionTarget, error) {
	targets := cr.Spec.Compositions
	var discovered []string
	if len(cr.Spec.APIGroups) > 0 {
		refs, err := r.listCompositionRefs(ctx, cc)
		if err != nil {
			return nil, err
		}
		targets, discovered = expandGovernedTargets(cr.Spec.Compositions, cr.Spec.APIGroups, refs)
	}
	cr.Status.GovernedCompositions = governedNames(targets)
	cr.Status.DiscoveredAPIGroups = discovered
	pruneWithdrawnCompositions(&cr.Status)
	return targets, nil
}

// Only a successful expansion, including an empty one, can withdraw a
// composition. Its append-only triggers remain in spec across re-entry.
func pruneWithdrawnCompositions(status *rolloutsv1alpha1.CompositionRolloutStatus) {
	governed := make(map[string]bool, len(status.GovernedCompositions))
	for _, name := range status.GovernedCompositions {
		governed[name] = true
	}
	status.Rollouts = slices.DeleteFunc(status.Rollouts, func(st rolloutsv1alpha1.CompositionRolloutState) bool {
		if governed[st.Composition] {
			return false
		}
		if len(st.AcknowledgedTriggers) > 0 {
			if status.RetiredTriggers == nil {
				status.RetiredTriggers = make(map[string][]rolloutsv1alpha1.AcknowledgedTrigger)
			}
			status.RetiredTriggers[st.Composition] = st.AcknowledgedTriggers
		}
		return true
	})
	status.NotificationMisses = slices.DeleteFunc(status.NotificationMisses, func(miss rolloutsv1alpha1.NotificationMiss) bool {
		return !governed[miss.Composition]
	})
}

// claimsComposition reports whether this rollout governs compositionName,
// using explicit spec, status expansion, or a live apiGroups match on group.
func claimsComposition(cr *rolloutsv1alpha1.CompositionRollout, compositionName, group string) bool {
	for i := range cr.Spec.Compositions {
		if cr.Spec.Compositions[i].Name == compositionName {
			return true
		}
	}
	for _, name := range cr.Status.GovernedCompositions {
		if name == compositionName {
			return true
		}
	}
	if group == "" || len(cr.Spec.APIGroups) == 0 {
		return false
	}
	for _, ag := range cr.Spec.APIGroups {
		match := ag.Match
		if match == "" {
			match = rolloutsv1alpha1.APIGroupMatchExact
		}
		if xp.MatchesAPIGroup(ag.Name, group, match) {
			return true
		}
	}
	return false
}
