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

package promotion

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/xp"
)

var compositionRevisionListGVK = schema.GroupVersionKind{
	Group: "apiextensions.crossplane.io", Version: "v1", Kind: "CompositionRevisionList",
}

func viewComposition(ctx context.Context, cl client.Client, rolloutName, composition, wantRevision string) (ClusterView, error) {
	cr := &rolloutsv1alpha1.CompositionRollout{}
	if err := cl.Get(ctx, client.ObjectKey{Name: rolloutName}, cr); err != nil {
		if apierrors.IsNotFound(err) {
			return ClusterView{Engaged: true, Found: false}, nil
		}
		return ClusterView{}, fmt.Errorf("get CompositionRollout %s: %w", rolloutName, err)
	}
	view := ClusterView{
		Engaged:              true,
		Found:                true,
		Spec:                 cr.Spec,
		GovernedCompositions: append([]string(nil), cr.Status.GovernedCompositions...),
		Labels:               cr.GetLabels(),
	}
	for i := range cr.Status.Rollouts {
		if cr.Status.Rollouts[i].Composition == composition {
			view.State = cr.Status.Rollouts[i]
			view.HasState = true
			break
		}
	}
	latest, present, err := latestRevision(ctx, cl, composition, wantRevision)
	if err != nil {
		return ClusterView{}, err
	}
	view.LatestRevisionName = latest
	view.RevisionPresent = present
	return view, nil
}

func latestRevision(ctx context.Context, cl client.Client, composition, wantRevision string) (string, bool, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(compositionRevisionListGVK)
	if err := cl.List(ctx, list, client.MatchingLabels{xp.CompositionNameLabel: composition}); err != nil {
		return "", false, fmt.Errorf("list CompositionRevision for %s: %w", composition, err)
	}
	var (
		latest  string
		best    int64
		have    bool
		present bool
	)
	for i := range list.Items {
		item := &list.Items[i]
		if wantRevision != "" && item.GetName() == wantRevision {
			present = true
		}
		number, ok := revisionNumber(item)
		if !ok {
			continue
		}
		if !have || number > best || (number == best && item.GetName() > latest) {
			have = true
			best = number
			latest = item.GetName()
		}
	}
	return latest, present, nil
}

func countFleet(
	pipeline *rolloutsv1alpha1.PromotionPipeline,
	catalog hopSource,
	fromName, composition, revision string,
	selector *metav1.LabelSelector,
	read func(clusterName, rolloutName, composition, wantRevision string) (ClusterView, error),
) (int, int, error) {
	// A predecessor can engage after discovery. Other clusters' rollout
	// names alone cannot establish its fleet denominator.
	if catalog.listed != nil && !catalog.listed[fromName] {
		return 0, 0, fmt.Errorf("fleet on %s was not listed during discovery", fromName)
	}
	matching := 0
	completed := 0
	for _, rolloutName := range catalog.rollouts {
		if !containsName(catalog.compositions[rolloutName], composition) {
			continue
		}
		view, err := read(fromName, rolloutName, composition, revision)
		if err != nil {
			return 0, 0, err
		}
		// Losing the cluster mid-count is not evidence that this rollout
		// is outside the fleet. A smaller denominator could open the gate.
		if catalog.listed[fromName] && !view.Engaged {
			return 0, 0, fmt.Errorf("cluster %s disengaged while counting the fleet", fromName)
		}
		inFleet, err := inPromotionFleet(view, composition, selector)
		if err != nil {
			return 0, 0, err
		}
		if !inFleet {
			continue
		}
		matching++
		if fleetCompleted(pipeline, view, fromName, rolloutName, composition, revision) {
			completed++
		}
	}
	return matching, completed, nil
}

func inPromotionFleet(view ClusterView, composition string, selector *metav1.LabelSelector) (bool, error) {
	if !view.Found || !Governs(view.Spec, view.GovernedCompositions, composition) {
		return false, nil
	}
	return fleetSelectorMatches(selector, view.Labels)
}

func fleetCompleted(pipeline *rolloutsv1alpha1.PromotionPipeline, view ClusterView, fromName, rolloutName, composition, revision string) bool {
	if ViewIsDryRun(view) {
		return false
	}
	if rev, ok := MatchingSkip(pipeline, fromName, rolloutName, composition); ok && rev == revision {
		return true
	}
	got, ok := CompletedRevision(view)
	return ok && got == revision
}

func fleetSelectorMatches(selector *metav1.LabelSelector, lbls map[string]string) (bool, error) {
	if selector == nil {
		return true, nil
	}
	parsed, err := metav1.LabelSelectorAsSelector(selector)
	if err != nil {
		return false, fmt.Errorf("parse fleet selector: %w", err)
	}
	return parsed.Matches(labels.Set(lbls)), nil
}

func containsName(names []string, want string) bool {
	for _, name := range names {
		if name == want {
			return true
		}
	}
	return false
}

func revisionNumber(obj *unstructured.Unstructured) (int64, bool) {
	number, found, err := unstructured.NestedInt64(obj.Object, "spec", "revision")
	if err != nil || !found {
		return 0, false
	}
	return number, true
}
