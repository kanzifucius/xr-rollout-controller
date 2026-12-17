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

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/rollout"
)

// rolloutForest is the Manual XR ownerReference forest for one CompositionRollout.
type rolloutForest struct {
	forest    rollout.Forest
	stored    []unstructured.Unstructured
	byKey     map[string]*unstructured.Unstructured
	compByKey map[string]string
	// revisionByComposition is the patch target per composition (in-flight
	// target when set, otherwise the latest listed revision).
	revisionByComposition map[string]string
	// latestByComposition is the newest CompositionRevision per composition.
	latestByComposition map[string]revisionRecord
	// managedByComposition is Manual XRs keyed by composition name.
	managedByComposition   map[string][]unstructured.Unstructured
	unmanagedByComposition map[string]int32
}

func (r *CompositionRolloutReconciler) buildRolloutForest(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	targets []rolloutsv1alpha1.CompositionTarget,
) (rolloutForest, error) {
	out := rolloutForest{
		byKey:                  make(map[string]*unstructured.Unstructured),
		compByKey:              make(map[string]string),
		revisionByComposition:  make(map[string]string, len(targets)),
		latestByComposition:    make(map[string]revisionRecord, len(targets)),
		managedByComposition:   make(map[string][]unstructured.Unstructured, len(targets)),
		unmanagedByComposition: make(map[string]int32, len(targets)),
	}
	nodes := make([]rollout.TreeNode, 0)

	for i := range targets {
		target := targets[i]
		latest, err := r.listCompositionRevisions(ctx, cc, target.Name)
		if err != nil {
			return rolloutForest{}, fmt.Errorf("list revisions for %s: %w", target.Name, err)
		}
		out.latestByComposition[target.Name] = latest
		state := findCompositionState(&cr.Status, target.Name)
		rev := activeRevision(state, latest.name)
		if rev != "" {
			out.revisionByComposition[target.Name] = rev
		} else if latest.name != "" {
			out.revisionByComposition[target.Name] = latest.name
		}

		gvk, err := r.compositeTypeGVK(ctx, cc, target.Name)
		if err != nil {
			return rolloutForest{}, fmt.Errorf("resolve GVK for %s: %w", target.Name, err)
		}
		if err := r.ensureXRWatch(cc, gvk); err != nil {
			return rolloutForest{}, fmt.Errorf("watch %s: %w", gvk.String(), err)
		}
		xrs, err := r.listXRs(ctx, cc, gvk)
		if err != nil {
			return rolloutForest{}, fmt.Errorf("list XRs for %s: %w", target.Name, err)
		}
		managed, unmanaged := partitionManaged(xrs, target)
		out.managedByComposition[target.Name] = managed
		out.unmanagedByComposition[target.Name] = unmanaged
		for j := range managed {
			out.stored = append(out.stored, managed[j])
			u := &out.stored[len(out.stored)-1]
			key := rolloutsv1alpha1.XRKey(u.GetNamespace(), u.GetName())
			out.byKey[key] = u
			out.compByKey[key] = target.Name
			owners := u.GetOwnerReferences()
			ownerUIDs := make([]string, 0, len(owners))
			ownerRefs := make([]rollout.OwnerRef, 0, len(owners))
			for _, o := range owners {
				ownerRefs = append(ownerRefs, rollout.OwnerRef{UID: string(o.UID), Kind: o.Kind, Name: o.Name})
				if o.UID != types.UID("") {
					ownerUIDs = append(ownerUIDs, string(o.UID))
				}
			}
			nodes = append(nodes, rollout.TreeNode{
				Candidate: rollout.Candidate{
					Namespace: u.GetNamespace(),
					Name:      u.GetName(),
					UID:       string(u.GetUID()),
				},
				Composition: target.Name,
				APIGroup:    gvk.Group,
				OwnerUIDs:   ownerUIDs,
				Kind:        u.GetKind(),
				Owners:      ownerRefs,
			})
		}
	}

	out.forest = rollout.BuildForest(nodes)
	return out, nil
}
