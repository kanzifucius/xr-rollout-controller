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
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/xp"
)

func (r *CompositionRolloutReconciler) listRolloutsForComposition(ctx context.Context, cc clusterClients, compName, group string) ([]rolloutsv1alpha1.CompositionRollout, error) {
	var all rolloutsv1alpha1.CompositionRolloutList
	if err := cc.client.List(ctx, &all); err != nil {
		return nil, err
	}
	if group == "" {
		for i := range all.Items {
			if len(all.Items[i].Spec.APIGroups) > 0 {
				if cc.dynamic != nil {
					comp, err := cc.dynamic.Resource(compositionGVR).Get(ctx, compName, metav1.GetOptions{})
					if err == nil {
						if ref, ok := compositionRefFromUnstructured(comp); ok {
							group = ref.group
						}
					}
				}
				break
			}
		}
	}
	out := make([]rolloutsv1alpha1.CompositionRollout, 0, len(all.Items))
	for i := range all.Items {
		if claimsComposition(&all.Items[i], compName, group) {
			out = append(out, all.Items[i])
		}
	}
	return out, nil
}

func activeRevision(state *rolloutsv1alpha1.CompositionRolloutState, latestName string) string {
	if state.TargetRevision.Name != "" && (phaseTracksTargetRevision(state.Phase) || state.Phase == rolloutsv1alpha1.PhasePaused) {
		return state.TargetRevision.Name
	}
	return latestName
}

func (r *CompositionRolloutReconciler) patchXRRevision(ctx context.Context, cc clusterClients, u *unstructured.Unstructured, revName string) error {
	// Apply only the revision name. A full-object apply would claim every other field.
	patchBase := &unstructured.Unstructured{}
	patchBase.SetGroupVersionKind(u.GroupVersionKind())
	patchBase.SetNamespace(u.GetNamespace())
	patchBase.SetName(u.GetName())
	xp.SetCompositionRevisionRef(patchBase, revName)
	// Force is safe: the apply configuration holds only the revision ref, so it
	// can take that one field from other managers and nothing else.
	return cc.client.Patch(ctx, patchBase, client.Apply, client.FieldOwner(r.FieldManager), client.ForceOwnership)
}

func phaseTracksTargetRevision(phase rolloutsv1alpha1.RolloutPhase) bool {
	switch phase {
	case rolloutsv1alpha1.PhaseCanarying,
		rolloutsv1alpha1.PhaseSoaking,
		rolloutsv1alpha1.PhaseAwaitingApproval,
		rolloutsv1alpha1.PhasePromoting:
		return true
	case rolloutsv1alpha1.PhaseIdle,
		rolloutsv1alpha1.PhasePaused,
		rolloutsv1alpha1.PhaseCompleted,
		rolloutsv1alpha1.PhaseAborted:
		return false
	default:
		_ = impossiblePhase(phase)
		return false
	}
}

func (r *CompositionRolloutReconciler) timingRequeue(state *rolloutsv1alpha1.CompositionRolloutState) time.Duration {
	now := time.Now()
	switch state.Phase {
	case rolloutsv1alpha1.PhaseSoaking:
		if state.SoakEndsAt != nil && state.SoakEndsAt.After(now) {
			return time.Until(state.SoakEndsAt.Time)
		}
	case rolloutsv1alpha1.PhasePromoting:
		if state.Wave != nil && state.Wave.WaveEndsAt != nil && state.Wave.WaveEndsAt.After(now) {
			return time.Until(state.Wave.WaveEndsAt.Time)
		}
	case rolloutsv1alpha1.PhaseIdle,
		rolloutsv1alpha1.PhaseCanarying,
		rolloutsv1alpha1.PhaseAwaitingApproval,
		rolloutsv1alpha1.PhasePaused,
		rolloutsv1alpha1.PhaseCompleted,
		rolloutsv1alpha1.PhaseAborted:
	default:
		_ = impossiblePhase(state.Phase)
	}
	return periodicRequeue
}

func findCompositionState(status *rolloutsv1alpha1.CompositionRolloutStatus, name string) *rolloutsv1alpha1.CompositionRolloutState {
	for i := range status.Rollouts {
		if status.Rollouts[i].Composition == name {
			return &status.Rollouts[i]
		}
	}
	st := rolloutsv1alpha1.CompositionRolloutState{
		Composition:          name,
		Phase:                rolloutsv1alpha1.PhaseIdle,
		AcknowledgedTriggers: status.RetiredTriggers[name],
	}
	delete(status.RetiredTriggers, name)
	status.Rollouts = append(status.Rollouts, st)
	return &status.Rollouts[len(status.Rollouts)-1]
}

func overlapMessage(self *rolloutsv1alpha1.CompositionRollout, others []rolloutsv1alpha1.CompositionRollout, cluster string) string {
	selfNames := claimedCompositionNames(self)
	for i := range others {
		other := &others[i]
		if other.Name == self.Name {
			continue
		}
		if cluster != "" && other.Spec.Cluster != cluster {
			continue
		}
		if name, ok := nameSetsOverlap(selfNames, claimedCompositionNames(other)); ok {
			return "composition " + name + " is claimed by another CompositionRollout"
		}
	}
	return ""
}

func claimedCompositionNames(cr *rolloutsv1alpha1.CompositionRollout) []string {
	if len(cr.Status.GovernedCompositions) > 0 {
		return cr.Status.GovernedCompositions
	}
	return governedNames(cr.Spec.Compositions)
}

func nameSetsOverlap(a, b []string) (string, bool) {
	set := map[string]struct{}{}
	for _, name := range a {
		set[name] = struct{}{}
	}
	for _, name := range b {
		if _, ok := set[name]; ok {
			return name, true
		}
	}
	return "", false
}
