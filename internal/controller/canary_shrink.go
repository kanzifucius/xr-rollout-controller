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
	"context"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/metrics"
)

// shrinkCanarySelected drops frozen canary members that are no longer in the
// live Manual fleet (deleted, policy flipped to Automatic, or left the
// xrSelector). Membership is not recomputed; only missing refs are removed.
func shrinkCanarySelected(
	selected []rolloutsv1alpha1.XRRef,
	managed []unstructured.Unstructured,
) (kept, removed []rolloutsv1alpha1.XRRef) {
	if len(selected) == 0 {
		return nil, nil
	}
	present := make(map[string]struct{}, len(managed))
	for i := range managed {
		u := &managed[i]
		present[rolloutsv1alpha1.XRKey(u.GetNamespace(), u.GetName())] = struct{}{}
	}
	kept = make([]rolloutsv1alpha1.XRRef, 0, len(selected))
	for i := range selected {
		ref := selected[i]
		if _, ok := present[rolloutsv1alpha1.XRKey(ref.Namespace, ref.Name)]; ok {
			kept = append(kept, ref)
			continue
		}
		removed = append(removed, ref)
	}
	if len(removed) == 0 {
		return selected, nil
	}
	return kept, removed
}

func canaryShrinkPausesWhenEmpty(phase rolloutsv1alpha1.RolloutPhase) bool {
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
		return false
	}
}

func pauseReasonBlocksCanaryEmpty(reason string) bool {
	switch reason {
	case rolloutsv1alpha1.PauseReasonSuspended,
		rolloutsv1alpha1.PauseReasonOverlap,
		rolloutsv1alpha1.PauseReasonCredentialUnavailable,
		rolloutsv1alpha1.PauseReasonCredentialDenied,
		rolloutsv1alpha1.PauseReasonCompositionUnavailable,
		rolloutsv1alpha1.PauseReasonTargetRevisionGone,
		rolloutsv1alpha1.PauseReasonSchemaChange:
		return true
	case rolloutsv1alpha1.PauseReasonCanaryUnhealthy,
		rolloutsv1alpha1.PauseReasonWaveUnhealthy,
		rolloutsv1alpha1.PauseReasonStabilisationTimeout,
		rolloutsv1alpha1.PauseReasonPatchFailed,
		rolloutsv1alpha1.PauseReasonCanarySetEmpty,
		"":
		return false
	default:
		return false
	}
}

// reconcileCanaryShrink updates canary.selected against the live fleet.
// Returns true when the composition should stop this reconcile pass after a
// CanarySetEmpty pause (caller still writes status).
func (r *CompositionRolloutReconciler) reconcileCanaryShrink(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	target rolloutsv1alpha1.CompositionTarget,
	state *rolloutsv1alpha1.CompositionRolloutState,
	managed []unstructured.Unstructured,
	gvk schema.GroupVersionKind,
) (emptyPaused bool) {
	kept, removed := shrinkCanarySelected(state.Canary.Selected, managed)
	if len(removed) == 0 {
		return false
	}
	state.Canary.Selected = kept

	names := make([]string, 0, len(removed))
	for i := range removed {
		names = append(names, removed[i].String())
	}
	logger := rolloutLogger(ctx, cc, cr, target.Name)
	logger.Info("canary shrunk",
		"removedXRs", len(removed),
		"canaryXRs", len(kept),
		"gvk", gvk.String(),
		"removed", strings.Join(names, ","),
	)
	if cc.recorder != nil {
		cc.recorder.Eventf(cr, "Normal", "CanaryShrunk",
			"composition %s dropped %d missing canary XR(s); %d remain",
			target.Name, len(removed), len(kept))
	}

	if len(kept) > 0 {
		return false
	}

	if state.Phase == rolloutsv1alpha1.PhasePaused {
		if state.PauseReason != nil && pauseReasonBlocksCanaryEmpty(state.PauseReason.Reason) {
			return false
		}
		if !canaryShrinkPausesWhenEmpty(state.PhaseBeforePause) {
			return false
		}
	} else if !canaryShrinkPausesWhenEmpty(state.Phase) {
		return false
	}

	if state.Phase != rolloutsv1alpha1.PhasePaused {
		prev := state.Phase
		if prev == "" {
			prev = rolloutsv1alpha1.PhaseIdle
		}
		state.PhaseBeforePause = prev
	}
	state.Phase = rolloutsv1alpha1.PhasePaused
	state.PauseReason = &rolloutsv1alpha1.PauseReason{
		Reason:  rolloutsv1alpha1.PauseReasonCanarySetEmpty,
		Message: "canary set empty after members left the governed fleet",
	}
	metrics.IncPause(cc.cluster, cr.Name, target.Name, rolloutsv1alpha1.PauseReasonCanarySetEmpty, r.MetricsAggregateOnly)
	if cc.recorder != nil {
		cc.recorder.Eventf(cr, "Warning", "RolloutPaused",
			"composition %s paused: canary set empty after members left the governed fleet", target.Name)
	}
	logger.Info("rollout paused",
		"from", string(state.PhaseBeforePause),
		"reason", rolloutsv1alpha1.PauseReasonCanarySetEmpty,
		"gvk", gvk.String(),
		"listedXRs", len(managed),
	)
	return true
}

func refsLog(refs []rolloutsv1alpha1.XRRef) string {
	const max = 16
	if len(refs) == 0 {
		return ""
	}
	n := len(refs)
	if n > max {
		n = max
	}
	parts := make([]string, 0, n)
	for i := 0; i < n; i++ {
		parts = append(parts, refs[i].String())
	}
	out := strings.Join(parts, ",")
	if len(refs) > max {
		return out + ",..."
	}
	return out
}
