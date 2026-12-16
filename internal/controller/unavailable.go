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
	"fmt"

	ctrl "sigs.k8s.io/controller-runtime"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/metrics"
)

// noteCompositionUnavailable pauses one composition so siblings can continue.
// Used when list/discover/watch for that composition fails (missing Composition,
// no revisions, RESTMapping, XR list, watch registration). CredentialDenied is
// handled separately. The pause clears on the next reconcile that gets past
// those steps (same idea as CredentialUnavailable).
func (r *CompositionRolloutReconciler) noteCompositionUnavailable(
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	target rolloutsv1alpha1.CompositionTarget,
	state *rolloutsv1alpha1.CompositionRolloutState,
	err error,
) {
	if err == nil {
		return
	}
	already := state.Phase == rolloutsv1alpha1.PhasePaused &&
		state.PauseReason != nil &&
		state.PauseReason.Reason == rolloutsv1alpha1.PauseReasonCompositionUnavailable &&
		state.PauseReason.Message == err.Error()
	if state.Phase != rolloutsv1alpha1.PhasePaused {
		prev := state.Phase
		if prev == "" {
			prev = rolloutsv1alpha1.PhaseIdle
		}
		state.PhaseBeforePause = prev
	}
	state.Phase = rolloutsv1alpha1.PhasePaused
	state.PauseReason = &rolloutsv1alpha1.PauseReason{
		Reason:  rolloutsv1alpha1.PauseReasonCompositionUnavailable,
		Message: err.Error(),
	}
	if already {
		return
	}
	metrics.IncPause(cc.cluster, cr.Name, target.Name, rolloutsv1alpha1.PauseReasonCompositionUnavailable, r.MetricsAggregateOnly)
	if cc.recorder != nil {
		cc.recorder.Eventf(cr, "Warning", "RolloutPaused", "composition %s paused: %s", target.Name, err.Error())
	}
}

func clearCompositionUnavailable(state *rolloutsv1alpha1.CompositionRolloutState) {
	if state.Phase != rolloutsv1alpha1.PhasePaused || state.PauseReason == nil {
		return
	}
	if state.PauseReason.Reason != rolloutsv1alpha1.PauseReasonCompositionUnavailable {
		return
	}
	restore := state.PhaseBeforePause
	if restore == "" {
		restore = rolloutsv1alpha1.PhaseIdle
	}
	state.Phase = restore
	state.PauseReason = nil
	state.PhaseBeforePause = ""
}

// writeGovernedExpandFailed pauses known compositions when listing Compositions
// for apiGroups discovery fails, then writes status without aborting siblings.
func (r *CompositionRolloutReconciler) writeGovernedExpandFailed(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	beforeRollouts []rolloutsv1alpha1.CompositionRolloutState,
	beforeStatus *rolloutsv1alpha1.CompositionRolloutStatus,
	err error,
) (ctrl.Result, error) {
	wrapped := fmt.Errorf("list Compositions for apiGroups: %w", err)
	names := claimedCompositionNames(cr)
	if len(names) == 0 {
		for i := range cr.Spec.Compositions {
			names = append(names, cr.Spec.Compositions[i].Name)
		}
	}
	for _, name := range names {
		st := findCompositionState(&cr.Status, name)
		r.noteCompositionUnavailable(cc, cr, rolloutsv1alpha1.CompositionTarget{Name: name}, st, wrapped)
	}
	cr.Status.ObservedGeneration = cr.Generation
	updateRolloutConditions(cr)
	r.deliverNotifications(ctx, cc.apiClient(), cc.recorder, cc.cluster, cc.environment, beforeRollouts, cr)
	if uerr := updateStatusIfChanged(ctx, cc.apiClient(), cr, beforeStatus); uerr != nil {
		return ctrl.Result{}, uerr
	}
	return ctrl.Result{RequeueAfter: periodicRequeue}, nil
}
