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
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

func setCondition(conds *[]metav1.Condition, condType string, status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(conds, metav1.Condition{
		Type:    condType,
		Status:  status,
		Reason:  reason,
		Message: message,
	})
}

func updateRolloutConditions(cr *rolloutsv1alpha1.CompositionRollout) {
	var progressing, awaiting, paused, succeeded bool
	var pauseReason, pauseMessage, cycleMsg string

	ownerFlags := ownerTreeConditionFlags(cr.Status.OwnerTree)
	progressing, awaiting, paused = ownerFlags.progressing, ownerFlags.awaiting, ownerFlags.paused
	succeeded, pauseReason, pauseMessage, cycleMsg = ownerFlags.succeeded, ownerFlags.pauseReason, ownerFlags.pauseMessage, ownerFlags.cycleMsg

	for i := range cr.Status.Rollouts {
		st := &cr.Status.Rollouts[i]
		switch st.Phase {
		case rolloutsv1alpha1.PhaseCanarying,
			rolloutsv1alpha1.PhaseSoaking,
			rolloutsv1alpha1.PhasePromoting:
			progressing = true
		case rolloutsv1alpha1.PhaseAwaitingApproval:
			progressing = true
			awaiting = true
		case rolloutsv1alpha1.PhasePaused:
			paused = true
			if pauseReason == "" && st.PauseReason != nil {
				pauseReason, pauseMessage = st.PauseReason.Reason, st.PauseReason.Message
			}
		case rolloutsv1alpha1.PhaseCompleted:
			if cr.Status.OwnerTree == nil {
				succeeded = true
			}
		case rolloutsv1alpha1.PhaseIdle,
			rolloutsv1alpha1.PhaseAborted:
		default:
			_ = impossiblePhase(st.Phase)
		}
	}

	conds := cr.Status.Conditions
	if progressing && !paused {
		setCondition(&conds, rolloutsv1alpha1.ConditionProgressing, metav1.ConditionTrue, "Active", "One or more composition rollouts are in progress")
	} else {
		setCondition(&conds, rolloutsv1alpha1.ConditionProgressing, metav1.ConditionFalse, "Idle", "No active rollout work")
	}
	if awaiting {
		setCondition(&conds, rolloutsv1alpha1.ConditionAwaitingApproval, metav1.ConditionTrue, "ApprovalRequired", "Promotion awaiting manual approval")
	} else {
		setCondition(&conds, rolloutsv1alpha1.ConditionAwaitingApproval, metav1.ConditionFalse, "NotWaiting", "")
	}
	if paused || cr.Spec.Suspend {
		if pauseReason == "" {
			pauseReason = rolloutsv1alpha1.PauseReasonSuspended
			pauseMessage = "Rollout suspended"
		}
		if pauseMessage == "" {
			pauseMessage = "Rollout paused"
		}
		setCondition(&conds, rolloutsv1alpha1.ConditionPaused, metav1.ConditionTrue, pauseReason, pauseMessage)
	} else {
		setCondition(&conds, rolloutsv1alpha1.ConditionPaused, metav1.ConditionFalse, "Running", "")
	}
	if succeeded {
		if cycleMsg == "" {
			cycleMsg = "At least one composition rollout completed"
		}
		setCondition(&conds, rolloutsv1alpha1.ConditionSucceeded, metav1.ConditionTrue, "Completed", cycleMsg)
	} else {
		setCondition(&conds, rolloutsv1alpha1.ConditionSucceeded, metav1.ConditionFalse, "Incomplete", "")
	}
	if succeeded && !progressing && !paused && !cr.Spec.Suspend {
		setCondition(&conds, rolloutsv1alpha1.ConditionReady, metav1.ConditionTrue, "Idle", "Idle and the last cycle succeeded")
	} else {
		setCondition(&conds, rolloutsv1alpha1.ConditionReady, metav1.ConditionFalse, "NotReady", "Rollout is active, paused or has not completed a cycle")
	}
	cr.Status.Conditions = conds
}

type neverPhase struct{}

//nolint:unparam // the result exists only to force exhaustive switch handling
func impossiblePhase(ph rolloutsv1alpha1.RolloutPhase) neverPhase {
	switch ph {
	case rolloutsv1alpha1.PhaseIdle,
		rolloutsv1alpha1.PhaseCanarying,
		rolloutsv1alpha1.PhaseSoaking,
		rolloutsv1alpha1.PhaseAwaitingApproval,
		rolloutsv1alpha1.PhasePromoting,
		rolloutsv1alpha1.PhasePaused,
		rolloutsv1alpha1.PhaseCompleted,
		rolloutsv1alpha1.PhaseAborted:
	default:
		var n neverPhase
		return n
	}
	var n neverPhase
	return n
}

type neverOrdering struct{}

//nolint:unparam // the result exists only to force exhaustive switch handling
func impossibleOrdering(o rolloutsv1alpha1.Ordering) neverOrdering {
	switch o {
	case rolloutsv1alpha1.OrderingOwnerTree,
		rolloutsv1alpha1.OrderingFlat,
		"":
	default:
		var n neverOrdering
		return n
	}
	var n neverOrdering
	return n
}

type ownerTreeFlags struct {
	progressing, awaiting, paused, succeeded bool
	pauseReason, pauseMessage, cycleMsg      string
}

func ownerTreeConditionFlags(ot *rolloutsv1alpha1.OwnerTreeStatus) ownerTreeFlags {
	var f ownerTreeFlags
	progressing, awaiting, paused, succeeded := &f.progressing, &f.awaiting, &f.paused, &f.succeeded
	pauseReason, pauseMessage, cycleMsg := &f.pauseReason, &f.pauseMessage, &f.cycleMsg
	if ot != nil {
		if c := ot.Cycle; c != nil && c.Outcome == rolloutsv1alpha1.OwnerTreeOutcomeSucceeded {
			*succeeded = true
			*cycleMsg = "OwnerTree cycle " + c.ID + " succeeded"
			if c.CompletedAt != nil {
				*cycleMsg += " at " + c.CompletedAt.UTC().Format(time.RFC3339)
			}
		}
		if ot.PauseReason != nil {
			*pauseReason, *pauseMessage = ot.PauseReason.Reason, ot.PauseReason.Message
		}
		switch ot.Phase {
		case rolloutsv1alpha1.PhaseCanarying,
			rolloutsv1alpha1.PhaseSoaking,
			rolloutsv1alpha1.PhasePromoting:
			*progressing = true
		case rolloutsv1alpha1.PhaseAwaitingApproval:
			*progressing = true
			*awaiting = true
		case rolloutsv1alpha1.PhasePaused:
			*paused = true
		case rolloutsv1alpha1.PhaseCompleted,
			rolloutsv1alpha1.PhaseIdle,
			rolloutsv1alpha1.PhaseAborted,
			"":
		default:
			_ = impossiblePhase(ot.Phase)
		}
	}

	return f
}
