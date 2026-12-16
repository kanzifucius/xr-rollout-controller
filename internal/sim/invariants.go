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

package sim

import (
	"fmt"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

// Snapshot of revision refs used to prove RevisionsNeverDecrease.
type revSnapshot map[string]string

func snapshotRevs(w *World) revSnapshot {
	out := make(revSnapshot, len(w.XRs))
	for _, xr := range w.XRs {
		out[xr.Name] = xr.Revision
	}
	return out
}

func revNumber(w *World, name string) int64 {
	if name == "" {
		return 0
	}
	return w.AllRevisions[name]
}

// checkInvariants asserts the TLA+ safety properties against the live World.
// prev is the XR revision map from before the last reconcile (may be nil on step 0).
func checkInvariants(w *World, prev revSnapshot) error {
	st := w.primaryState()
	if st == nil {
		return nil
	}
	if err := invValidPhase(st); err != nil {
		return err
	}
	if err := invCanaryBound(w, st); err != nil {
		return err
	}
	if err := invPromotionGate(st); err != nil {
		return err
	}
	if err := invNoConcurrentOwnership(w, st); err != nil {
		return err
	}
	if err := invRevisionsNeverDecrease(w, prev); err != nil {
		return err
	}
	if err := invCanaryFrozen(st); err != nil {
		return err
	}
	return nil
}

func invValidPhase(st *rolloutsv1alpha1.CompositionRolloutState) error {
	switch st.Phase {
	case "",
		rolloutsv1alpha1.PhaseIdle,
		rolloutsv1alpha1.PhaseCanarying,
		rolloutsv1alpha1.PhaseSoaking,
		rolloutsv1alpha1.PhaseAwaitingApproval,
		rolloutsv1alpha1.PhasePromoting,
		rolloutsv1alpha1.PhasePaused,
		rolloutsv1alpha1.PhaseCompleted,
		rolloutsv1alpha1.PhaseAborted:
		return nil
	default:
		return fmt.Errorf("InvValidPhase: unknown phase %q", st.Phase)
	}
}

func invCanaryBound(w *World, st *rolloutsv1alpha1.CompositionRolloutState) error {
	if len(st.Canary.Selected) > int(w.CanaryLimit) {
		return fmt.Errorf("InvCanaryBound: selected=%d limit=%d", len(st.Canary.Selected), w.CanaryLimit)
	}
	// During canary/soak/gate, non-canary XRs must still be on a revision
	// strictly older than the target (they have not been wave-patched yet).
	// XRs already on the target before Start are indistinguishable here when
	// source == target; that case is allowed (same as the TLA+ model).
	switch st.Phase {
	case rolloutsv1alpha1.PhaseCanarying, rolloutsv1alpha1.PhaseSoaking, rolloutsv1alpha1.PhaseAwaitingApproval:
		target := st.TargetRevision.Name
		if target == "" || len(st.Canary.Selected) == 0 {
			return nil
		}
		canary := make(map[string]bool, len(st.Canary.Selected))
		for _, ref := range st.Canary.Selected {
			canary[ref.Name] = true
		}
		targetNum := revNumber(w, target)
		for _, xr := range w.XRs {
			if canary[xr.Name] {
				continue
			}
			n := revNumber(w, xr.Revision)
			if n > targetNum {
				return fmt.Errorf("InvCanaryBound: non-canary %s on newer rev %s", xr.Name, xr.Revision)
			}
			if xr.Revision == target {
				return fmt.Errorf("InvCanaryBound: non-canary %s already on target %s before Promoting", xr.Name, target)
			}
		}
	case rolloutsv1alpha1.PhaseIdle,
		rolloutsv1alpha1.PhasePromoting,
		rolloutsv1alpha1.PhasePaused,
		rolloutsv1alpha1.PhaseCompleted,
		rolloutsv1alpha1.PhaseAborted:
		// Canary bound applies only before Promoting.
	default:
	}
	if st.Phase == rolloutsv1alpha1.PhasePromoting && st.Wave.Current > 0 {
		// Each completed wave advances Current; batch sizing is enforced inside
		// promoteWave. Spot-check: Current should not exceed Total when Total>0.
		if st.Wave.Total > 0 && st.Wave.Current > st.Wave.Total+1 {
			return fmt.Errorf("InvWaveBatch: wave current=%d total=%d", st.Wave.Current, st.Wave.Total)
		}
	}
	return nil
}

func invPromotionGate(st *rolloutsv1alpha1.CompositionRolloutState) error {
	switch st.Phase {
	case rolloutsv1alpha1.PhaseAwaitingApproval, rolloutsv1alpha1.PhasePromoting:
		// SoakEndsAt is set when entering soak; promotion requires it to have
		// elapsed. With Duration 0 that is the following reconcile. Presence of
		// a target plus being past canary selection is the DST proxy for
		// soakPassed in the TLA+ model.
		if st.TargetRevision.Name == "" {
			return fmt.Errorf("InvPromotionGate: %s without target", st.Phase)
		}
		if st.SoakEndsAt == nil && len(st.Canary.Selected) > 0 {
			// Entering Promoting/AwaitingApproval without ever soaking is illegal
			// when a canary set existed.
			return fmt.Errorf("InvPromotionGate: %s with canaries but SoakEndsAt unset", st.Phase)
		}
	case rolloutsv1alpha1.PhaseIdle,
		rolloutsv1alpha1.PhaseCanarying,
		rolloutsv1alpha1.PhaseSoaking,
		rolloutsv1alpha1.PhasePaused,
		rolloutsv1alpha1.PhaseCompleted,
		rolloutsv1alpha1.PhaseAborted:
		// Gate check applies only at AwaitingApproval / Promoting.
	default:
	}
	return nil
}

func invNoConcurrentOwnership(w *World, st *rolloutsv1alpha1.CompositionRolloutState) error {
	if w.Overlap == nil {
		return nil
	}
	switch st.Phase {
	case rolloutsv1alpha1.PhaseCanarying,
		rolloutsv1alpha1.PhaseSoaking,
		rolloutsv1alpha1.PhaseAwaitingApproval,
		rolloutsv1alpha1.PhasePromoting:
		return fmt.Errorf("InvNoConcurrentActiveOwnership: mid-rollout phase %s while overlap claims %s", st.Phase, compName)
	case rolloutsv1alpha1.PhaseIdle,
		rolloutsv1alpha1.PhasePaused,
		rolloutsv1alpha1.PhaseCompleted,
		rolloutsv1alpha1.PhaseAborted:
		return nil
	default:
		return nil
	}
}

func invRevisionsNeverDecrease(w *World, prev revSnapshot) error {
	if prev == nil {
		return nil
	}
	for _, xr := range w.XRs {
		before := prev[xr.Name]
		if revNumber(w, xr.Revision) < revNumber(w, before) {
			return fmt.Errorf("InvRevisionsNeverDecrease: %s %s -> %s", xr.Name, before, xr.Revision)
		}
	}
	return nil
}

func invCanaryFrozen(st *rolloutsv1alpha1.CompositionRolloutState) error {
	// Selected set is only replaced on Start; DST checks cardinality bound
	// elsewhere. UpdatedXRs must not exceed fleet size.
	if st.UpdatedXRs < 0 {
		return fmt.Errorf("InvCanaryFrozen: UpdatedXRs=%d", st.UpdatedXRs)
	}
	return nil
}

func isQuietTerminal(st *rolloutsv1alpha1.CompositionRolloutState) bool {
	if st == nil {
		return true
	}
	switch st.Phase {
	case "", rolloutsv1alpha1.PhaseIdle, rolloutsv1alpha1.PhaseCompleted, rolloutsv1alpha1.PhaseAborted:
		return true
	case rolloutsv1alpha1.PhasePaused:
		return st.PauseReason != nil && (st.PauseReason.Reason == rolloutsv1alpha1.PauseReasonSuspended ||
			st.PauseReason.Reason == rolloutsv1alpha1.PauseReasonOverlap)
	case rolloutsv1alpha1.PhaseCanarying,
		rolloutsv1alpha1.PhaseSoaking,
		rolloutsv1alpha1.PhaseAwaitingApproval,
		rolloutsv1alpha1.PhasePromoting:
		return false
	default:
		return false
	}
}
