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

package rollout

import rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"

// Input is a snapshot of per-composition rollout state fed into Transition.
type Input struct {
	Phase                 rolloutsv1alpha1.RolloutPhase
	Suspend               bool
	AutoStart             bool
	OnNewRevision         rolloutsv1alpha1.NewRevisionPolicy
	PromotionPolicy       rolloutsv1alpha1.PromotionPolicy
	LatestRevisionName    string
	LatestRevisionNumber  int64
	TargetRevisionName    string
	TargetRevisionNumber  int64
	AbortedRevision       string
	CanaryAllPatched      bool
	CanaryHealthy         bool
	CanaryFailed          bool
	SoakPassed            bool
	SoakFailed            bool
	WavesComplete         bool
	WaveFailed            bool
	TargetRevisionMissing bool
	Trigger               *rolloutsv1alpha1.RolloutTrigger
	PhaseBeforePause      rolloutsv1alpha1.RolloutPhase
}

// Output is the pure state-machine decision for one reconcile step.
type Output struct {
	Phase              rolloutsv1alpha1.RolloutPhase
	PauseReason        *rolloutsv1alpha1.PauseReason
	PhaseBeforePause   rolloutsv1alpha1.RolloutPhase
	AcknowledgeTrigger bool
	TriggerOutcome     string
	StartRollout       bool
	ClearAbort         bool
	MarkAborted        bool
	MarkCompleted      bool
	EnterSoak          bool
	EnterPromoting     bool
	Supersede          bool
}

// Transition computes the next rollout phase and side effects from Input.
func Transition(in Input) Output {
	out := Output{
		Phase:            in.Phase,
		PhaseBeforePause: in.PhaseBeforePause,
	}

	if in.Phase == rolloutsv1alpha1.PhaseAborted || in.Phase == rolloutsv1alpha1.PhaseCompleted {
		out.Phase = rolloutsv1alpha1.PhaseIdle
		if in.Phase == rolloutsv1alpha1.PhaseCompleted {
			out.MarkCompleted = false
		}
		return out
	}

	if in.Suspend {
		return suspendOutput(in)
	}

	if in.Trigger != nil {
		if handled, trigOut := applyTrigger(in); handled {
			// Even a stale trigger can leave a patching phase active. Abort
			// needs no target, and Start binds a fresh one from the live list.
			if in.TargetRevisionMissing && !trigOut.StartRollout && isMidRollout(trigOut.Phase) {
				paused := targetRevisionGoneOutput(in)
				paused.AcknowledgeTrigger = true
				paused.TriggerOutcome = TriggerOutcomeStale
				return paused
			}
			return trigOut
		}
	}

	if in.TargetRevisionMissing && isMidRollout(in.Phase) {
		return targetRevisionGoneOutput(in)
	}

	if newerRevisionPending(in) && in.OnNewRevision == rolloutsv1alpha1.NewRevisionRestart && isMidRollout(in.Phase) {
		return supersedeOutput()
	}

	switch in.Phase {
	case rolloutsv1alpha1.PhaseIdle:
		return idleProgress(in, out)
	case rolloutsv1alpha1.PhaseCanarying:
		return canaryingProgress(in, out)
	case rolloutsv1alpha1.PhaseSoaking:
		return soakingProgress(in, out)
	case rolloutsv1alpha1.PhaseAwaitingApproval:
		return out
	case rolloutsv1alpha1.PhasePromoting:
		return promotingProgress(in, out)
	case rolloutsv1alpha1.PhasePaused:
		return out
	case rolloutsv1alpha1.PhaseCompleted, rolloutsv1alpha1.PhaseAborted:
		return out
	default:
		return impossiblePhase(in.Phase, out)
	}
}

type never = struct{}

func suspendOutput(in Input) Output {
	phaseBefore := in.PhaseBeforePause
	if in.Phase != rolloutsv1alpha1.PhasePaused {
		phaseBefore = in.Phase
	}
	return Output{
		Phase:            rolloutsv1alpha1.PhasePaused,
		PauseReason:      pauseReasonSuspended(),
		PhaseBeforePause: phaseBefore,
	}
}

func impossiblePhase(phase rolloutsv1alpha1.RolloutPhase, out Output) Output {
	switch phase {
	case rolloutsv1alpha1.PhaseIdle,
		rolloutsv1alpha1.PhaseCanarying,
		rolloutsv1alpha1.PhaseSoaking,
		rolloutsv1alpha1.PhaseAwaitingApproval,
		rolloutsv1alpha1.PhasePromoting,
		rolloutsv1alpha1.PhasePaused,
		rolloutsv1alpha1.PhaseCompleted,
		rolloutsv1alpha1.PhaseAborted:
		return out
	default:
		var n never
		_ = n
		return out
	}
}

func pauseReasonSuspended() *rolloutsv1alpha1.PauseReason {
	return &rolloutsv1alpha1.PauseReason{
		Reason: rolloutsv1alpha1.PauseReasonSuspended,
	}
}

func pauseReasonCanaryUnhealthy() *rolloutsv1alpha1.PauseReason {
	return &rolloutsv1alpha1.PauseReason{
		Reason: rolloutsv1alpha1.PauseReasonCanaryUnhealthy,
	}
}

func pauseReasonStabilisationTimeout() *rolloutsv1alpha1.PauseReason {
	return &rolloutsv1alpha1.PauseReason{
		Reason: rolloutsv1alpha1.PauseReasonStabilisationTimeout,
	}
}

func targetRevisionGoneOutput(in Input) Output {
	previous := in.Phase
	if previous == rolloutsv1alpha1.PhasePaused {
		previous = in.PhaseBeforePause
	}
	return Output{
		Phase: rolloutsv1alpha1.PhasePaused,
		PauseReason: &rolloutsv1alpha1.PauseReason{
			Reason:  rolloutsv1alpha1.PauseReasonTargetRevisionGone,
			Message: "target composition revision no longer exists",
		},
		PhaseBeforePause: previous,
	}
}

func pauseReasonWaveUnhealthy() *rolloutsv1alpha1.PauseReason {
	return &rolloutsv1alpha1.PauseReason{
		Reason: rolloutsv1alpha1.PauseReasonWaveUnhealthy,
	}
}

func isMidRollout(phase rolloutsv1alpha1.RolloutPhase) bool {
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
		_ = impossiblePhase(phase, Output{})
		return false
	}
}

func newerRevisionPending(in Input) bool {
	if in.LatestRevisionName == "" {
		return false
	}
	if in.LatestRevisionName == in.AbortedRevision {
		return false
	}
	if in.TargetRevisionNumber == 0 {
		return in.LatestRevisionNumber > 0
	}
	return in.LatestRevisionNumber > in.TargetRevisionNumber
}

func supersedeOutput() Output {
	return Output{
		Phase:        rolloutsv1alpha1.PhaseCanarying,
		StartRollout: true,
		Supersede:    true,
	}
}

func applyTrigger(in Input) (bool, Output) {
	t := in.Trigger
	out := Output{
		Phase:            in.Phase,
		PhaseBeforePause: in.PhaseBeforePause,
	}

	switch t.Action {
	case rolloutsv1alpha1.TriggerStart:
		return applyStartTrigger(in, out)
	case rolloutsv1alpha1.TriggerApprove:
		return applyApproveTrigger(in, out)
	case rolloutsv1alpha1.TriggerResume:
		return applyResumeTrigger(in, out)
	case rolloutsv1alpha1.TriggerAbort:
		return applyAbortTrigger(in, out)
	default:
		_ = impossibleTriggerAction(t.Action)
		return false, out
	}
}

//nolint:unparam // the result exists only to force exhaustive switch handling
func impossibleTriggerAction(action rolloutsv1alpha1.TriggerAction) never {
	switch action {
	case rolloutsv1alpha1.TriggerStart,
		rolloutsv1alpha1.TriggerApprove,
		rolloutsv1alpha1.TriggerResume,
		rolloutsv1alpha1.TriggerAbort:
	default:
		var n never
		return n
	}
	var n never
	return n
}

// StartOutcome reports what applyStartTrigger would do with in.Trigger.
// applied is true only when the Start would enter Canarying.
// outcome is Applied, Stale, or empty when the trigger is not a Start.
func StartOutcome(in Input) (applied bool, outcome string) {
	if in.Trigger == nil || in.Trigger.Action != rolloutsv1alpha1.TriggerStart {
		return false, ""
	}
	if in.Phase != rolloutsv1alpha1.PhaseIdle {
		return false, TriggerOutcomeStale
	}
	if in.LatestRevisionName == "" || in.LatestRevisionName == in.AbortedRevision {
		return false, TriggerOutcomeStale
	}
	if in.Trigger.Revision != "" && in.Trigger.Revision != in.LatestRevisionName {
		return false, TriggerOutcomeStale
	}
	return true, TriggerOutcomeApplied
}

func applyStartTrigger(in Input, out Output) (bool, Output) {
	applied, outcome := StartOutcome(in)
	if outcome == "" {
		return false, out
	}
	out.AcknowledgeTrigger = true
	out.TriggerOutcome = outcome
	if !applied {
		return true, out
	}
	out.Phase = rolloutsv1alpha1.PhaseCanarying
	out.StartRollout = true
	out.ClearAbort = true
	return true, out
}

func applyApproveTrigger(in Input, out Output) (bool, Output) {
	if in.Phase != rolloutsv1alpha1.PhaseAwaitingApproval {
		out.AcknowledgeTrigger = true
		out.TriggerOutcome = TriggerOutcomeStale
		return true, out
	}
	if !TriggerMatchesRevision(in.Trigger, in.TargetRevisionName) {
		out.AcknowledgeTrigger = true
		out.TriggerOutcome = TriggerOutcomeStale
		return true, out
	}
	out.AcknowledgeTrigger = true
	out.TriggerOutcome = TriggerOutcomeApplied
	out.Phase = rolloutsv1alpha1.PhasePromoting
	out.EnterPromoting = true
	return true, out
}

func applyResumeTrigger(in Input, out Output) (bool, Output) {
	if in.Phase != rolloutsv1alpha1.PhasePaused {
		out.AcknowledgeTrigger = true
		out.TriggerOutcome = TriggerOutcomeStale
		return true, out
	}
	if !TriggerMatchesRevision(in.Trigger, in.TargetRevisionName) {
		out.AcknowledgeTrigger = true
		out.TriggerOutcome = TriggerOutcomeStale
		return true, out
	}
	resumePhase := in.PhaseBeforePause
	if resumePhase == "" {
		resumePhase = rolloutsv1alpha1.PhaseCanarying
	}
	out.AcknowledgeTrigger = true
	out.TriggerOutcome = TriggerOutcomeApplied
	out.Phase = resumePhase
	out.PhaseBeforePause = ""
	out.PauseReason = nil
	return true, out
}

func applyAbortTrigger(in Input, out Output) (bool, Output) {
	switch in.Phase {
	case rolloutsv1alpha1.PhaseAwaitingApproval, rolloutsv1alpha1.PhasePaused:
	case rolloutsv1alpha1.PhaseIdle,
		rolloutsv1alpha1.PhaseCanarying,
		rolloutsv1alpha1.PhaseSoaking,
		rolloutsv1alpha1.PhasePromoting,
		rolloutsv1alpha1.PhaseCompleted,
		rolloutsv1alpha1.PhaseAborted:
		out.AcknowledgeTrigger = true
		out.TriggerOutcome = TriggerOutcomeStale
		return true, out
	default:
		_ = impossiblePhase(in.Phase, out)
		out.AcknowledgeTrigger = true
		out.TriggerOutcome = TriggerOutcomeStale
		return true, out
	}
	if !TriggerMatchesRevision(in.Trigger, in.TargetRevisionName) {
		out.AcknowledgeTrigger = true
		out.TriggerOutcome = TriggerOutcomeStale
		return true, out
	}
	out.AcknowledgeTrigger = true
	out.TriggerOutcome = TriggerOutcomeApplied
	out.Phase = rolloutsv1alpha1.PhaseAborted
	out.MarkAborted = true
	return true, out
}

func idleProgress(in Input, out Output) Output {
	if !in.AutoStart || !newerRevisionPending(in) {
		return out
	}
	out.Phase = rolloutsv1alpha1.PhaseCanarying
	out.StartRollout = true
	out.ClearAbort = true
	return out
}

func canaryingProgress(in Input, out Output) Output {
	if in.CanaryFailed {
		out.Phase = rolloutsv1alpha1.PhasePaused
		out.PauseReason = pauseReasonCanaryUnhealthy()
		out.PhaseBeforePause = rolloutsv1alpha1.PhaseCanarying
		return out
	}
	if in.CanaryAllPatched {
		out.Phase = rolloutsv1alpha1.PhaseSoaking
		out.EnterSoak = true
	}
	return out
}

func soakingProgress(in Input, out Output) Output {
	if in.CanaryFailed {
		out.Phase = rolloutsv1alpha1.PhasePaused
		out.PauseReason = pauseReasonStabilisationTimeout()
		out.PhaseBeforePause = rolloutsv1alpha1.PhaseSoaking
		return out
	}
	if in.SoakFailed {
		out.Phase = rolloutsv1alpha1.PhasePaused
		out.PauseReason = pauseReasonCanaryUnhealthy()
		out.PhaseBeforePause = rolloutsv1alpha1.PhaseSoaking
		return out
	}
	if !in.SoakPassed {
		return out
	}
	switch in.PromotionPolicy {
	case rolloutsv1alpha1.PromotionAutoPromote:
		out.Phase = rolloutsv1alpha1.PhasePromoting
		out.EnterPromoting = true
	case rolloutsv1alpha1.PromotionManualApproval:
		out.Phase = rolloutsv1alpha1.PhaseAwaitingApproval
	default:
		_ = impossiblePromotionPolicy(in.PromotionPolicy)
		out.Phase = rolloutsv1alpha1.PhaseAwaitingApproval
	}
	return out
}

//nolint:unparam // the result exists only to force exhaustive switch handling
func impossiblePromotionPolicy(policy rolloutsv1alpha1.PromotionPolicy) never {
	switch policy {
	case rolloutsv1alpha1.PromotionAutoPromote, rolloutsv1alpha1.PromotionManualApproval:
	default:
		var n never
		return n
	}
	var n never
	return n
}

func promotingProgress(in Input, out Output) Output {
	if in.WaveFailed {
		out.Phase = rolloutsv1alpha1.PhasePaused
		out.PauseReason = pauseReasonWaveUnhealthy()
		out.PhaseBeforePause = rolloutsv1alpha1.PhasePromoting
		return out
	}
	if in.WavesComplete {
		out.Phase = rolloutsv1alpha1.PhaseCompleted
		out.MarkCompleted = true
	}
	return out
}
