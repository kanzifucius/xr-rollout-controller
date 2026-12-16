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

import (
	"fmt"
	"math/rand"
	"testing"
	"testing/quick"
	"time"

	"k8s.io/apimachinery/pkg/util/intstr"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

// Property-based checks that mirror verification/CompositionRollout.tla.
// They exercise the pure Transition / canary / wave helpers with random
// sequences so the Go decision logic stays honest against the same rules.

var knownPhases = []rolloutsv1alpha1.RolloutPhase{
	rolloutsv1alpha1.PhaseIdle,
	rolloutsv1alpha1.PhaseCanarying,
	rolloutsv1alpha1.PhaseSoaking,
	rolloutsv1alpha1.PhaseAwaitingApproval,
	rolloutsv1alpha1.PhasePromoting,
	rolloutsv1alpha1.PhasePaused,
	rolloutsv1alpha1.PhaseCompleted,
	rolloutsv1alpha1.PhaseAborted,
}

func isKnownPhase(p rolloutsv1alpha1.RolloutPhase) bool {
	for _, k := range knownPhases {
		if p == k {
			return true
		}
	}
	return false
}

func phaseIsMidRollout(p rolloutsv1alpha1.RolloutPhase) bool {
	switch p {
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

func TestPropertyTransitionPhaseAlwaysKnown(t *testing.T) {
	t.Parallel()
	cfg := &quick.Config{MaxCount: 500, Rand: rand.New(rand.NewSource(1))}
	err := quick.Check(func(seed int64) bool {
		r := rand.New(rand.NewSource(seed))
		in := randomInput(r)
		out := Transition(in)
		return isKnownPhase(out.Phase)
	}, cfg)
	if err != nil {
		t.Fatalf("phase always known: %v", err)
	}
}

func TestPropertyPromotionRequiresSoakPath(t *testing.T) {
	t.Parallel()
	cfg := &quick.Config{MaxCount: 800, Rand: rand.New(rand.NewSource(2))}
	err := quick.Check(func(seed int64) bool {
		r := rand.New(rand.NewSource(seed))
		in := randomInput(r)
		// Only observe the pure soak → gate / promote edge.
		in.Phase = rolloutsv1alpha1.PhaseSoaking
		in.Suspend = false
		in.Trigger = nil
		in.TargetRevisionMissing = false
		in.CanaryFailed = false
		in.SoakFailed = false
		out := Transition(in)
		if out.Phase == rolloutsv1alpha1.PhasePromoting || out.Phase == rolloutsv1alpha1.PhaseAwaitingApproval {
			return in.SoakPassed
		}
		if out.EnterPromoting {
			return in.SoakPassed
		}
		return true
	}, cfg)
	if err != nil {
		t.Fatalf("promotion after soak: %v", err)
	}
}

func TestPropertyApproveOnlyFromAwaitingApproval(t *testing.T) {
	t.Parallel()
	cfg := &quick.Config{MaxCount: 500, Rand: rand.New(rand.NewSource(3))}
	err := quick.Check(func(seed int64) bool {
		r := rand.New(rand.NewSource(seed))
		in := randomInput(r)
		in.Suspend = false
		in.TargetRevisionMissing = false
		in.Trigger = &rolloutsv1alpha1.RolloutTrigger{
			Action:   rolloutsv1alpha1.TriggerApprove,
			Revision: in.TargetRevisionName,
		}
		out := Transition(in)
		if out.TriggerOutcome == TriggerOutcomeApplied && out.EnterPromoting {
			return in.Phase == rolloutsv1alpha1.PhaseAwaitingApproval
		}
		return true
	}, cfg)
	if err != nil {
		t.Fatalf("approve gate: %v", err)
	}
}

func TestPropertyAbortDoesNotStartOrRevertFlags(t *testing.T) {
	t.Parallel()
	cfg := &quick.Config{MaxCount: 400, Rand: rand.New(rand.NewSource(4))}
	err := quick.Check(func(seed int64) bool {
		r := rand.New(rand.NewSource(seed))
		in := randomInput(r)
		in.Suspend = false
		in.Phase = rolloutsv1alpha1.PhaseAwaitingApproval
		in.TargetRevisionMissing = false
		in.Trigger = &rolloutsv1alpha1.RolloutTrigger{
			Action:   rolloutsv1alpha1.TriggerAbort,
			Revision: in.TargetRevisionName,
		}
		out := Transition(in)
		if out.MarkAborted {
			// Abort must not start a new rollout or claim completion.
			return !out.StartRollout && !out.MarkCompleted && out.Phase == rolloutsv1alpha1.PhaseAborted
		}
		return true
	}, cfg)
	if err != nil {
		t.Fatalf("abort side effects: %v", err)
	}
}

func TestPropertyTerminalPhasesOnlyToIdle(t *testing.T) {
	t.Parallel()
	cfg := &quick.Config{MaxCount: 200, Rand: rand.New(rand.NewSource(5))}
	err := quick.Check(func(seed int64) bool {
		r := rand.New(rand.NewSource(seed))
		in := randomInput(r)
		in.Phase = knownPhases[r.Intn(2)+6] // Completed or Aborted
		out := Transition(in)
		return out.Phase == rolloutsv1alpha1.PhaseIdle
	}, cfg)
	if err != nil {
		t.Fatalf("terminal → Idle: %v", err)
	}
}

func TestPropertySelectCanariesNeverExceedsCount(t *testing.T) {
	t.Parallel()
	cfg := &quick.Config{MaxCount: 300, Rand: rand.New(rand.NewSource(6))}
	err := quick.Check(func(seed int64) bool {
		r := rand.New(rand.NewSource(seed))
		fleet := randomCandidates(r, 1+r.Intn(20))
		count := int32(r.Intn(len(fleet) + 3)) // non-negative
		got, err := SelectCanaries(fleet, rolloutsv1alpha1.CanaryStrategyCount, &count, nil, nil, nil)
		if err != nil {
			return false
		}
		want := int(count)
		if want > len(fleet) {
			want = len(fleet)
		}
		return len(got) == want
	}, cfg)
	if err != nil {
		t.Fatalf("canary count bound: %v", err)
	}
}

func TestPropertySelectCanariesPercentBounded(t *testing.T) {
	t.Parallel()
	cfg := &quick.Config{MaxCount: 300, Rand: rand.New(rand.NewSource(7))}
	err := quick.Check(func(seed int64) bool {
		r := rand.New(rand.NewSource(seed))
		fleet := randomCandidates(r, 1+r.Intn(30))
		pct := int32(r.Intn(101))
		got, err := SelectCanaries(fleet, rolloutsv1alpha1.CanaryStrategyPercent, nil, &pct, nil, nil)
		if err != nil {
			return false
		}
		return len(got) <= len(fleet) && len(got) >= 1
	}, cfg)
	if err != nil {
		t.Fatalf("canary percent bound: %v", err)
	}
}

func TestPropertyWaveBatchNeverExceedsRemaining(t *testing.T) {
	t.Parallel()
	cfg := &quick.Config{MaxCount: 400, Rand: rand.New(rand.NewSource(8))}
	err := quick.Check(func(seed int64) bool {
		r := rand.New(rand.NewSource(seed))
		remaining := r.Intn(50)
		var batch intstr.IntOrString
		switch r.Intn(3) {
		case 0:
			batch = intstr.FromInt(r.Intn(20))
		case 1:
			batch = intstr.FromString("25%")
		default:
			batch = intstr.FromString("0%")
		}
		n := ComputeBatchSize(remaining, batch)
		if remaining <= 0 {
			return n == 0
		}
		return n >= 0 && n <= remaining
	}, cfg)
	if err != nil {
		t.Fatalf("wave batch bound: %v", err)
	}
}

func TestPropertyTransitionSequenceNoIllegalRegression(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	in := Input{
		Phase:                rolloutsv1alpha1.PhaseIdle,
		AutoStart:            true,
		PromotionPolicy:      rolloutsv1alpha1.PromotionAutoPromote,
		OnNewRevision:        rolloutsv1alpha1.NewRevisionQueue,
		LatestRevisionName:   "rev-2",
		LatestRevisionNumber: 2,
	}
	for i := 0; i < 200; i++ {
		prev := in.Phase
		mutateEnv(&in, r)
		out := Transition(in)
		if !isKnownPhase(out.Phase) {
			t.Fatalf("step %d unknown phase %q from %#v", i, out.Phase, in)
		}
		if (prev == rolloutsv1alpha1.PhaseCompleted || prev == rolloutsv1alpha1.PhaseAborted) &&
			out.Phase != rolloutsv1alpha1.PhaseIdle {
			t.Fatalf("step %d terminal %s → %s", i, prev, out.Phase)
		}
		if out.EnterPromoting && prev == rolloutsv1alpha1.PhaseSoaking && !in.SoakPassed {
			t.Fatalf("step %d promote without soak: %#v → %#v", i, in, out)
		}
		// Persist status for the next reconcile (crash-restart idempotency).
		in.Phase = out.Phase
		in.PhaseBeforePause = out.PhaseBeforePause
		if out.StartRollout {
			in.TargetRevisionName = in.LatestRevisionName
			in.TargetRevisionNumber = in.LatestRevisionNumber
			in.AbortedRevision = ""
		}
		if out.MarkAborted {
			in.AbortedRevision = in.TargetRevisionName
		}
		if out.EnterSoak {
			in.SoakPassed = false
		}
		in.Trigger = nil
	}
}

func randomInput(r *rand.Rand) Input {
	phase := knownPhases[r.Intn(len(knownPhases))]
	target := "rev-2"
	latest := "rev-3"
	in := Input{
		Phase:                 phase,
		Suspend:               r.Intn(10) == 0,
		AutoStart:             r.Intn(2) == 0,
		OnNewRevision:         []rolloutsv1alpha1.NewRevisionPolicy{rolloutsv1alpha1.NewRevisionRestart, rolloutsv1alpha1.NewRevisionQueue}[r.Intn(2)],
		PromotionPolicy:       []rolloutsv1alpha1.PromotionPolicy{rolloutsv1alpha1.PromotionAutoPromote, rolloutsv1alpha1.PromotionManualApproval}[r.Intn(2)],
		LatestRevisionName:    latest,
		LatestRevisionNumber:  3,
		TargetRevisionName:    target,
		TargetRevisionNumber:  2,
		CanaryAllPatched:      r.Intn(2) == 0,
		CanaryFailed:          r.Intn(8) == 0,
		SoakPassed:            r.Intn(2) == 0,
		SoakFailed:            r.Intn(8) == 0,
		WavesComplete:         r.Intn(2) == 0,
		WaveFailed:            r.Intn(8) == 0,
		TargetRevisionMissing: r.Intn(15) == 0,
		PhaseBeforePause:      knownPhases[r.Intn(len(knownPhases))],
	}
	if r.Intn(3) == 0 {
		actions := []rolloutsv1alpha1.TriggerAction{
			rolloutsv1alpha1.TriggerStart,
			rolloutsv1alpha1.TriggerApprove,
			rolloutsv1alpha1.TriggerResume,
			rolloutsv1alpha1.TriggerAbort,
		}
		rev := target
		if r.Intn(4) == 0 {
			rev = "stale"
		}
		in.Trigger = &rolloutsv1alpha1.RolloutTrigger{
			Action:   actions[r.Intn(len(actions))],
			Revision: rev,
		}
	}
	return in
}

func mutateEnv(in *Input, r *rand.Rand) {
	switch r.Intn(10) {
	case 0:
		in.CanaryAllPatched = true
	case 1:
		in.SoakPassed = true
		in.CanaryFailed = false
		in.SoakFailed = false
	case 2:
		in.WavesComplete = true
		in.WaveFailed = false
	case 3:
		in.LatestRevisionNumber++
		in.LatestRevisionName = "rev-new"
	case 4:
		in.Suspend = !in.Suspend
	case 5:
		in.CanaryFailed = true
	case 6:
		in.WaveFailed = true
	case 7:
		in.Trigger = &rolloutsv1alpha1.RolloutTrigger{
			Action:   rolloutsv1alpha1.TriggerApprove,
			Revision: in.TargetRevisionName,
		}
	case 8:
		in.Trigger = &rolloutsv1alpha1.RolloutTrigger{
			Action:   rolloutsv1alpha1.TriggerAbort,
			Revision: in.TargetRevisionName,
		}
	default:
		in.Trigger = &rolloutsv1alpha1.RolloutTrigger{
			Action:   rolloutsv1alpha1.TriggerResume,
			Revision: in.TargetRevisionName,
		}
	}
	if phaseIsMidRollout(in.Phase) && in.Phase == rolloutsv1alpha1.PhaseCanarying && !in.CanaryAllPatched {
		// Progress canaries occasionally.
		if r.Intn(2) == 0 {
			in.CanaryAllPatched = true
		}
	}
}

func randomCandidates(r *rand.Rand, n int) []Candidate {
	out := make([]Candidate, n)
	for i := 0; i < n; i++ {
		out[i] = Candidate{
			Namespace: "ns",
			Name:      fmt.Sprintf("xr-%d", i),
			UID:       fmt.Sprintf("uid-%d-%d", i, r.Intn(1_000_000)),
		}
	}
	return out
}
