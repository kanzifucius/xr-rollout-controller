package rollout

import (
	"reflect"
	"testing"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

func TestIsAcknowledged(t *testing.T) {
	t.Parallel()
	ack := []rolloutsv1alpha1.AcknowledgedTrigger{
		{Action: rolloutsv1alpha1.TriggerStart, Revision: "comp-v1", Outcome: TriggerOutcomeApplied},
		{Action: rolloutsv1alpha1.TriggerApprove, Revision: "comp-v3", Outcome: TriggerOutcomeApplied},
	}

	if !IsAcknowledged(ack, rolloutsv1alpha1.TriggerStart, "comp-v1") {
		t.Fatal("expected start v1 acknowledged")
	}
	if IsAcknowledged(ack, rolloutsv1alpha1.TriggerStart, "comp-v2") {
		t.Fatal("expected start v2 not acknowledged")
	}
	if IsAcknowledged(ack, rolloutsv1alpha1.TriggerResume, "comp-v1") {
		t.Fatal("expected resume not acknowledged")
	}
}

func TestTriggerMatchesRevision(t *testing.T) {
	t.Parallel()
	startEmpty := &rolloutsv1alpha1.RolloutTrigger{Action: rolloutsv1alpha1.TriggerStart}
	if !TriggerMatchesRevision(startEmpty, "comp-v5") {
		t.Fatal("start without revision should match any")
	}
	startV3 := &rolloutsv1alpha1.RolloutTrigger{Action: rolloutsv1alpha1.TriggerStart, Revision: "comp-v3"}
	if !TriggerMatchesRevision(startV3, "comp-v3") {
		t.Fatal("start with revision should match")
	}
	if TriggerMatchesRevision(startV3, "comp-v4") {
		t.Fatal("start with revision should not match other revision")
	}
	approve := &rolloutsv1alpha1.RolloutTrigger{Action: rolloutsv1alpha1.TriggerApprove, Revision: "comp-v3"}
	if !TriggerMatchesRevision(approve, "comp-v3") {
		t.Fatal("approve must match exact revision")
	}
	if TriggerMatchesRevision(approve, "") {
		t.Fatal("approve requires revision")
	}
}

func TestFindPendingTrigger(t *testing.T) {
	t.Parallel()
	triggers := []rolloutsv1alpha1.RolloutTrigger{
		{Composition: "other", Action: rolloutsv1alpha1.TriggerStart},
		{Composition: "comp", Action: rolloutsv1alpha1.TriggerStart, Revision: "comp-v1"},
		{Composition: "comp", Action: rolloutsv1alpha1.TriggerApprove, Revision: "comp-v2"},
	}
	ack := []rolloutsv1alpha1.AcknowledgedTrigger{
		{Action: rolloutsv1alpha1.TriggerStart, Revision: "comp-v1", Outcome: TriggerOutcomeApplied},
	}

	pending := FindPendingTrigger(triggers, ack, "comp")
	if pending == nil || pending.Action != rolloutsv1alpha1.TriggerApprove {
		t.Fatalf("expected approve trigger, got %#v", pending)
	}

	if FindPendingTrigger(nil, nil, "comp") != nil {
		t.Fatal("expected nil when no triggers")
	}
}

func TestApplyCycleChange(t *testing.T) {
	t.Parallel()
	previous := map[string]string{"service": "old"}
	startMeta := map[string]string{"service": "payments", "env": "dev"}
	tests := []struct {
		name       string
		out        Output
		trigger    *rolloutsv1alpha1.RolloutTrigger
		wantNumber string
		wantMeta   map[string]string
	}{
		{
			name: "applied start copies the ticket and metadata",
			out:  Output{StartRollout: true, TriggerOutcome: TriggerOutcomeApplied},
			trigger: &rolloutsv1alpha1.RolloutTrigger{
				Action:       rolloutsv1alpha1.TriggerStart,
				ChangeNumber: "CHG0012345",
				Metadata:     startMeta,
			},
			wantNumber: "CHG0012345",
			wantMeta:   startMeta,
		},
		{
			name: "empty change number clears the previous ticket",
			out:  Output{StartRollout: true, TriggerOutcome: TriggerOutcomeApplied},
			trigger: &rolloutsv1alpha1.RolloutTrigger{
				Action:   rolloutsv1alpha1.TriggerStart,
				Metadata: startMeta,
			},
			wantMeta: startMeta,
		},
		{
			name: "applied start with no metadata clears the previous map",
			out:  Output{StartRollout: true, TriggerOutcome: TriggerOutcomeApplied},
			trigger: &rolloutsv1alpha1.RolloutTrigger{
				Action:       rolloutsv1alpha1.TriggerStart,
				ChangeNumber: "CHG0012345",
			},
			wantNumber: "CHG0012345",
		},
		{
			name: "auto start clears the previous cycle",
			out:  Output{StartRollout: true},
		},
		{
			name: "supersede clears the previous cycle",
			out:  Output{StartRollout: true, Supersede: true},
		},
		{
			name: "stale start leaves the current cycle",
			out:  Output{AcknowledgeTrigger: true, TriggerOutcome: TriggerOutcomeStale},
			trigger: &rolloutsv1alpha1.RolloutTrigger{
				Action:       rolloutsv1alpha1.TriggerStart,
				ChangeNumber: "CHG9",
				Metadata:     startMeta,
			},
			wantNumber: "CHG0012345",
			wantMeta:   previous,
		},
		{
			name: "approve leaves the current cycle",
			out:  Output{AcknowledgeTrigger: true, TriggerOutcome: TriggerOutcomeApplied},
			trigger: &rolloutsv1alpha1.RolloutTrigger{
				Action:       rolloutsv1alpha1.TriggerApprove,
				ChangeNumber: "CHG9",
				Metadata:     startMeta,
			},
			wantNumber: "CHG0012345",
			wantMeta:   previous,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			state := &rolloutsv1alpha1.CompositionRolloutState{
				ChangeNumber: "CHG0012345",
				Metadata:     map[string]string{"service": "old"},
			}
			ApplyCycleChange(state, tt.out, tt.trigger)
			if state.ChangeNumber != tt.wantNumber {
				t.Fatalf("changeNumber = %q, want %q", state.ChangeNumber, tt.wantNumber)
			}
			if !reflect.DeepEqual(state.Metadata, tt.wantMeta) {
				t.Fatalf("metadata = %#v, want %#v", state.Metadata, tt.wantMeta)
			}
		})
	}
}

func TestApplyCycleChangeDoesNotAliasMetadata(t *testing.T) {
	t.Parallel()
	meta := map[string]string{"service": "payments"}
	trigger := &rolloutsv1alpha1.RolloutTrigger{
		Action:       rolloutsv1alpha1.TriggerStart,
		ChangeNumber: "CHG0012345",
		Metadata:     meta,
	}
	state := &rolloutsv1alpha1.CompositionRolloutState{}
	ApplyCycleChange(state, Output{StartRollout: true, TriggerOutcome: TriggerOutcomeApplied}, trigger)
	meta["service"] = "changed"
	if state.Metadata["service"] != "payments" {
		t.Fatalf("metadata = %#v, want a copy", state.Metadata)
	}
}

func TestTransitionStartCopiesChangeOntoTheCycle(t *testing.T) {
	t.Parallel()
	trigger := &rolloutsv1alpha1.RolloutTrigger{
		Action:       rolloutsv1alpha1.TriggerStart,
		ChangeNumber: "CHG0012345",
		Metadata:     map[string]string{"service": "payments"},
	}
	out := Transition(Input{
		Phase:              rolloutsv1alpha1.PhaseIdle,
		LatestRevisionName: "comp-v2",
		Trigger:            trigger,
	})
	state := &rolloutsv1alpha1.CompositionRolloutState{ChangeNumber: "old"}
	ApplyCycleChange(state, out, trigger)
	if state.ChangeNumber != "CHG0012345" || state.Metadata["service"] != "payments" {
		t.Fatalf("cycle = %q %#v", state.ChangeNumber, state.Metadata)
	}
}

func TestTransitionStaleStartKeepsTheCurrentTicket(t *testing.T) {
	t.Parallel()
	trigger := &rolloutsv1alpha1.RolloutTrigger{
		Action:       rolloutsv1alpha1.TriggerStart,
		Revision:     "comp-v1",
		ChangeNumber: "CHG9",
	}
	out := Transition(Input{
		Phase:              rolloutsv1alpha1.PhaseIdle,
		LatestRevisionName: "comp-v2",
		Trigger:            trigger,
	})
	state := &rolloutsv1alpha1.CompositionRolloutState{ChangeNumber: "CHG0012345"}
	ApplyCycleChange(state, out, trigger)
	if state.ChangeNumber != "CHG0012345" {
		t.Fatalf("changeNumber = %q", state.ChangeNumber)
	}
}

func TestTransitionAutoStartClearsTheTicket(t *testing.T) {
	t.Parallel()
	out := Transition(Input{
		Phase:                rolloutsv1alpha1.PhaseIdle,
		AutoStart:            true,
		LatestRevisionName:   "comp-v3",
		LatestRevisionNumber: 3,
		TargetRevisionName:   "comp-v2",
		TargetRevisionNumber: 2,
	})
	state := &rolloutsv1alpha1.CompositionRolloutState{
		ChangeNumber: "CHG0012345",
		Metadata:     map[string]string{"service": "payments"},
	}
	ApplyCycleChange(state, out, nil)
	if state.ChangeNumber != "" || state.Metadata != nil {
		t.Fatalf("cycle = %q %#v", state.ChangeNumber, state.Metadata)
	}
}
