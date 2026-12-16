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

const (
	TriggerOutcomeApplied = "Applied"
	TriggerOutcomeStale   = "Stale"
)

// FindPendingTrigger returns the first trigger in triggers that applies to composition
// and has not yet been acknowledged.
func FindPendingTrigger(
	triggers []rolloutsv1alpha1.RolloutTrigger,
	ack []rolloutsv1alpha1.AcknowledgedTrigger,
	composition string,
) *rolloutsv1alpha1.RolloutTrigger {
	for i := range triggers {
		t := &triggers[i]
		if t.Composition != composition {
			continue
		}
		if IsAcknowledged(ack, t.Action, t.Revision) {
			continue
		}
		return t
	}
	return nil
}

// IsAcknowledged reports whether action+revision was already consumed.
func IsAcknowledged(ack []rolloutsv1alpha1.AcknowledgedTrigger, action rolloutsv1alpha1.TriggerAction, revision string) bool {
	for i := range ack {
		a := &ack[i]
		if a.Action != action {
			continue
		}
		if a.Revision != revision {
			continue
		}
		return true
	}
	return false
}

// ApplyCycleChange records the ticket for a cycle that out is opening.
// An applied Start copies changeNumber and metadata. An empty changeNumber
// clears any previous ticket. A cycle that is not opened by an applied Start
// clears both. Any other step leaves the current cycle unchanged.
func ApplyCycleChange(state *rolloutsv1alpha1.CompositionRolloutState, out Output, trigger *rolloutsv1alpha1.RolloutTrigger) {
	if state == nil || !out.StartRollout {
		return
	}
	state.ChangeNumber = ""
	state.Metadata = nil
	if trigger == nil || trigger.Action != rolloutsv1alpha1.TriggerStart || out.TriggerOutcome != TriggerOutcomeApplied {
		return
	}
	state.ChangeNumber = trigger.ChangeNumber
	state.Metadata = cloneStringMap(trigger.Metadata)
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

// TriggerMatchesRevision reports whether the trigger's revision constraint matches revision.
// Start may omit revision (matches any / latest).
func TriggerMatchesRevision(t *rolloutsv1alpha1.RolloutTrigger, revision string) bool {
	if t == nil {
		return false
	}
	if t.Action == rolloutsv1alpha1.TriggerStart {
		return t.Revision == "" || t.Revision == revision
	}
	return revision != "" && t.Revision == revision
}
