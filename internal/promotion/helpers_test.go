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

package promotion

import (
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

func completedFrom(phase rolloutsv1alpha1.RolloutPhase) ClusterView {
	now := metav1.Now()
	return ClusterView{
		Engaged:  true,
		Found:    true,
		HasState: true,
		State: rolloutsv1alpha1.CompositionRolloutState{
			Composition:    testComposition,
			Phase:          phase,
			TargetRevision: rolloutsv1alpha1.RevisionInfo{Name: testRevision, Revision: 7},
			CompletedAt:    &now,
		},
	}
}

func completedDestination() ClusterView {
	to := readyTo()
	done := completedFrom(rolloutsv1alpha1.PhaseIdle)
	to.State = done.State
	to.HasState = true
	return to
}

func dryRunView(v ClusterView) ClusterView {
	on := true
	v.Spec.DryRun = &on
	return v
}

func finishedSimulation() ClusterView {
	done := metav1.NewTime(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	view := dryRunView(completedFrom(rolloutsv1alpha1.PhaseIdle))
	view.State.CompletedAt = nil
	view.State.TargetRevision.Name = testRevision
	view.State.DryRun = &rolloutsv1alpha1.DryRunStatus{Active: true, CompletedAt: &done}
	return view
}

func readyTo() ClusterView {
	f := false
	return ClusterView{
		Engaged:            true,
		Found:              true,
		HasState:           true,
		LatestRevisionName: testRevision,
		RevisionPresent:    true,
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			Compositions: []rolloutsv1alpha1.CompositionTarget{{Name: testComposition}},
			AutoStart:    &f,
		},
		State: rolloutsv1alpha1.CompositionRolloutState{
			Phase: rolloutsv1alpha1.PhaseIdle,
		},
	}
}
