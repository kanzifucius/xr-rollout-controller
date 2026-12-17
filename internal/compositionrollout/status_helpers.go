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
	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

func clearCompositionProgress(st *rolloutsv1alpha1.CompositionRolloutState) {
	st.Canary = nil
	st.Wave = nil
	st.SoakEndsAt = nil
	st.PauseReason = nil
	st.PhaseBeforePause = ""
	st.TargetRevision = rolloutsv1alpha1.RevisionInfo{}
	st.SourceRevision = rolloutsv1alpha1.RevisionInfo{}
}

func clearOwnerTreeProgress(ot *rolloutsv1alpha1.OwnerTreeStatus) {
	ot.Canary = nil
	ot.Wave = nil
	ot.SoakEndsAt = nil
	ot.PauseReason = nil
	ot.PhaseBeforePause = ""
	ot.StartedAt = nil
	ot.CurrentGroup = ""
	ot.GroupIndex = 0
}
