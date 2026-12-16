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

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/promotion/hop"
)

// Re-export hop decision types so reconciler code can keep a local
// variable named hop for PromotionHopStatus without shadowing the package.
type (
	ClusterView = hop.ClusterView
	HopPolicy   = hop.HopPolicy
	Decision    = hop.Decision
)

const (
	ActionNone       = hop.ActionNone
	ActionWriteStart = hop.ActionWriteStart
	ActionWait       = hop.ActionWait
	ActionBlocked    = hop.ActionBlocked
	ActionRecorded   = hop.ActionRecorded

	ReasonNoCompletedRevision    = hop.ReasonNoCompletedRevision
	ReasonPredecessorPaused      = hop.ReasonPredecessorPaused
	ReasonPredecessorAborted     = hop.ReasonPredecessorAborted
	ReasonSuspended              = hop.ReasonSuspended
	ReasonClusterNotEngaged      = hop.ReasonClusterNotEngaged
	ReasonRolloutNotFound        = hop.ReasonRolloutNotFound
	ReasonCompositionNotGoverned = hop.ReasonCompositionNotGoverned
	ReasonRevisionNotPresent     = hop.ReasonRevisionNotPresent
	ReasonRevisionNotLatest      = hop.ReasonRevisionNotLatest
	ReasonDestinationSuspended   = hop.ReasonDestinationSuspended
	ReasonDestinationPaused      = hop.ReasonDestinationPaused
	ReasonDestinationAborted     = hop.ReasonDestinationAborted
	ReasonDestinationNotIdle     = hop.ReasonDestinationNotIdle
	ReasonTriggerStale           = hop.ReasonTriggerStale
	ReasonAlreadyWritten         = hop.ReasonAlreadyWritten
	ReasonAlreadyAcknowledged    = hop.ReasonAlreadyAcknowledged
	ReasonAlreadyStarted         = hop.ReasonAlreadyStarted
	ReasonReadFailed             = hop.ReasonReadFailed
	ReasonStartWriteFailed       = hop.ReasonStartWriteFailed
	ReasonDryRun                 = hop.ReasonDryRun
	ReasonApprovalRequired       = hop.ReasonApprovalRequired
	ReasonRevisionMismatch       = hop.ReasonRevisionMismatch
	ReasonInterClusterSoak       = hop.ReasonInterClusterSoak
	ReasonFleetIncomplete        = hop.ReasonFleetIncomplete
	ReasonDryRunRecorded         = hop.ReasonDryRunRecorded

	Actor = hop.Actor
)

func DecideHop(from, to ClusterView, composition string) Decision {
	return hop.DecideHop(from, to, composition)
}

func DecideHopPolicy(from, to ClusterView, composition string, policy HopPolicy) Decision {
	return hop.DecideHopPolicy(from, to, composition, policy)
}

func ViewIsDryRun(v ClusterView) bool {
	return hop.ViewIsDryRun(v)
}

func CompletedRevision(v ClusterView) (string, bool) {
	return hop.CompletedRevision(v)
}

func Governs(spec rolloutsv1alpha1.CompositionRolloutSpec, governed []string, composition string) bool {
	return hop.Governs(spec, governed, composition)
}

func MatchingSkip(pipeline *rolloutsv1alpha1.PromotionPipeline, cluster, rolloutName, composition string) (string, bool) {
	return hop.MatchingSkip(pipeline, cluster, rolloutName, composition)
}

func ApprovePresent(pipeline *rolloutsv1alpha1.PromotionPipeline, cluster, rolloutName, composition, revision string) bool {
	return hop.ApprovePresent(pipeline, cluster, rolloutName, composition, revision)
}

func AcknowledgeUsed(pipeline *rolloutsv1alpha1.PromotionPipeline, from, to, skipRollout, approveRollout, composition, revision string, decision Decision, now time.Time) {
	hop.AcknowledgeUsed(pipeline, from, to, skipRollout, approveRollout, composition, revision, decision, now)
}

func PredecessorRevision(from ClusterView, policy HopPolicy) (string, bool, Decision, bool) {
	return hop.PredecessorRevision(from, policy)
}
