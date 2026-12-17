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
	"context"

	"github.com/go-logr/logr"
	"sigs.k8s.io/controller-runtime/pkg/log"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

// rolloutLogger returns a logger with the stable CompositionRollout identity keys.
func rolloutLogger(ctx context.Context, cc clusterClients, cr *rolloutsv1alpha1.CompositionRollout, composition string) logr.Logger {
	return log.FromContext(ctx).WithValues(
		"rollout", cr.Name,
		"composition", composition,
		"cluster", cc.cluster,
		"environment", cc.environment,
	)
}

// managedLogValues are counts operators use to follow a rollout in controller logs.
func managedLogValues(state *rolloutsv1alpha1.CompositionRolloutState, pending int) []any {
	if state == nil {
		return nil
	}
	vals := []any{
		"phase", string(state.Phase),
		"totalXRs", state.TotalXRs,
		"updatedXRs", state.UpdatedXRs,
		"pendingXRs", pending,
		"healthyXRs", state.HealthyXRs,
		"unmanagedXRs", state.UnmanagedXRs,
		"targetRevision", state.TargetRevision.Name,
		"targetRevisionNumber", state.TargetRevision.Revision,
		"sourceRevision", state.SourceRevision.Name,
		"dryRun", state.DryRun != nil && state.DryRun.Active,
	}
	if n := len(state.CanarySelected()); n > 0 {
		c := state.EnsureCanary()
		vals = append(vals, "canaryXRs", n, "canaryHealthy", c.Healthy, "canaryUnhealthy", c.Unhealthy)
	}
	if state.Wave != nil && (state.Wave.Current > 0 || state.Wave.Total > 0) {
		vals = append(vals, "wave", state.Wave.Current, "waveTotal", state.Wave.Total)
	}
	if state.PauseReason != nil {
		vals = append(vals, "pauseReason", state.PauseReason.Reason, "pauseMessage", state.PauseReason.Message)
	}
	return vals
}
