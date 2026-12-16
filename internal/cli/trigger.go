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

package cli

import (
	"context"

	"sigs.k8s.io/controller-runtime/pkg/client"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/triggerssa"
)

// FieldManager owns the CLI's trigger entries and nothing else.
const FieldManager = "xr-rollout-cli"

// AppendRolloutTrigger server-side applies one CompositionRollout trigger.
// The patch body is only spec.triggers. Entries this field manager already
// owns are sent again so they stay. Entries owned by anyone else are left out
// of the patch and stay on the object.
func AppendRolloutTrigger(ctx context.Context, cl client.Client, rolloutName string, trigger rolloutsv1alpha1.RolloutTrigger) error {
	return triggerssa.AppendRolloutTrigger(ctx, cl, FieldManager, rolloutName, trigger)
}

// AppendPipelineTrigger server-side applies one PromotionPipeline trigger.
func AppendPipelineTrigger(ctx context.Context, cl client.Client, pipelineName string, trigger rolloutsv1alpha1.PromotionTrigger) error {
	return triggerssa.AppendPipelineTrigger(ctx, cl, FieldManager, pipelineName, trigger)
}
