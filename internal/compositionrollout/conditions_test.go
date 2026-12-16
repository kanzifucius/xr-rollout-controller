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
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

func TestUpdateRolloutConditionsIsStableAcrossCalls(t *testing.T) {
	cr := &rolloutsv1alpha1.CompositionRollout{}
	updateRolloutConditions(cr)
	first := cr.Status.DeepCopy()

	time.Sleep(1100 * time.Millisecond)
	updateRolloutConditions(cr)

	if !equality.Semantic.DeepEqual(first, &cr.Status) {
		t.Fatalf("status changed on an unchanged reconcile:\nbefore %+v\nafter  %+v", first, cr.Status)
	}
}
