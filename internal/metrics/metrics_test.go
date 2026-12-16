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

package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

func TestLabelsKeepLocalSeriesAndSeparateClusters(t *testing.T) {
	t.Parallel()
	rollout, composition := labels("", "team-payments", "platformdb.example.org", false)
	if rollout != "team-payments" || composition != "platformdb.example.org" {
		t.Fatalf("local = %s, %s", rollout, composition)
	}
	rollout, composition = labels("", "team-payments", "platformdb.example.org", true)
	if rollout != aggregateAll || composition != aggregateAll {
		t.Fatalf("local aggregate = %s, %s", rollout, composition)
	}
	rollout, composition = labels("prod", "team-payments", "platformdb.example.org", false)
	if rollout != "prod/team-payments" || composition != "platformdb.example.org" {
		t.Fatalf("remote = %s, %s", rollout, composition)
	}
	rollout, composition = labels("prod", "team-payments", "platformdb.example.org", true)
	if rollout != "prod/"+aggregateAll || composition != aggregateAll {
		t.Fatalf("remote aggregate = %s, %s", rollout, composition)
	}
}

func TestDeleteRolloutAndDeletePipelineCleanUpSeries(t *testing.T) {
	SetPhase("", "cleanup-rollout", "db.example.org", rolloutsv1alpha1.PhaseSoaking, false)
	SetXRCounts("", "cleanup-rollout", "db.example.org", 10, 2, 10, 0, false)
	SetCanaryUnhealthy("", "cleanup-rollout", "db.example.org", 1, false)

	if got := testutil.ToFloat64(rolloutPhase.WithLabelValues("cleanup-rollout", "db.example.org", string(rolloutsv1alpha1.PhaseSoaking))); got != 1 {
		t.Fatalf("phase gauge before delete = %v, want 1", got)
	}
	DeleteRollout("", "cleanup-rollout", "db.example.org", false)
	if got := testutil.ToFloat64(canaryUnhealthy.WithLabelValues("cleanup-rollout", "db.example.org")); got != 0 {
		t.Fatalf("canary gauge after delete = %v, want 0", got)
	}
	canaryUnhealthy.DeleteLabelValues("cleanup-rollout", "db.example.org")

	SetPromotionHops("cleanup-pipe", []PromotionHop{{
		From:        "dev",
		To:          "acc",
		Composition: "db.example.org",
		Action:      "Recorded",
		Reason:      "AlreadyWritten",
	}}, false)
	DeletePipeline("cleanup-pipe")
	promotionHopMu.Lock()
	_, exists := promotionHopSeries["cleanup-pipe"]
	promotionHopMu.Unlock()
	if exists {
		t.Fatal("expected cleanup-pipe entry removed from promotionHopSeries")
	}
}
