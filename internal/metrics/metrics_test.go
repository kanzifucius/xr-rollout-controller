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
	"strings"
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

func TestAggregateRolloutGauges(t *testing.T) {
	defer DeleteRollout("payments")
	defer DeleteRollout("orders")
	payments := &rolloutsv1alpha1.CompositionRollout{}
	payments.Name = "payments"
	payments.Spec.Compositions = []rolloutsv1alpha1.CompositionTarget{{Name: "db"}, {Name: "queue"}}
	payments.Status.Rollouts = []rolloutsv1alpha1.CompositionRolloutState{
		{Composition: "db", Phase: rolloutsv1alpha1.PhasePaused, TotalXRs: 10, UnmanagedXRs: 2, UpdatedXRs: 4, HealthyXRs: 7, Canary: &rolloutsv1alpha1.CanaryStatus{Unhealthy: 1}},
		{Composition: "queue", Phase: rolloutsv1alpha1.PhaseSoaking, TotalXRs: 5, UpdatedXRs: 1, HealthyXRs: 5},
	}
	orders := &rolloutsv1alpha1.CompositionRollout{}
	orders.Name = "orders"
	orders.Spec.Compositions = []rolloutsv1alpha1.CompositionTarget{{Name: "cache"}}
	orders.Status.Rollouts = []rolloutsv1alpha1.CompositionRolloutState{
		{Composition: "cache", Phase: rolloutsv1alpha1.PhasePaused, TotalXRs: 7, UnmanagedXRs: 1, UpdatedXRs: 2, HealthyXRs: 3, Canary: &rolloutsv1alpha1.CanaryStatus{Unhealthy: 2}},
	}
	SetRollout("prod", payments, true)
	SetRollout("prod", orders, true)
	SetRollout("prod", payments, true)
	assertGauges(t, `
# HELP xr_rollout_phase Number of governed compositions in each rollout phase.
# TYPE xr_rollout_phase gauge
xr_rollout_phase{composition="_all",phase="Idle",rollout="prod/_all"} 0
xr_rollout_phase{composition="_all",phase="Canarying",rollout="prod/_all"} 0
xr_rollout_phase{composition="_all",phase="Soaking",rollout="prod/_all"} 1
xr_rollout_phase{composition="_all",phase="AwaitingApproval",rollout="prod/_all"} 0
xr_rollout_phase{composition="_all",phase="Promoting",rollout="prod/_all"} 0
xr_rollout_phase{composition="_all",phase="Paused",rollout="prod/_all"} 2
xr_rollout_phase{composition="_all",phase="Completed",rollout="prod/_all"} 0
xr_rollout_phase{composition="_all",phase="Aborted",rollout="prod/_all"} 0
# HELP xr_rollout_xrs XR counts by state for a composition rollout.
# TYPE xr_rollout_xrs gauge
xr_rollout_xrs{composition="_all",rollout="prod/_all",state="managed"} 19
xr_rollout_xrs{composition="_all",rollout="prod/_all",state="updated"} 7
xr_rollout_xrs{composition="_all",rollout="prod/_all",state="healthy"} 15
xr_rollout_xrs{composition="_all",rollout="prod/_all",state="unmanaged"} 3
`, "xr_rollout_phase", "xr_rollout_xrs")

	const canary = `# HELP xr_rollout_canary_unhealthy Number of unhealthy canary XRs.
# TYPE xr_rollout_canary_unhealthy gauge
`
	assertGauges(t, canary+`xr_rollout_canary_unhealthy{composition="_all",rollout="prod/_all"} 3
`, "xr_rollout_canary_unhealthy")
	payments.Spec.Compositions = payments.Spec.Compositions[1:]
	SetRollout("prod", payments, true)
	assertGauges(t, canary+`xr_rollout_canary_unhealthy{composition="_all",rollout="prod/_all"} 2
`, "xr_rollout_canary_unhealthy")

	// Moving an object to another cluster must also remove its old contribution.
	SetRollout("acc", orders, true)
	assertGauges(t, canary+`xr_rollout_canary_unhealthy{composition="_all",rollout="prod/_all"} 0
xr_rollout_canary_unhealthy{composition="_all",rollout="acc/_all"} 2
`, "xr_rollout_canary_unhealthy")

	SetRollout("prod", orders, true)
	DeleteRollout("orders")
	assertGauges(t, canary+`xr_rollout_canary_unhealthy{composition="_all",rollout="prod/_all"} 0
`, "xr_rollout_canary_unhealthy")
	DeleteRollout("payments")
	assertGauges(t, "")
}

func TestWithdrawnTargetsAndCounters(t *testing.T) {
	defer DeleteRollout("team")
	cr := &rolloutsv1alpha1.CompositionRollout{}
	cr.Name = "team"
	cr.Spec.APIGroups = []rolloutsv1alpha1.APIGroupTarget{{Name: "example.org"}}
	cr.Status.GovernedCompositions = []string{"db", "cache"}
	cr.Status.Rollouts = []rolloutsv1alpha1.CompositionRolloutState{
		{Composition: "db", Phase: rolloutsv1alpha1.PhaseIdle},
		{Composition: "cache", Phase: rolloutsv1alpha1.PhasePaused},
	}
	SetRollout("", cr, false)
	IncUpdates("", "team", "db", false)
	defer updatesTotal.DeleteLabelValues("team", "db")
	cr.Status.GovernedCompositions = []string{"cache"}
	SetRollout("", cr, false)
	assertGauges(t, `
# HELP xr_rollout_canary_unhealthy Number of unhealthy canary XRs.
# TYPE xr_rollout_canary_unhealthy gauge
xr_rollout_canary_unhealthy{composition="cache",rollout="team"} 0
`, "xr_rollout_canary_unhealthy")
	cr.Status.GovernedCompositions = nil
	SetRollout("", cr, false)
	assertGauges(t, "")
	DeleteRollout("team")
	if got := testutil.ToFloat64(updatesTotal.WithLabelValues("team", "db")); got != 1 {
		t.Fatalf("patch counter after deletion = %v, want 1", got)
	}
}

func TestPromotionHopSnapshots(t *testing.T) {
	defer DeletePipeline("chain")
	hops := []rolloutsv1alpha1.PromotionHopStatus{
		{From: "dev", To: "acc", Composition: "db", Action: "Wait", Reason: "Pending"},
		{From: "dev", To: "acc", Composition: "cache", Action: "Wait", Reason: "Pending"},
	}
	const header = `# HELP xr_rollout_promotion_hops Current cross-cluster promotion hops by action and reason.
# TYPE xr_rollout_promotion_hops gauge
`
	SetPromotionHops("chain", hops, true)
	for _, hop := range hops {
		IncPromotionWrite("chain", hop.From, hop.To, hop.Composition, "Recorded", "AlreadyWritten", true)
	}
	defer promotionWrites.DeleteLabelValues("chain", "dev", "acc", aggregateAll, "Recorded", "AlreadyWritten")
	assertGauges(t, header+`xr_rollout_promotion_hops{action="Wait",composition="_all",from="dev",pipeline="chain",reason="Pending",to="acc"} 2
`)
	hops[0].Action, hops[0].Reason = "Recorded", "AlreadyWritten"
	SetPromotionHops("chain", hops[:1], true)
	assertGauges(t, header+`xr_rollout_promotion_hops{action="Recorded",composition="_all",from="dev",pipeline="chain",reason="AlreadyWritten",to="acc"} 1
`)
	SetPromotionHops("chain", hops[1:], false)
	assertGauges(t, header+`xr_rollout_promotion_hops{action="Wait",composition="cache",from="dev",pipeline="chain",reason="Pending",to="acc"} 1
`)
	DeletePipeline("chain")
	assertGauges(t, "")
	if got := testutil.ToFloat64(promotionWrites.WithLabelValues("chain", "dev", "acc", aggregateAll, "Recorded", "AlreadyWritten")); got != 2 {
		t.Fatalf("aggregate promotion writes after deletion = %v, want 2", got)
	}
}

func assertGauges(t *testing.T, want string, names ...string) {
	t.Helper()
	if err := testutil.CollectAndCompare(gauges, strings.NewReader(want), names...); err != nil {
		t.Fatal(err)
	}
}
