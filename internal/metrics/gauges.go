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
	"maps"
	"sync"

	"github.com/prometheus/client_golang/prometheus"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

var (
	rolloutPhase = prometheus.NewDesc("xr_rollout_phase",
		"Number of governed compositions in each rollout phase.",
		[]string{"rollout", "composition", "phase"}, nil)
	rolloutXRs = prometheus.NewDesc("xr_rollout_xrs",
		"XR counts by state for a composition rollout.",
		[]string{"rollout", "composition", "state"}, nil)
	canaryUnhealthy = prometheus.NewDesc("xr_rollout_canary_unhealthy",
		"Number of unhealthy canary XRs.",
		[]string{"rollout", "composition"}, nil)
	promotionHops = prometheus.NewDesc("xr_rollout_promotion_hops",
		"Current cross-cluster promotion hops by action and reason.",
		[]string{"pipeline", "from", "to", "composition", "action", "reason"}, nil)
)

var allRolloutPhases = []rolloutsv1alpha1.RolloutPhase{
	rolloutsv1alpha1.PhaseIdle,
	rolloutsv1alpha1.PhaseCanarying,
	rolloutsv1alpha1.PhaseSoaking,
	rolloutsv1alpha1.PhaseAwaitingApproval,
	rolloutsv1alpha1.PhasePromoting,
	rolloutsv1alpha1.PhasePaused,
	rolloutsv1alpha1.PhaseCompleted,
	rolloutsv1alpha1.PhaseAborted,
}

// Both resources are cluster-scoped on the controller's own cluster. Key
// immutable snapshots by object name, not by the mutable spec.cluster or
// shared _all labels. A deletion request only needs the name.
type gaugeCollector struct {
	mu        sync.Mutex
	rollouts  map[string][]rolloutSample
	pipelines map[string]map[hopLabels]int
}

type rolloutLabels struct {
	rollout, composition string
}

type rolloutSample struct {
	labels    rolloutLabels
	phase     rolloutsv1alpha1.RolloutPhase
	managed   int32
	updated   int32
	healthy   int32
	unmanaged int32
	unhealthy int32
}

type rolloutTotals struct {
	phases    map[rolloutsv1alpha1.RolloutPhase]int
	managed   int64
	updated   int64
	healthy   int64
	unmanaged int64
	unhealthy int64
}

type hopLabels struct {
	from, to, composition, action, reason string
}

// SetRollout replaces the entire snapshot. Older status entries can outlive
// their targets, so only include the compositions this rollout still governs.
func SetRollout(cluster string, cr *rolloutsv1alpha1.CompositionRollout, aggregateOnly bool) {
	current := make(map[string]bool, len(cr.Status.GovernedCompositions))
	for _, target := range cr.Spec.Compositions {
		current[target.Name] = true
	}
	// Only discovery needs the last successful expansion. In particular, a
	// missing hub credential can leave it stale after an explicit spec edit.
	if len(cr.Spec.APIGroups) > 0 {
		for _, name := range cr.Status.GovernedCompositions {
			current[name] = true
		}
	}
	next := make([]rolloutSample, 0, len(current))
	for i := range cr.Status.Rollouts {
		s := &cr.Status.Rollouts[i]
		if !current[s.Composition] {
			continue
		}
		r, c := labels(cluster, cr.Name, s.Composition, aggregateOnly)
		next = append(next, rolloutSample{
			labels:    rolloutLabels{r, c},
			phase:     s.Phase,
			managed:   s.TotalXRs - s.UnmanagedXRs,
			updated:   s.UpdatedXRs,
			healthy:   s.HealthyXRs,
			unmanaged: s.UnmanagedXRs,
			unhealthy: func() int32 {
				if s.Canary == nil {
					return 0
				}
				return s.Canary.Unhealthy
			}(),
		})
	}
	gauges.mu.Lock()
	defer gauges.mu.Unlock()
	gauges.rollouts[cr.Name] = next
}

// DeleteRollout removes all gauge contributions from one CompositionRollout.
func DeleteRollout(name string) {
	gauges.mu.Lock()
	defer gauges.mu.Unlock()
	delete(gauges.rollouts, name)
}

// SetPromotionHops replaces the pipeline's label set in one pass. Only the
// aggregate series counts multiple hops with the same action and reason.
func SetPromotionHops(pipeline string, hops []rolloutsv1alpha1.PromotionHopStatus, aggregateOnly bool) {
	next := make(map[hopLabels]int)
	for i := range hops {
		h := &hops[i]
		key := hopLabels{h.From, h.To, compositionLabel(h.Composition, aggregateOnly), h.Action, h.Reason}
		if aggregateOnly {
			next[key]++
		} else {
			next[key] = 1
		}
	}
	gauges.mu.Lock()
	defer gauges.mu.Unlock()
	gauges.pipelines[pipeline] = next
}

// DeletePipeline removes all hop gauges for a deleted PromotionPipeline.
func DeletePipeline(name string) {
	gauges.mu.Lock()
	defer gauges.mu.Unlock()
	delete(gauges.pipelines, name)
}

func (*gaugeCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- rolloutPhase
	ch <- rolloutXRs
	ch <- canaryUnhealthy
	ch <- promotionHops
}

func (g *gaugeCollector) Collect(ch chan<- prometheus.Metric) {
	// Shallow copies keep each scrape consistent without holding the lock
	// while sending metrics or retaining any per-XR status.
	g.mu.Lock()
	rollouts, pipelines := maps.Clone(g.rollouts), maps.Clone(g.pipelines)
	g.mu.Unlock()

	totals := make(map[rolloutLabels]*rolloutTotals)
	for _, samples := range rollouts {
		for _, s := range samples {
			t := totals[s.labels]
			if t == nil {
				t = &rolloutTotals{phases: make(map[rolloutsv1alpha1.RolloutPhase]int)}
				totals[s.labels] = t
			}
			t.phases[s.phase]++
			t.managed += int64(s.managed)
			t.updated += int64(s.updated)
			t.healthy += int64(s.healthy)
			t.unmanaged += int64(s.unmanaged)
			t.unhealthy += int64(s.unhealthy)
		}
	}
	for l, t := range totals {
		for _, p := range allRolloutPhases {
			ch <- prometheus.MustNewConstMetric(rolloutPhase, prometheus.GaugeValue, float64(t.phases[p]), l.rollout, l.composition, string(p))
		}
		ch <- prometheus.MustNewConstMetric(rolloutXRs, prometheus.GaugeValue, float64(t.managed), l.rollout, l.composition, StateManaged)
		ch <- prometheus.MustNewConstMetric(rolloutXRs, prometheus.GaugeValue, float64(t.updated), l.rollout, l.composition, StateUpdated)
		ch <- prometheus.MustNewConstMetric(rolloutXRs, prometheus.GaugeValue, float64(t.healthy), l.rollout, l.composition, StateHealthy)
		ch <- prometheus.MustNewConstMetric(rolloutXRs, prometheus.GaugeValue, float64(t.unmanaged), l.rollout, l.composition, StateUnmanaged)
		ch <- prometheus.MustNewConstMetric(canaryUnhealthy, prometheus.GaugeValue, float64(t.unhealthy), l.rollout, l.composition)
	}
	for pipeline, hops := range pipelines {
		for h, n := range hops {
			ch <- prometheus.MustNewConstMetric(promotionHops, prometheus.GaugeValue, float64(n), pipeline, h.from, h.to, h.composition, h.action, h.reason)
		}
	}
}
