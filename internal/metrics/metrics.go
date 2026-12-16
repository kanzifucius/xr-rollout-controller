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
	"github.com/prometheus/client_golang/prometheus"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

const (
	StateManaged   = "managed"
	StateUpdated   = "updated"
	StateHealthy   = "healthy"
	StateUnmanaged = "unmanaged"

	aggregateAll = "_all"
)

var (
	updatesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "xr_rollout_updates_total",
		Help: "XR composition revision reference patches attempted.",
	}, []string{"rollout", "composition"})

	updateErrorsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "xr_rollout_update_errors_total",
		Help: "XR composition revision reference patch failures.",
	}, []string{"rollout", "composition"})

	pausesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "xr_rollout_pauses_total",
		Help: "Rollout pause events by reason.",
	}, []string{"rollout", "composition", "reason"})

	promotionWrites = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "xr_rollout_promotion_writes_total",
		Help: "Start triggers the promoter appended on the next cluster.",
	}, []string{"pipeline", "from", "to", "composition", "action", "reason"})

	gauges = &gaugeCollector{
		rollouts:  make(map[string][]rolloutSample),
		pipelines: make(map[string]map[hopLabels]int),
	}
)

func init() {
	crmetrics.Registry.MustRegister(
		gauges,
		updatesTotal,
		updateErrorsTotal,
		pausesTotal,
		promotionWrites,
	)
}

func labels(clusterName, rollout, composition string, aggregateOnly bool) (rolloutLabel, compositionLabel string) {
	if clusterName == "" {
		if aggregateOnly {
			return aggregateAll, aggregateAll
		}
		return rollout, composition
	}
	if aggregateOnly {
		return clusterName + "/" + aggregateAll, aggregateAll
	}
	return clusterName + "/" + rollout, composition
}

// IncUpdates increments patch attempt counter.
func IncUpdates(clusterName, rollout, composition string, aggregateOnly bool) {
	r, c := labels(clusterName, rollout, composition, aggregateOnly)
	updatesTotal.WithLabelValues(r, c).Inc()
}

// IncUpdateErrors increments patch failure counter.
func IncUpdateErrors(clusterName, rollout, composition string, aggregateOnly bool) {
	r, c := labels(clusterName, rollout, composition, aggregateOnly)
	updateErrorsTotal.WithLabelValues(r, c).Inc()
}

// IncPause increments pause counter when a rollout enters Paused.
func IncPause(clusterName, rollout, composition, reason string, aggregateOnly bool) {
	r, c := labels(clusterName, rollout, composition, aggregateOnly)
	pausesTotal.WithLabelValues(r, c, reason).Inc()
}

// IncPromotionWrite counts one Start append that succeeded.
func IncPromotionWrite(pipeline, from, to, composition, action, reason string, aggregateOnly bool) {
	promotionWrites.WithLabelValues(
		pipeline,
		from,
		to,
		compositionLabel(composition, aggregateOnly),
		action,
		reason,
	).Inc()
}

func compositionLabel(composition string, aggregateOnly bool) string {
	if aggregateOnly {
		return aggregateAll
	}
	return composition
}
