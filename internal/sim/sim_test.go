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

package sim_test

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/kanzifucius/xr-rollout-controller/internal/sim"
)

func TestDSTReplaySeed(t *testing.T) {
	t.Parallel()
	cfg := sim.DefaultConfig()
	res := sim.Run(1, cfg)
	if res.Err != nil {
		t.Fatalf("seed=1 failed:\n%s", res.Err)
	}
}

func TestDSTQuickSweep(t *testing.T) {
	t.Parallel()
	cfg := sim.DefaultConfig()
	// Small N for CI. Override with SIM_SEEDS=1,2,3 or SIM_SEED_COUNT=20.
	seeds := parseSeeds(t)
	var failed []string
	for _, seed := range seeds {
		res := sim.Run(seed, cfg)
		if res.Err != nil {
			failed = append(failed, fmt.Sprintf("seed=%d steps=%d\n%s", seed, res.Steps, res.Err))
		}
	}
	if len(failed) > 0 {
		t.Fatalf("%d/%d seeds failed:\n\n%s", len(failed), len(seeds), strings.Join(failed, "\n---\n"))
	}
}

func parseSeeds(t *testing.T) []int64 {
	t.Helper()
	if raw := os.Getenv("SIM_SEEDS"); raw != "" {
		parts := strings.Split(raw, ",")
		out := make([]int64, 0, len(parts))
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p == "" {
				continue
			}
			n, err := strconv.ParseInt(p, 10, 64)
			if err != nil {
				t.Fatalf("SIM_SEEDS: %v", err)
			}
			out = append(out, n)
		}
		return out
	}
	n := 10
	if raw := os.Getenv("SIM_SEED_COUNT"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 {
			t.Fatalf("SIM_SEED_COUNT: %q", raw)
		}
		n = v
	}
	out := make([]int64, n)
	for i := 0; i < n; i++ {
		out[i] = int64(i + 1)
	}
	return out
}
