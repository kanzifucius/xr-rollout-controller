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

package sim

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/compositionrollout"
)

// Config sizes the simulated cluster and run budget.
type Config struct {
	NumXRs        int
	CanaryLimit   int32
	WaveBatchSize int32
	MaxRev        int64
	MaxSteps      int
	Faults        FaultConfig
}

func DefaultConfig() Config {
	return Config{
		NumXRs:        3,
		CanaryLimit:   1,
		WaveBatchSize: 1,
		MaxRev:        2,
		MaxSteps:      120,
		Faults:        defaultFaults(),
	}
}

// Result is the outcome of one seeded run.
type Result struct {
	Seed       int64
	Steps      int
	Trace      *Trace
	Err        error
	Quiet      bool // ended in Idle/Completed/Aborted (or legitimately paused)
	FinalPhase rolloutsv1alpha1.RolloutPhase
}

// Run executes one deterministic simulation. On invariant failure Err is set
// and Trace contains the seed plus event log for replay.
func Run(seed int64, cfg Config) Result {
	if cfg.NumXRs == 0 {
		cfg = DefaultConfig()
	}
	tr := &Trace{Seed: seed}
	rng := rand.New(rand.NewSource(seed))
	w := newWorld(cfg.NumXRs, cfg.CanaryLimit, cfg.WaveBatchSize)
	if !cfg.Faults.set() {
		cfg.Faults = defaultFaults()
	}

	tr.Event("init", fmt.Sprintf("xrs=%d canary=%d wave=%d maxRev=%d soak=%s",
		cfg.NumXRs, cfg.CanaryLimit, cfg.WaveBatchSize, cfg.MaxRev, w.SoakDuration))

	var prev revSnapshot
	res := Result{Seed: seed, Trace: tr}
	for step := 0; step < cfg.MaxSteps; step++ {
		res.Steps = step + 1
		prev = snapshotRevs(w)

		forceReconcile := applyEnvEvent(w, rng, cfg, tr)

		// Optional duplicated reconcile (watch redelivery).
		dup := rng.Float64() < 0.1
		// Optional missed reconcile (skip this turn's controller work).
		// Overlap / suspend / clock / trigger flips force a reconcile so the
		// observe window matches the TLA+ model.
		miss := !forceReconcile && rng.Float64() < 0.05
		stale := rng.Float64() < cfg.Faults.StaleListProb

		if miss {
			tr.Event("env.miss_reconcile", "")
		} else {
			if stale {
				tr.Event("fault.stale_list", "")
			}
			reconcileBoth(w, rng, cfg.Faults, tr, stale, 3)
			if dup {
				tr.Event("env.dup_reconcile", "")
				reconcileBoth(w, rng, cfg.Faults, tr, false, 2)
			}
			w.refreshStale()
		}

		// Crash/restart: drop reconciler ephemeral state by building a fresh
		// client stack next iteration (resume from persisted status only).
		if rng.Float64() < 0.07 {
			tr.Event("env.crash_restart", "")
		}

		if err := checkInvariants(w, prev); err != nil {
			tr.Event("invariant.fail", err.Error())
			res.Err = fmt.Errorf("%w\n%s", err, tr.String())
			return res
		}

		st := w.primaryState()
		if st != nil {
			res.FinalPhase = st.Phase
		}
		if w.LatestRevNum >= cfg.MaxRev && fleetsOnLatest(w) &&
			isQuietTerminal(st) && isQuietTerminal(w.secondaryState()) {
			tr.Event("done.fleet_caught_up", string(st.Phase))
			res.Quiet = true
			return res
		}
		if st != nil && st.AbortedRevision != "" &&
			st.AbortedRevision == w.latestName(compName) && isQuietTerminal(st) {
			tr.Event("done.aborted_latest", st.AbortedRevision)
			res.Quiet = true
			return res
		}
	}
	st := w.primaryState()
	phase := rolloutsv1alpha1.RolloutPhase("")
	if st != nil {
		phase = st.Phase
	}
	tr.Event("budget.exhausted", string(phase))
	if !isQuietTerminal(st) && !(w.Overlap != nil && st != nil && st.Phase == rolloutsv1alpha1.PhasePaused) {
		res.Err = fmt.Errorf("LivenessEventuallyDone: not quiet after %d steps (phase=%s)\n%s", cfg.MaxSteps, phase, tr.String())
		return res
	}
	res.Quiet = true
	res.FinalPhase = phase
	return res
}

func (f FaultConfig) set() bool {
	return f.PatchFailProb != 0 || f.StatusConflict != 0 || f.StaleListProb != 0
}

func fleetsOnLatest(w *World) bool {
	for _, xr := range w.XRs {
		if xr.Revision != w.latestName(compName) {
			return false
		}
	}
	for _, xr := range w.XRsB {
		if xr.Revision != w.latestName(compBName) {
			return false
		}
	}
	return true
}

// applyEnvEvent mutates the world. forceReconcile is true when the event must
// be observed by the controller in the same step.
func applyEnvEvent(w *World, rng *rand.Rand, cfg Config, tr *Trace) (forceReconcile bool) {
	switch rng.Intn(12) {
	case 0:
		if w.LatestRevNum < cfg.MaxRev {
			w.addRevision()
			tr.Event("env.new_revision", fmt.Sprintf("%d", w.LatestRevNum))
		}
	case 1:
		w.Primary.Spec.Suspend = !w.Primary.Spec.Suspend
		w.Primary.Generation++
		tr.Event("env.suspend", fmt.Sprintf("primary=%v", w.Primary.Spec.Suspend))
		forceReconcile = true
	case 2:
		if w.Overlap == nil {
			w.ensureOverlapClaim()
			tr.Event("env.overlap.on", "")
		} else {
			w.clearOverlapClaim()
			tr.Event("env.overlap.off", "")
		}
		forceReconcile = true
	case 3:
		i := rng.Intn(len(w.XRs))
		w.XRs[i].Ready = !w.XRs[i].Ready
		tr.Event("env.health.ready", fmt.Sprintf("%s=%v", w.XRs[i].Name, w.XRs[i].Ready))
	case 4:
		i := rng.Intn(len(w.XRs))
		w.XRs[i].Synced = !w.XRs[i].Synced
		tr.Event("env.health.synced", fmt.Sprintf("%s=%v", w.XRs[i].Name, w.XRs[i].Synced))
	case 5:
		forceReconcile = maybeTrigger(w, w.Primary, compName, w.primaryState(), rng, tr, "primary")
	case 6:
		forceReconcile = maybeTrigger(w, w.Secondary, compBName, w.secondaryState(), rng, tr, "secondary")
	case 7:
		st := w.primaryState()
		if st != nil && (st.Phase == rolloutsv1alpha1.PhaseAwaitingApproval || st.Phase == rolloutsv1alpha1.PhasePaused) &&
			st.TargetRevision.Name != "" {
			w.appendTrigger(w.Primary, compName, rolloutsv1alpha1.TriggerAbort, st.TargetRevision.Name)
			tr.Event("env.trigger.abort", "primary "+st.TargetRevision.Name)
			forceReconcile = true
		}
	case 8:
		for i := range w.XRs {
			w.XRs[i].Ready = true
			w.XRs[i].Synced = true
		}
		for i := range w.XRsB {
			w.XRsB[i].Ready = true
			w.XRsB[i].Synced = true
		}
		tr.Event("env.health.heal_all", "")
	case 9:
		// Simulated clock tick past soak / wave deadlines.
		w.advanceClock(w.SoakDuration + time.Second)
		tr.Event("env.clock.advance", w.SimClock.Format(time.RFC3339))
		forceReconcile = true
	case 10:
		w.Secondary.Spec.Suspend = !w.Secondary.Spec.Suspend
		w.Secondary.Generation++
		tr.Event("env.suspend", fmt.Sprintf("secondary=%v", w.Secondary.Spec.Suspend))
		forceReconcile = true
	default:
		tr.Event("env.noop", "")
	}
	if w.LatestRevNum < cfg.MaxRev && rng.Float64() < 0.2 {
		w.addRevision()
		tr.Event("env.new_revision", fmt.Sprintf("%d", w.LatestRevNum))
	}
	return forceReconcile
}

func maybeTrigger(w *World, cr *rolloutsv1alpha1.CompositionRollout, composition string, st *rolloutsv1alpha1.CompositionRolloutState, rng *rand.Rand, tr *Trace, label string) bool {
	if st == nil || st.TargetRevision.Name == "" {
		return false
	}
	switch {
	case st.Phase == rolloutsv1alpha1.PhaseAwaitingApproval:
		w.appendTrigger(cr, composition, rolloutsv1alpha1.TriggerApprove, st.TargetRevision.Name)
		tr.Event("env.trigger.approve", label+" "+st.TargetRevision.Name)
		return true
	case st.Phase == rolloutsv1alpha1.PhasePaused && !cr.Spec.Suspend && (label != "primary" || w.Overlap == nil):
		w.appendTrigger(cr, composition, rolloutsv1alpha1.TriggerResume, st.TargetRevision.Name)
		tr.Event("env.trigger.resume", label+" "+st.TargetRevision.Name)
		return true
	default:
		_ = rng
		return false
	}
}

func reconcileBoth(w *World, rng *rand.Rand, faults FaultConfig, tr *Trace, stale bool, maxTries int) {
	// Interleave: random order of primary vs secondary each step.
	order := []string{rolloutName, secondaryName}
	if rng.Float64() < 0.5 {
		order[0], order[1] = order[1], order[0]
	}
	for _, name := range order {
		reconcileWithRetries(w, name, rng, faults, tr, stale, maxTries)
	}
}

func reconcileWithRetries(w *World, name string, rng *rand.Rand, faults FaultConfig, tr *Trace, stale bool, maxTries int) {
	for i := 0; i < maxTries; i++ {
		err := reconcileOnce(w, name, rng, faults, tr, stale)
		if err == nil {
			return
		}
		tr.Event("reconcile.err", name+": "+err.Error())
		if !strings.Contains(strings.ToLower(err.Error()), "conflict") {
			return
		}
		tr.Event("reconcile.retry", fmt.Sprintf("%s/%d", name, i+1))
	}
}

func reconcileOnce(w *World, name string, rng *rand.Rand, faults FaultConfig, tr *Trace, stale bool) error {
	scheme := runtime.NewScheme()
	if err := rolloutsv1alpha1.AddToScheme(scheme); err != nil {
		return err
	}

	objs := []client.Object{w.Primary.DeepCopy(), w.Secondary.DeepCopy()}
	if w.Overlap != nil {
		objs = append(objs, w.Overlap.DeepCopy())
	}
	base := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&rolloutsv1alpha1.CompositionRollout{}).
		WithObjects(objs...).
		Build()

	fc := &faultingClient{Client: base, world: w, rng: rng, faults: faults, trace: tr}

	gv := schema.GroupVersion{Group: "example.org", Version: "v1"}
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{gv})
	mapper.Add(gv.WithKind(xrKind), meta.RESTScopeNamespace)
	mapper.Add(gv.WithKind(xrKindB), meta.RESTScopeNamespace)

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		compositionGVR:         "CompositionList",
		compositionRevisionGVR: "CompositionRevisionList",
		xrGVR:                  "XDatabaseList",
		xrBGVR:                 "XCacheList",
	}, w.xrObjects(stale)...)

	r := &compositionrollout.CompositionRolloutReconciler{
		Client:       fc,
		Scheme:       scheme,
		Dynamic:      dyn,
		Mapper:       mapper,
		Recorder:     record.NewFakeRecorder(64),
		Environment:  "dev",
		FieldManager: "xr-rollout-controller",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: name}})

	// Persist status back into World (crash/restart resumes from this only).
	got := &rolloutsv1alpha1.CompositionRollout{}
	if getErr := fc.Get(ctx, client.ObjectKey{Name: rolloutName}, got); getErr == nil {
		w.Primary = got
	}
	gotB := &rolloutsv1alpha1.CompositionRollout{}
	if getErr := fc.Get(ctx, client.ObjectKey{Name: secondaryName}, gotB); getErr == nil {
		w.Secondary = gotB
	}
	if st := w.primaryState(); name == rolloutName && st != nil {
		tr.Event("status", fmt.Sprintf("primary phase=%s target=%s updated=%d", st.Phase, st.TargetRevision.Name, st.UpdatedXRs))
	}
	if st := w.secondaryState(); name == secondaryName && st != nil {
		tr.Event("status", fmt.Sprintf("secondary phase=%s target=%s updated=%d", st.Phase, st.TargetRevision.Name, st.UpdatedXRs))
	}
	if w.Overlap != nil {
		ov := &rolloutsv1alpha1.CompositionRollout{}
		if getErr := fc.Get(ctx, client.ObjectKey{Name: overlapName}, ov); getErr == nil {
			w.Overlap = ov
		}
	}
	return err
}

// RunSeeds runs multiple seeds and returns every result (caller checks Err).
func RunSeeds(seeds []int64, cfg Config) []Result {
	out := make([]Result, 0, len(seeds))
	for _, seed := range seeds {
		out = append(out, Run(seed, cfg))
	}
	return out
}
