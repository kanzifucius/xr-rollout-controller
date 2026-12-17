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
	"fmt"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/xp"
)

const (
	compName      = "db"
	compBName     = "cache"
	xrAPIVersion  = "example.org/v1"
	xrKind        = "XDatabase"
	xrKindB       = "XCache"
	xrNamespace   = "team"
	rolloutName   = "primary"
	secondaryName = "secondary"
	overlapName   = "overlap"
)

var (
	compositionGVR = schema.GroupVersionResource{
		Group: "apiextensions.crossplane.io", Version: "v1", Resource: "compositions",
	}
	compositionRevisionGVR = schema.GroupVersionResource{
		Group: "apiextensions.crossplane.io", Version: "v1", Resource: "compositionrevisions",
	}
	xrGVR = schema.GroupVersionResource{
		Group: "example.org", Version: "v1", Resource: "xdatabases",
	}
	xrBGVR = schema.GroupVersionResource{
		Group: "example.org", Version: "v1", Resource: "xcaches",
	}
)

// XRState is one Manual XR in the simulated fleet.
type XRState struct {
	Name     string
	UID      types.UID
	Revision string // CompositionRevision object name (composition-prefixed)
	Ready    bool
	Synced   bool
	Kind     string
}

// World is the shared cluster snapshot the reconciler reads and patches.
type World struct {
	XRs           []XRState
	XRsB          []XRState // second composition fleet (interleaved rollout)
	StaleXRs      []XRState // lagged snapshot for stale list reads
	StaleXRsB     []XRState
	LatestRevNum  int64
	AllRevisions  map[string]int64 // CompositionRevision name -> number
	Primary       *rolloutsv1alpha1.CompositionRollout
	Secondary     *rolloutsv1alpha1.CompositionRollout
	Overlap       *rolloutsv1alpha1.CompositionRollout // nil when inactive
	CanaryLimit   int32
	WaveBatchSize int32
	SimClock      time.Time
	SoakDuration  time.Duration
}

func newWorld(numXRs int, canaryLimit, waveBatch int32) *World {
	xrs := make([]XRState, numXRs)
	xrsB := make([]XRState, numXRs)
	for i := 0; i < numXRs; i++ {
		xrs[i] = XRState{
			Name:     fmt.Sprintf("xr-%d", i),
			UID:      types.UID(fmt.Sprintf("uid-%d", i)),
			Revision: revName(compName, 1),
			Ready:    true,
			Synced:   true,
			Kind:     xrKind,
		}
		xrsB[i] = XRState{
			Name:     fmt.Sprintf("xrb-%d", i),
			UID:      types.UID(fmt.Sprintf("uidb-%d", i)),
			Revision: revName(compBName, 1),
			Ready:    true,
			Synced:   true,
			Kind:     xrKindB,
		}
	}
	soak := 2 * time.Second
	w := &World{
		XRs:           xrs,
		XRsB:          xrsB,
		StaleXRs:      cloneXRs(xrs),
		StaleXRsB:     cloneXRs(xrsB),
		LatestRevNum:  2,
		AllRevisions:  map[string]int64{},
		CanaryLimit:   canaryLimit,
		WaveBatchSize: waveBatch,
		SimClock:      time.Unix(1_700_000_000, 0).UTC(),
		SoakDuration:  soak,
		Primary:       newRollout(rolloutName, compName, canaryLimit, waveBatch, soak, true),
		Secondary:     newRollout(secondaryName, compBName, canaryLimit, waveBatch, soak, true),
	}
	w.registerRev(1)
	w.registerRev(2)
	return w
}

func revName(composition string, n int64) string {
	return fmt.Sprintf("%s-rev-%d", composition, n)
}

func newRollout(name, composition string, canaryLimit, waveBatch int32, soak time.Duration, autoStart bool) *rolloutsv1alpha1.CompositionRollout {
	as := autoStart
	return &rolloutsv1alpha1.CompositionRollout{
		ObjectMeta: metav1.ObjectMeta{Name: name, Generation: 1},
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			Compositions:  []rolloutsv1alpha1.CompositionTarget{{Name: composition}},
			AutoStart:     &as,
			Ordering:      rolloutsv1alpha1.OrderingFlat,
			OnNewRevision: rolloutsv1alpha1.NewRevisionQueue,
			Canary: rolloutsv1alpha1.CanarySpec{
				Strategy: rolloutsv1alpha1.CanaryStrategyCount,
				Count:    &canaryLimit,
			},
			Soak: rolloutsv1alpha1.SoakSpec{
				Duration: metav1.Duration{Duration: soak},
			},
			Promotion: rolloutsv1alpha1.PromotionSpec{
				DefaultPolicy: rolloutsv1alpha1.PromotionAutoPromote,
			},
			Waves: rolloutsv1alpha1.WaveSpec{
				BatchSize: intstr.FromInt32(waveBatch),
				WaveSoak:  metav1.Duration{Duration: 0},
			},
		},
	}
}

func cloneXRs(in []XRState) []XRState {
	out := make([]XRState, len(in))
	copy(out, in)
	return out
}

func (w *World) refreshStale() {
	w.StaleXRs = cloneXRs(w.XRs)
	w.StaleXRsB = cloneXRs(w.XRsB)
}

func (w *World) registerRev(n int64) {
	w.AllRevisions[revName(compName, n)] = n
	w.AllRevisions[revName(compBName, n)] = n
}

func (w *World) advanceClock(d time.Duration) {
	w.SimClock = w.SimClock.Add(d)
	// Controllers use wall-clock SoakEndsAt / WaveEndsAt. Rewrite persisted
	// deadlines into the past so the next Reconcile observes elapsed soak
	// without sleeping (simulated clock).
	for _, cr := range []*rolloutsv1alpha1.CompositionRollout{w.Primary, w.Secondary} {
		if cr == nil {
			continue
		}
		for i := range cr.Status.Rollouts {
			st := &cr.Status.Rollouts[i]
			if st.SoakEndsAt != nil {
				past := metav1.NewTime(time.Now().Add(-time.Second))
				st.SoakEndsAt = &past
			}
			if st.Wave != nil && st.Wave.WaveEndsAt != nil {
				past := metav1.NewTime(time.Now().Add(-time.Second))
				st.Wave.WaveEndsAt = &past
			}
		}
	}
}

func (w *World) latestName(composition string) string {
	return revName(composition, w.LatestRevNum)
}

func (w *World) xrObjects(stale bool) []runtime.Object {
	xrs := w.XRs
	xrsB := w.XRsB
	if stale {
		xrs = w.StaleXRs
		xrsB = w.StaleXRsB
	}
	out := make([]runtime.Object, 0, len(xrs)+len(xrsB)+4+len(w.AllRevisions))
	out = append(out,
		compositionObj(compName, xrKind),
		compositionObj(compBName, xrKindB),
	)
	for name, num := range w.AllRevisions {
		composition := compName
		if strings.HasPrefix(name, compBName+"-") {
			composition = compBName
		}
		out = append(out, revisionObj(name, num, composition))
	}
	for _, xr := range xrs {
		out = append(out, w.xrUnstructured(xr, xrKind))
	}
	for _, xr := range xrsB {
		out = append(out, w.xrUnstructured(xr, xrKindB))
	}
	return out
}

func compositionObj(name, kind string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": compositionGVR.GroupVersion().String(),
		"kind":       "Composition",
		"metadata":   map[string]any{"name": name},
		"spec": map[string]any{
			"compositeTypeRef": map[string]any{"apiVersion": xrAPIVersion, "kind": kind},
		},
	}}
}

func revisionObj(name string, num int64, composition string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": compositionRevisionGVR.GroupVersion().String(),
		"kind":       "CompositionRevision",
		"metadata": map[string]any{
			"name":   name,
			"labels": map[string]any{xp.CompositionNameLabel: composition},
		},
		"spec": map[string]any{"revision": num},
	}}
}

func (w *World) xrUnstructured(xr XRState, kind string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion(xrAPIVersion)
	u.SetKind(kind)
	u.SetNamespace(xrNamespace)
	u.SetName(xr.Name)
	u.SetUID(xr.UID)
	comp := compName
	if kind == xrKindB {
		comp = compBName
	}
	_ = unstructured.SetNestedField(u.Object, comp, "spec", "crossplane", "compositionRef", "name")
	_ = unstructured.SetNestedField(u.Object, "Manual", "spec", "crossplane", "compositionUpdatePolicy")
	xp.SetCompositionRevisionRef(u, xr.Revision)
	ready := "False"
	synced := "False"
	if xr.Ready {
		ready = "True"
	}
	if xr.Synced {
		synced = "True"
	}
	since := w.SimClock.Add(-time.Hour).UTC().Format(time.RFC3339)
	u.Object["status"] = map[string]any{
		"conditions": []any{
			map[string]any{"type": "Ready", "status": ready, "lastTransitionTime": since},
			map[string]any{"type": "Synced", "status": synced, "lastTransitionTime": since},
		},
	}
	return u
}

func (w *World) applyXRRevision(namespace, name, revision string) {
	for i := range w.XRs {
		if w.XRs[i].Name == name && (namespace == "" || namespace == xrNamespace) {
			w.XRs[i].Revision = revision
			return
		}
	}
	for i := range w.XRsB {
		if w.XRsB[i].Name == name && (namespace == "" || namespace == xrNamespace) {
			w.XRsB[i].Revision = revision
			return
		}
	}
}

func (w *World) addRevision() {
	w.LatestRevNum++
	w.registerRev(w.LatestRevNum)
}

func (w *World) stateOf(cr *rolloutsv1alpha1.CompositionRollout, composition string) *rolloutsv1alpha1.CompositionRolloutState {
	if cr == nil {
		return nil
	}
	for i := range cr.Status.Rollouts {
		if cr.Status.Rollouts[i].Composition == composition {
			return &cr.Status.Rollouts[i]
		}
	}
	return nil
}

func (w *World) primaryState() *rolloutsv1alpha1.CompositionRolloutState {
	return w.stateOf(w.Primary, compName)
}

func (w *World) secondaryState() *rolloutsv1alpha1.CompositionRolloutState {
	return w.stateOf(w.Secondary, compBName)
}

func (w *World) ensureOverlapClaim() {
	if w.Overlap != nil {
		return
	}
	auto := false
	w.Overlap = &rolloutsv1alpha1.CompositionRollout{
		ObjectMeta: metav1.ObjectMeta{Name: overlapName, Generation: 1},
		Spec: rolloutsv1alpha1.CompositionRolloutSpec{
			Compositions: []rolloutsv1alpha1.CompositionTarget{{Name: compName}},
			AutoStart:    &auto,
			Ordering:     rolloutsv1alpha1.OrderingFlat,
			Canary:       rolloutsv1alpha1.CanarySpec{Strategy: rolloutsv1alpha1.CanaryStrategyCount, Count: int32Ptr(1)},
			Soak:         rolloutsv1alpha1.SoakSpec{Duration: metav1.Duration{Duration: w.SoakDuration}},
			Promotion:    rolloutsv1alpha1.PromotionSpec{DefaultPolicy: rolloutsv1alpha1.PromotionManualApproval},
			Waves:        rolloutsv1alpha1.WaveSpec{BatchSize: intstr.FromInt32(1)},
		},
	}
}

func (w *World) clearOverlapClaim() {
	w.Overlap = nil
}

func (w *World) appendTrigger(cr *rolloutsv1alpha1.CompositionRollout, composition string, action rolloutsv1alpha1.TriggerAction, revision string) {
	cr.Spec.Triggers = append(cr.Spec.Triggers, rolloutsv1alpha1.RolloutTrigger{
		Composition: composition,
		Action:      action,
		Revision:    revision,
	})
	cr.Generation++
}

func int32Ptr(v int32) *int32 { return &v }
