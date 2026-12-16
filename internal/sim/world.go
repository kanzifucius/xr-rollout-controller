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
	compName     = "db"
	xrAPIVersion = "example.org/v1"
	xrKind       = "XDatabase"
	xrNamespace  = "team"
	rolloutName  = "primary"
	overlapName  = "overlap"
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
)

// XRState is one Manual XR in the simulated fleet.
type XRState struct {
	Name     string
	UID      types.UID
	Revision string
	Ready    bool
	Synced   bool
}

// World is the shared cluster snapshot the reconciler reads and patches.
type World struct {
	XRs            []XRState
	LatestRevName  string
	LatestRevNum   int64
	AllRevisions   map[string]int64 // name -> number (kept for mid-rollout history)
	Primary        *rolloutsv1alpha1.CompositionRollout
	Overlap        *rolloutsv1alpha1.CompositionRollout // nil when inactive
	CanaryLimit   int32
	WaveBatchSize int32
	SimClock      time.Time // used for XR condition lastTransitionTime
}

func newWorld(numXRs int, canaryLimit, waveBatch int32) *World {
	xrs := make([]XRState, numXRs)
	for i := 0; i < numXRs; i++ {
		xrs[i] = XRState{
			Name:     fmt.Sprintf("xr-%d", i),
			UID:      types.UID(fmt.Sprintf("uid-%d", i)),
			Revision: "rev-1",
			Ready:    true,
			Synced:   true,
		}
	}
	autoStart := true
	ordering := rolloutsv1alpha1.FleetOrderingFlat
	// Fleet starts on rev-1; latest is already rev-2 so AutoStart has real work
	// (avoids a no-op canary where every XR already sits on the target).
	w := &World{
		XRs:           xrs,
		LatestRevName: "rev-2",
		LatestRevNum:  2,
		AllRevisions:  map[string]int64{"rev-1": 1, "rev-2": 2},
		CanaryLimit:   canaryLimit,
		WaveBatchSize: waveBatch,
		SimClock:      time.Unix(1_700_000_000, 0).UTC(),
		Primary: &rolloutsv1alpha1.CompositionRollout{
			ObjectMeta: metav1.ObjectMeta{Name: rolloutName, Generation: 1},
			Spec: rolloutsv1alpha1.CompositionRolloutSpec{
				Compositions:  []rolloutsv1alpha1.CompositionTarget{{Name: compName}},
				AutoStart:     &autoStart,
				Ordering:      ordering,
				OnNewRevision: rolloutsv1alpha1.NewRevisionQueue,
				Canary: rolloutsv1alpha1.CanarySpec{
					Strategy: rolloutsv1alpha1.CanaryStrategyCount,
					Count:    &canaryLimit,
				},
				Soak: rolloutsv1alpha1.SoakSpec{
					Duration: metav1.Duration{Duration: 0},
				},
				Promotion: rolloutsv1alpha1.PromotionSpec{
					DefaultPolicy: rolloutsv1alpha1.PromotionAutoPromote,
				},
				Waves: rolloutsv1alpha1.WaveSpec{
					BatchSize: intstr.FromInt32(waveBatch),
					WaveSoak:  metav1.Duration{Duration: 0},
				},
			},
		},
	}
	return w
}

func (w *World) xrObjects() []runtime.Object {
	out := make([]runtime.Object, 0, len(w.XRs)+2+len(w.AllRevisions))
	out = append(out, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": compositionGVR.GroupVersion().String(),
		"kind":       "Composition",
		"metadata":   map[string]any{"name": compName},
		"spec": map[string]any{
			"compositeTypeRef": map[string]any{"apiVersion": xrAPIVersion, "kind": xrKind},
		},
	}})
	for name, num := range w.AllRevisions {
		out = append(out, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": compositionRevisionGVR.GroupVersion().String(),
			"kind":       "CompositionRevision",
			"metadata": map[string]any{
				"name":   name,
				"labels": map[string]any{xp.CompositionNameLabel: compName},
			},
			"spec": map[string]any{"revision": num},
		}})
	}
	for _, xr := range w.XRs {
		out = append(out, w.xrUnstructured(xr))
	}
	return out
}

func (w *World) xrUnstructured(xr XRState) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion(xrAPIVersion)
	u.SetKind(xrKind)
	u.SetNamespace(xrNamespace)
	u.SetName(xr.Name)
	u.SetUID(xr.UID)
	_ = unstructured.SetNestedField(u.Object, compName, "spec", "crossplane", "compositionRef", "name")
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
}

func (w *World) addRevision() {
	w.LatestRevNum++
	w.LatestRevName = fmt.Sprintf("rev-%d", w.LatestRevNum)
	w.AllRevisions[w.LatestRevName] = w.LatestRevNum
}

func (w *World) primaryState() *rolloutsv1alpha1.CompositionRolloutState {
	if w.Primary == nil {
		return nil
	}
	for i := range w.Primary.Status.Rollouts {
		if w.Primary.Status.Rollouts[i].Composition == compName {
			return &w.Primary.Status.Rollouts[i]
		}
	}
	return nil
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
			Ordering:     rolloutsv1alpha1.FleetOrderingFlat,
			Canary:       rolloutsv1alpha1.CanarySpec{Strategy: rolloutsv1alpha1.CanaryStrategyCount, Count: int32Ptr(1)},
			Soak:         rolloutsv1alpha1.SoakSpec{Duration: metav1.Duration{Duration: 0}},
			Promotion:    rolloutsv1alpha1.PromotionSpec{DefaultPolicy: rolloutsv1alpha1.PromotionManualApproval},
			Waves:        rolloutsv1alpha1.WaveSpec{BatchSize: intstr.FromInt32(1)},
		},
	}
}

func (w *World) clearOverlapClaim() {
	w.Overlap = nil
}

func (w *World) appendTrigger(action rolloutsv1alpha1.TriggerAction, revision string) {
	w.Primary.Spec.Triggers = append(w.Primary.Spec.Triggers, rolloutsv1alpha1.RolloutTrigger{
		Composition: compName,
		Action:      action,
		Revision:    revision,
	})
	w.Primary.Generation++
}

func int32Ptr(v int32) *int32 { return &v }
