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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// FaultConfig controls seeded API fault injection.
type FaultConfig struct {
	PatchFailProb  float64 // XR Apply/Patch failures
	StatusConflict float64 // CompositionRollout status update conflicts
	StaleListProb  float64 // serve lagged XR list (stale cache read)
}

func defaultFaults() FaultConfig {
	return FaultConfig{
		PatchFailProb:  0.08,
		StatusConflict: 0.05,
		StaleListProb:  0.12,
	}
}

// faultingClient wraps a client and injects seeded failures. Successful XR
// patches update World so the next Dynamic rebuild sees them.
type faultingClient struct {
	client.Client
	world  *World
	rng    *rand.Rand
	faults FaultConfig
	trace  *Trace
}

func (f *faultingClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if f.rng.Float64() < f.faults.PatchFailProb {
		err := fmt.Errorf("injected patch failure for %s/%s", obj.GetNamespace(), obj.GetName())
		f.trace.Event("fault.patch", err.Error())
		return err
	}
	rev, ok, _ := nestedRevision(obj)
	if ok && rev != "" {
		f.world.applyXRRevision(obj.GetNamespace(), obj.GetName(), rev)
		f.trace.Event("patch.ok", fmt.Sprintf("%s -> %s", obj.GetName(), rev))
		return nil
	}
	return f.Client.Patch(ctx, obj, patch, opts...)
}

func (f *faultingClient) Status() client.StatusWriter {
	return &faultingStatus{StatusWriter: f.Client.Status(), rng: f.rng, faults: f.faults, trace: f.trace}
}

type faultingStatus struct {
	client.StatusWriter
	rng    *rand.Rand
	faults FaultConfig
	trace  *Trace
}

func (s *faultingStatus) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if s.rng.Float64() < s.faults.StatusConflict {
		s.trace.Event("fault.status_conflict", obj.GetName())
		return apierrors.NewConflict(
			schema.GroupResource{Group: "xp.kanzifucius.io", Resource: "compositionrollouts"},
			obj.GetName(),
			fmt.Errorf("injected conflict"),
		)
	}
	return s.StatusWriter.Update(ctx, obj, opts...)
}

func nestedRevision(obj client.Object) (string, bool, error) {
	type unstructuredContent interface {
		UnstructuredContent() map[string]any
	}
	u, ok := obj.(unstructuredContent)
	if !ok {
		return "", false, nil
	}
	return nestedString(u.UnstructuredContent(), "spec", "crossplane", "compositionRevisionRef", "name")
}

func nestedString(obj map[string]any, fields ...string) (string, bool, error) {
	var cur any = obj
	for _, f := range fields {
		m, ok := cur.(map[string]any)
		if !ok {
			return "", false, nil
		}
		cur, ok = m[f]
		if !ok {
			return "", false, nil
		}
	}
	s, ok := cur.(string)
	return s, ok, nil
}
