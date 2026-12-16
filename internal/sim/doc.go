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

// Package sim is a deterministic simulation (DST) harness for CompositionRollout.
//
// A seeded RNG drives environment events and fault injection while the real
// CompositionRolloutReconciler.Reconcile runs against an in-memory client /
// dynamic fake that share one world store. Failures print the seed and a
// minimal event trace for one-command replay.
//
// Invariants mirror verification/CompositionRollout.tla (see invariants.go and
// verification/README.md). The controller does not roll back; DST checks that
// XR revisions never decrease rather than a fictional restore property.
package sim
