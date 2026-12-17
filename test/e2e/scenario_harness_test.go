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

package e2e

import "testing"

func TestLabelBlockKeepsCanaryLabel(t *testing.T) {
	t.Parallel()
	got := labelBlock(map[string]string{
		"crossplane.io/composite": "a",
		canaryLabel:               canaryLabelValue,
		scenarioLabel:             "ssa-conflict",
	})
	want := `  labels:
    crossplane.io/composite: "a"
    e2e.platform.example.org/canary: "yes"
    e2e.platform.example.org/scenario: "ssa-conflict"
`
	if got != want {
		t.Fatalf("labelBlock() = %q, want %q", got, want)
	}
}

func TestHasKubectlOutputFlagIgnoresNameSubstring(t *testing.T) {
	t.Parallel()
	// Scenario names like flat-ordering contain "-o" as a substring.
	if hasKubectlOutputFlag([]string{
		revisionResource, "-l", "crossplane.io/composition-name=flat-ordering",
	}) {
		t.Fatal("label value must not count as -o")
	}
	if !hasKubectlOutputFlag([]string{"pods", "-n", "ns", "-o", "json"}) {
		t.Fatal("want -o flag detected")
	}
	if !hasKubectlOutputFlag([]string{"pods", "-o=yaml"}) {
		t.Fatal("want -o= form detected")
	}
}
