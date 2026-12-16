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

package compositionrollout

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

// nestedAggregationRuleFixture is the shape that landed in 8b7da78 and was
// fixed in 291b3e3 (PR #2). Labels between metadata and aggregationRule are
// intentional: a naive "metadata:\\n  aggregationRule:" substring check misses
// that form, which is what the API server rejected during make deploy.
const nestedAggregationRuleFixture = `
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: xr-rollout-controller-xr-access
  labels:
    app.kubernetes.io/name: xr-rollout-controller
  aggregationRule:
    clusterRoleSelectors:
      - matchLabels:
          xp.kanzifucius.io/aggregate-to-rollout-controller: "true"
rules: []
`

func TestAggregationRuleMustNotNestUnderMetadata(t *testing.T) {
	t.Parallel()

	if err := aggregationRuleNestingError(nestedAggregationRuleFixture); err == nil {
		t.Fatal("nested fixture was accepted; want rejection of metadata.aggregationRule")
	} else if !strings.Contains(err.Error(), "nested under metadata") {
		t.Fatalf("error = %v", err)
	}

	roots := []string{
		filepath.Join("..", "..", "config", "rbac"),
		filepath.Join("..", "..", "charts", "xr-rollout-controller"),
	}
	var files []string
	for _, root := range roots {
		err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
			if err != nil {
				return err
			}
			if info.IsDir() {
				return nil
			}
			switch filepath.Ext(path) {
			case ".yaml", ".yml":
				files = append(files, path)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", root, err)
		}
	}
	if len(files) == 0 {
		t.Fatal("no YAML files found to check")
	}

	checked := 0
	for _, path := range files {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		if !strings.Contains(string(raw), "aggregationRule:") {
			continue
		}
		checked++
		if err := aggregationRuleNestingError(string(raw)); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
	}
	if checked == 0 {
		t.Fatal("no manifests containing aggregationRule were checked")
	}
}

func aggregationRuleNestingError(raw string) error {
	for _, doc := range strings.Split(raw, "\n---") {
		doc = strings.TrimSpace(doc)
		if doc == "" || !strings.Contains(doc, "aggregationRule:") {
			continue
		}
		var obj map[string]interface{}
		if err := yaml.Unmarshal([]byte(doc), &obj); err != nil {
			// Helm templates with {{ }} actions are not plain YAML; still catch
			// the nested indentation shape that broke make deploy.
			if nestedAggregationRuleInText(doc) {
				return errAggregationRuleNested
			}
			continue
		}
		if kind, _ := obj["kind"].(string); kind != "" && kind != "ClusterRole" {
			continue
		}
		if meta, _ := obj["metadata"].(map[string]interface{}); meta != nil {
			if _, found := meta["aggregationRule"]; found {
				return errAggregationRuleNested
			}
		}
		if _, found := obj["aggregationRule"]; !found {
			if kind, _ := obj["kind"].(string); kind == "ClusterRole" {
				return errAggregationRuleMissing
			}
		}
	}
	return nil
}

func nestedAggregationRuleInText(doc string) bool {
	lines := strings.Split(doc, "\n")
	inMetadata := false
	metadataIndent := -1
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") || strings.HasPrefix(trimmed, "{{") {
			continue
		}
		indent := len(line) - len(strings.TrimLeft(line, " \t"))
		if strings.HasPrefix(trimmed, "metadata:") {
			inMetadata = true
			metadataIndent = indent
			continue
		}
		if !inMetadata {
			continue
		}
		if indent <= metadataIndent && trimmed != "" {
			inMetadata = false
			continue
		}
		if strings.HasPrefix(trimmed, "aggregationRule:") {
			return true
		}
	}
	return false
}

type aggregationRuleError string

func (e aggregationRuleError) Error() string { return string(e) }

const (
	errAggregationRuleNested  aggregationRuleError = "aggregationRule nested under metadata; move it to a top-level ClusterRole field (see 291b3e3 / PR #2)"
	errAggregationRuleMissing aggregationRuleError = "ClusterRole mentions aggregationRule but it is not a top-level field"
)
