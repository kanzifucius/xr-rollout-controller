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

package cli

import (
	"fmt"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

const (
	testChangeNumber = "CHG0012345"
	testService      = "billing"
)

func TestStartTriggerFlagsCopyChangeNumberAndMetadata(t *testing.T) {
	t.Parallel()
	cmd := newRolloutTriggerCommand(func() (client.Client, error) {
		return nil, fmt.Errorf("unused")
	}, new(string), "start", rolloutsv1alpha1.TriggerStart, "Append a Start trigger")
	if err := cmd.ParseFlags([]string{
		"--composition", "platformdb.example.org",
		"--revision", "platformdb.example.org-9",
		"--actor", "ada",
		"--change-number", testChangeNumber,
		"--metadata", "service=" + testService,
		"--metadata", "env=dev",
	}); err != nil {
		t.Fatalf("parse: %v", err)
	}
	got, err := rolloutTriggerFromFlags(cmd, rolloutsv1alpha1.TriggerStart)
	if err != nil {
		t.Fatalf("flags: %v", err)
	}
	if got.ChangeNumber != testChangeNumber || got.Metadata["service"] != testService || got.Metadata["env"] != "dev" {
		t.Fatalf("trigger = %#v", got)
	}
	if got.Action != rolloutsv1alpha1.TriggerStart || got.Actor != "ada" {
		t.Fatalf("trigger = %#v", got)
	}
}

func TestStartTriggerFlagsOmitEmptyChange(t *testing.T) {
	t.Parallel()
	cmd := newRolloutTriggerCommand(func() (client.Client, error) {
		return nil, fmt.Errorf("unused")
	}, new(string), "start", rolloutsv1alpha1.TriggerStart, "Append a Start trigger")
	if err := cmd.ParseFlags([]string{
		"--composition", "platformdb.example.org",
		"--revision", "platformdb.example.org-9",
	}); err != nil {
		t.Fatalf("parse: %v", err)
	}
	got, err := rolloutTriggerFromFlags(cmd, rolloutsv1alpha1.TriggerStart)
	if err != nil {
		t.Fatalf("flags: %v", err)
	}
	if got.ChangeNumber != "" || got.Metadata != nil {
		t.Fatalf("trigger = %#v", got)
	}
}

func TestApproveRejectsChangeNumberFlag(t *testing.T) {
	t.Parallel()
	cmd := newRolloutTriggerCommand(func() (client.Client, error) {
		return nil, fmt.Errorf("unused")
	}, new(string), "approve", rolloutsv1alpha1.TriggerApprove, "Append an Approve trigger")
	err := cmd.ParseFlags([]string{
		"--composition", "platformdb.example.org",
		"--revision", "platformdb.example.org-9",
		"--change-number", testChangeNumber,
	})
	if err == nil {
		t.Fatal("approve accepted --change-number")
	}
}
