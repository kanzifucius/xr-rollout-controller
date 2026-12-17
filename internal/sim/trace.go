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
)

// Trace records a minimal event log for replay.
type Trace struct {
	Seed   int64
	Events []string
}

func (t *Trace) Event(kind, detail string) {
	if detail == "" {
		t.Events = append(t.Events, kind)
		return
	}
	t.Events = append(t.Events, kind+": "+detail)
}

func (t *Trace) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "seed=%d\n", t.Seed)
	for i, e := range t.Events {
		fmt.Fprintf(&b, "%03d %s\n", i, e)
	}
	return b.String()
}
