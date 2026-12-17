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

package rollout

import "sort"

// TreeNode is one Manual XR in a CompositionRollout fleet.
type TreeNode struct {
	Candidate
	Composition string
	// APIGroup is the XR's API group (from its GVK / compositeTypeRef).
	APIGroup string
	// OwnerUIDs are metadata.ownerReferences[].uid values. Edges are kept
	// only when the UID is another node in the same forest.
	OwnerUIDs []string
}

// Forest is the ownerReference graph restricted to one CompositionRollout fleet.
type Forest struct {
	byUID    map[string]TreeNode
	parent   map[string]string   // child UID → parent UID in fleet
	children map[string][]string // parent UID → child UIDs
	roots    []Candidate
}

// BuildForest links nodes whose ownerRef UIDs appear in the fleet. An XR
// whose owners all lie outside the fleet is a root. Cycles are broken by
// treating the first node that closes a loop as a root.
func BuildForest(nodes []TreeNode) Forest {
	f := Forest{
		byUID:    make(map[string]TreeNode, len(nodes)),
		parent:   make(map[string]string, len(nodes)),
		children: make(map[string][]string, len(nodes)),
	}
	for _, n := range nodes {
		if n.UID == "" {
			continue
		}
		f.byUID[n.UID] = n
	}
	for uid, n := range f.byUID {
		parentUID := ""
		for _, own := range n.OwnerUIDs {
			if _, ok := f.byUID[own]; ok && own != uid {
				parentUID = own
				break
			}
		}
		if parentUID == "" {
			continue
		}
		if createsCycle(f.parent, uid, parentUID) {
			continue
		}
		f.parent[uid] = parentUID
		f.children[parentUID] = append(f.children[parentUID], uid)
	}
	for _, kids := range f.children {
		sort.SliceStable(kids, func(i, j int) bool {
			a, b := f.byUID[kids[i]], f.byUID[kids[j]]
			if a.Namespace != b.Namespace {
				return a.Namespace < b.Namespace
			}
			return a.Name < b.Name
		})
	}
	roots := make([]Candidate, 0, len(f.byUID))
	for uid, n := range f.byUID {
		if _, ok := f.parent[uid]; ok {
			continue
		}
		roots = append(roots, n.Candidate)
	}
	sort.SliceStable(roots, func(i, j int) bool {
		if roots[i].Namespace != roots[j].Namespace {
			return roots[i].Namespace < roots[j].Namespace
		}
		return roots[i].Name < roots[j].Name
	})
	f.roots = roots
	return f
}

func createsCycle(parent map[string]string, child, parentUID string) bool {
	seen := map[string]struct{}{child: {}}
	cur := parentUID
	for cur != "" {
		if _, ok := seen[cur]; ok {
			return true
		}
		seen[cur] = struct{}{}
		cur = parent[cur]
	}
	return false
}

// Roots returns fleet members with no owner in the forest.
func (f Forest) Roots() []Candidate {
	out := make([]Candidate, len(f.roots))
	copy(out, f.roots)
	return out
}

// RootsForComposition returns roots whose Composition matches name.
func (f Forest) RootsForComposition(composition string) []Candidate {
	var out []Candidate
	for _, r := range f.roots {
		n, ok := f.byUID[r.UID]
		if !ok {
			continue
		}
		if n.Composition == composition {
			out = append(out, r)
		}
	}
	return out
}

// Node returns the tree node for a candidate UID, if present.
func (f Forest) Node(uid string) (TreeNode, bool) {
	n, ok := f.byUID[uid]
	return n, ok
}

// Expand returns the root and its fleet dependents in parent-first order.
func (f Forest) Expand(root Candidate) []Candidate {
	n, ok := f.byUID[root.UID]
	if !ok {
		// Fall back to namespace/name match when UID is missing from the key.
		for _, cand := range f.byUID {
			if cand.Namespace == root.Namespace && cand.Name == root.Name {
				n = cand
				ok = true
				break
			}
		}
	}
	if !ok {
		return nil
	}
	out := make([]Candidate, 0, 4)
	var walk func(uid string)
	walk = func(uid string) {
		node, ok := f.byUID[uid]
		if !ok {
			return
		}
		out = append(out, node.Candidate)
		for _, child := range f.children[uid] {
			walk(child)
		}
	}
	walk(n.UID)
	return out
}

// ExpandComposition returns Expand(root) filtered to one composition, still
// parent-first among that composition's members.
func (f Forest) ExpandComposition(root Candidate, composition string) []Candidate {
	all := f.Expand(root)
	out := make([]Candidate, 0, len(all))
	for _, c := range all {
		n, ok := f.byUID[c.UID]
		if !ok {
			continue
		}
		if n.Composition == composition {
			out = append(out, c)
		}
	}
	return out
}

// FindByRef locates a node by namespace/name.
func (f Forest) FindByRef(namespace, name string) (TreeNode, bool) {
	for _, n := range f.byUID {
		if n.Namespace == namespace && n.Name == name {
			return n, true
		}
	}
	return TreeNode{}, false
}

// IsRoot reports whether uid has no parent in the forest.
func (f Forest) IsRoot(uid string) bool {
	if _, ok := f.byUID[uid]; !ok {
		return false
	}
	_, hasParent := f.parent[uid]
	return !hasParent
}

// AggregateHealth folds per-XR soak items into one root unit: the root is
// Ready/Synced only when every member is, and transition times are the latest
// so a mid-soak flap on any member keeps the root from counting as stable.
func AggregateHealth(items []HealthItem) HealthItem {
	if len(items) == 0 {
		return HealthItem{}
	}
	out := HealthItem{ReadyTrue: true, SyncedTrue: true}
	for _, item := range items {
		if !item.ReadyTrue {
			out.ReadyTrue = false
		}
		if !item.SyncedTrue {
			out.SyncedTrue = false
		}
		if item.ReadySince.After(out.ReadySince) {
			out.ReadySince = item.ReadySince
		}
		if item.SyncedSince.After(out.SyncedSince) {
			out.SyncedSince = item.SyncedSince
		}
	}
	return out
}
