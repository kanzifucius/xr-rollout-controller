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
	"fmt"
	"sort"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/rollout"
	"github.com/kanzifucius/xr-rollout-controller/internal/xp"
)

const (
	stateDone    = "Done"
	statePending = "Pending"
	stateActive  = "Active"

	maxOwnerTreeRoots     = 50
	maxOwnerTreeUnhealthy = 3
)

type rootInfo struct {
	cand      rollout.Candidate
	status    rolloutsv1alpha1.OwnerTreeRootStatus
	prio      int
	needsWork bool
}

func currentGroup(ot *rolloutsv1alpha1.OwnerTreeStatus) string {
	if ot == nil || ot.Cycle == nil {
		return ""
	}
	return ot.Cycle.CurrentGroup
}

func setCurrentGroup(ot *rolloutsv1alpha1.OwnerTreeStatus, name string) {
	if ot.Cycle == nil {
		if name == "" {
			return
		}
		ot.Cycle = &rolloutsv1alpha1.OwnerTreeCycle{}
	}
	ot.Cycle.CurrentGroup = name
}

// ownerTreeCycleIdle reports whether no cycle is running, so the next
// canary selection begins a new one.
func ownerTreeCycleIdle(ot *rolloutsv1alpha1.OwnerTreeStatus) bool {
	switch ot.Phase {
	case rolloutsv1alpha1.PhaseIdle, rolloutsv1alpha1.PhaseCompleted, rolloutsv1alpha1.PhaseAborted, "":
		return true
	case rolloutsv1alpha1.PhaseCanarying, rolloutsv1alpha1.PhaseSoaking,
		rolloutsv1alpha1.PhaseAwaitingApproval, rolloutsv1alpha1.PhasePromoting,
		rolloutsv1alpha1.PhasePaused:
		return false
	default:
		_ = impossiblePhase(ot.Phase)
		return true
	}
}

// beginOwnerTreeCycle replaces the previous cycle record and records each
// composition's source revision (the revision most managed XRs run now).
func beginOwnerTreeCycle(
	cr *rolloutsv1alpha1.CompositionRollout,
	ot *rolloutsv1alpha1.OwnerTreeStatus,
	forest rolloutForest,
	now metav1.Time,
) {
	group := currentGroup(ot)
	t := now
	ot.Cycle = &rolloutsv1alpha1.OwnerTreeCycle{
		ID:           now.UTC().Format("20060102T150405Z"),
		StartedAt:    &t,
		CurrentGroup: group,
	}
	for comp, latest := range forest.latestByComposition {
		st := findCompositionState(&cr.Status, comp)
		st.SourceRevision = managedSourceRevision(forest.managedByComposition[comp], latest.revisions)
	}
}

func finishOwnerTreeCycle(ot *rolloutsv1alpha1.OwnerTreeStatus, outcome rolloutsv1alpha1.OwnerTreeCycleOutcome, now metav1.Time) {
	if ot.Cycle == nil {
		ot.Cycle = &rolloutsv1alpha1.OwnerTreeCycle{}
	}
	t := now
	ot.Cycle.CompletedAt = &t
	ot.Cycle.Outcome = outcome
}

func ownerTreeStage(ot *rolloutsv1alpha1.OwnerTreeStatus) string {
	switch ot.Phase {
	case rolloutsv1alpha1.PhaseCanarying:
		return rolloutsv1alpha1.OwnerTreeStageCanary
	case rolloutsv1alpha1.PhaseSoaking:
		return rolloutsv1alpha1.OwnerTreeStageSoak
	case rolloutsv1alpha1.PhaseAwaitingApproval:
		return rolloutsv1alpha1.OwnerTreeStageAwaitingApproval
	case rolloutsv1alpha1.PhasePromoting:
		if w := ot.Wave; w != nil && w.Current > 0 {
			return fmt.Sprintf("%s %d/%d", rolloutsv1alpha1.OwnerTreeStageWave, w.Current, w.Total)
		}
		return rolloutsv1alpha1.OwnerTreeStageWave
	case rolloutsv1alpha1.PhasePaused:
		return rolloutsv1alpha1.OwnerTreeStagePaused
	case rolloutsv1alpha1.PhaseIdle, rolloutsv1alpha1.PhaseCompleted, rolloutsv1alpha1.PhaseAborted, "":
		if ot.Cycle != nil && ot.Cycle.Outcome != "" {
			if ot.Cycle.Outcome == rolloutsv1alpha1.OwnerTreeOutcomeSucceeded {
				return rolloutsv1alpha1.OwnerTreeStageDone
			}
			return string(ot.Cycle.Outcome)
		}
		return ""
	default:
		_ = impossiblePhase(ot.Phase)
		return ""
	}
}

func unhealthyReason(ready, synced *metav1.Condition) string {
	var parts []string
	for _, c := range []struct {
		n    string
		cond *metav1.Condition
	}{{"Ready", ready}, {"Synced", synced}} {
		if c.cond != nil && c.cond.Status == metav1.ConditionTrue {
			continue
		}
		switch {
		case c.cond == nil:
			parts = append(parts, c.n+"=Unknown")
		case c.cond.Reason != "":
			parts = append(parts, fmt.Sprintf("%s=%s (%s)", c.n, c.cond.Status, c.cond.Reason))
		default:
			parts = append(parts, fmt.Sprintf("%s=%s", c.n, c.cond.Status))
		}
	}
	return strings.Join(parts, ", ")
}

// refreshOwnerTreeView rebuilds cycle.stage, summary, groups and roots from
// the live XRs. Nothing here is read back by the coordinator, so a restart
// recomputes it.
func (r *CompositionRolloutReconciler) refreshOwnerTreeView(
	cr *rolloutsv1alpha1.CompositionRollout,
	ot *rolloutsv1alpha1.OwnerTreeStatus,
	forest rolloutForest,
	desired map[string]string,
) {
	_ = r
	if ot.Cycle != nil {
		ot.Cycle.Stage = ownerTreeStage(ot)
	}
	canary := ownerTreeCanaryRootSet(ot)
	var wave map[string]struct{}
	var waveNo int32
	if ot.Wave != nil && ot.Phase == rolloutsv1alpha1.PhasePromoting {
		wave = refSet(ot.Wave.Selected)
		waveNo = ot.Wave.Current
	}
	active := !ownerTreeCycleIdle(ot)

	infos := make([]rootInfo, 0, len(forest.forest.Roots()))
	sum := &rolloutsv1alpha1.OwnerTreeSummary{}
	for _, root := range forest.forest.Roots() {
		key := rolloutsv1alpha1.XRKey(root.Namespace, root.Name)
		rs := rolloutsv1alpha1.OwnerTreeRootStatus{
			ID:          rolloutsv1alpha1.OwnerTreeRootID{Namespace: root.Namespace, Name: root.Name, UID: root.UID},
			Composition: forest.compByKey[key],
		}
		if ru := forest.byKey[key]; ru != nil {
			rs.ID.Kind = ru.GetKind()
		}
		if info, ok := forest.forest.RootInfoFor(root.UID); ok {
			rs.RootReason = string(info.Reason)
			rs.OwnerKind, rs.OwnerName = info.OwnerKind, info.OwnerName
		}
		rs.Tree.Depth = int32(forest.forest.Depth(root))
		byComp := map[string]*rolloutsv1alpha1.OwnerTreeCompositionProgress{}
		for _, m := range forest.forest.Expand(root) {
			mk := rolloutsv1alpha1.XRKey(m.Namespace, m.Name)
			u := forest.byKey[mk]
			if u == nil {
				continue
			}
			comp := forest.compByKey[mk]
			bc := byComp[comp]
			if bc == nil {
				bc = &rolloutsv1alpha1.OwnerTreeCompositionProgress{Composition: comp}
				byComp[comp] = bc
			}
			rs.Members.Total++
			rs.Tree.Members++
			bc.Total++
			if want := desired[comp]; want == "" || xp.GetCompositionRevisionRef(u) == want {
				rs.Members.Updated++
				bc.Updated++
			}
			ok, ready, synced := xp.IsReadyAndSynced(u)
			if ok {
				rs.Members.Healthy++
				bc.Healthy++
			} else if len(rs.Unhealthy) < maxOwnerTreeUnhealthy {
				rs.Unhealthy = append(rs.Unhealthy, rolloutsv1alpha1.OwnerTreeUnhealthyMember{
					Ref:         rolloutsv1alpha1.XRRef{Namespace: m.Namespace, Name: m.Name},
					Composition: comp,
					Reason:      unhealthyReason(ready, synced),
				})
			}
		}
		for _, bc := range byComp {
			rs.Members.Compositions = append(rs.Members.Compositions, *bc)
		}
		sort.Slice(rs.Members.Compositions, func(i, j int) bool {
			return rs.Members.Compositions[i].Composition < rs.Members.Compositions[j].Composition
		})

		needs := treeNeedsUpdate(forest, root, desired)
		_, inCanary := canary[key]
		_, inWave := wave[key]
		prio := 2
		switch {
		case active && inWave:
			rs.Stage, rs.Wave, prio = "Wave", waveNo, 0
			sum.Roots.InWave++
		case active && inCanary:
			rs.Stage, prio = "Canary", 0
			sum.Roots.Canary++
		case needs:
			rs.Stage, prio = statePending, 1
			sum.Roots.Pending++
		default:
			rs.Stage = "Updated"
		}
		if !needs {
			sum.Roots.Updated++
		}
		if rs.Members.Healthy < rs.Members.Total {
			sum.Roots.Unhealthy++
			prio = 0
		}
		sum.Members.Total += rs.Members.Total
		sum.Members.Updated += rs.Members.Updated
		sum.Members.Healthy += rs.Members.Healthy
		infos = append(infos, rootInfo{cand: root, status: rs, prio: prio, needsWork: needs})
		sum.Roots.Total++
	}
	for _, n := range forest.unmanagedByComposition {
		sum.Members.Unmanaged += n
	}
	sum.RootsProgress = fmt.Sprintf("%d/%d", sum.Roots.Updated, sum.Roots.Total)
	sum.HealthyProgress = fmt.Sprintf("%d/%d", sum.Members.Healthy, sum.Members.Total)
	ot.Summary = sum

	ot.Groups = ownerTreeGroups(cr, ot, forest, active, infos)

	sort.SliceStable(infos, func(i, j int) bool { return infos[i].prio < infos[j].prio })
	ot.RootsTruncated = len(infos) > maxOwnerTreeRoots
	if len(infos) > maxOwnerTreeRoots {
		infos = infos[:maxOwnerTreeRoots]
	}
	ot.Roots = nil
	for i := range infos {
		ot.Roots = append(ot.Roots, infos[i].status)
	}
}

func refSetFromCandidates(cs []rollout.Candidate) map[string]struct{} {
	out := make(map[string]struct{}, len(cs))
	for _, c := range cs {
		out[rolloutsv1alpha1.XRKey(c.Namespace, c.Name)] = struct{}{}
	}
	return out
}

func ownerTreeGroups(
	cr *rolloutsv1alpha1.CompositionRollout,
	ot *rolloutsv1alpha1.OwnerTreeStatus,
	forest rolloutForest,
	active bool,
	infos []rootInfo,
) []rolloutsv1alpha1.OwnerTreeGroupStatus {
	groupOf := ownerTreeRootGroupOf(forest)
	phases := ownerTreeGroupPhases(cr, forest, groupOf)
	out := make([]rolloutsv1alpha1.OwnerTreeGroupStatus, 0, len(phases))
	cands := make([]rollout.Candidate, 0, len(infos))
	for i := range infos {
		cands = append(cands, infos[i].cand)
	}
	for _, ph := range phases {
		inSet := refSetFromCandidates(rollout.FilterCandidatesByGroup(cands, groupOf, ph))
		var total, updated int
		for i := range infos {
			if _, ok := inSet[rolloutsv1alpha1.XRKey(infos[i].cand.Namespace, infos[i].cand.Name)]; !ok {
				continue
			}
			total++
			if !infos[i].needsWork {
				updated++
			}
		}
		state := statePending
		switch {
		case total > 0 && updated == total:
			state = stateDone
		case active && ph.Name == currentGroup(ot):
			state = stateActive
		}
		out = append(out, rolloutsv1alpha1.OwnerTreeGroupStatus{
			Name: ph.Name, State: state, Roots: fmt.Sprintf("%d/%d", updated, total),
		})
	}
	return out
}
