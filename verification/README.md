# Formal verification

TLA+ model of the `CompositionRollout` per-composition lifecycle, checked with TLC, plus Go property tests that assert the same rules against `internal/rollout`.

The controller **does not roll back**. Abort and pause leave already-moved XRs on the target CompositionRevision. The model and the invariants below match that promise.

## What is modelled

| Model | Go |
|-------|-----|
| `phase` / `pauseReason` / `phaseBeforePause` | `status.rollouts[].phase` and pause fields |
| `targetRev` / `latestRev` / `abortedRev` | target / latest CompositionRevision + `abortedRevision` |
| `xrRev[xr]` | Manual XR `compositionRevisionRef` |
| `canarySet` / `canaryPatched` | frozen `status.rollouts[].canary.selected` and patches |
| `wavePending` | non-canary XRs still behind the target |
| `Reconcile` | one reconcile from **persisted status only** (crash/restart is a stutter) |
| `TransitionNoTrigger` | `internal/rollout.Transition` without a trigger |
| Triggers | `Start` / `Approve` / `Resume` / `Abort` (revision-bound) |

Phases match the CRD: `Idle`, `Canarying`, `Soaking`, `AwaitingApproval`, `Promoting`, `Paused`, `Completed`, `Aborted`.

Environment nondeterminism: XR patch failure, canary/soak/wave health failure, a newer CompositionRevision mid-rollout (`Restart` vs `Queue`), composition overlap, target revision deletion, `spec.suspend`, and controller crash between steps.

Deliberately out of scope: multi-composition objects, hub/remote modes, `PromotionPipeline` hops, dry-run simulation detail, notifications, OwnerTree forest packing, and UID-hash canary identity (the model uses a size-bounded deterministic canary set).

## Safety invariants (TLC)

| Invariant | Plain meaning |
|-----------|----------------|
| `InvValidPhase` | Status phase is always one of the CRD enum values. |
| `InvCanaryBound` | Canary set size ≤ `CanaryLimit`; only that set is patched before `Promoting`. |
| `InvWavePendingSubset` | Wave work is the non-canary remainder; each wave step patches ≤ `WaveBatchSize`. |
| `InvPromotionGate` | `AwaitingApproval` / `Promoting` only after soak has passed for this target. |
| `InvAbortDoesNotRevert` | Abort snapshots XR revisions and never writes an older revision (no rollback). |
| `InvNoConcurrentActiveOwnership` | Another `CompositionRollout` claiming the same composition cannot stay mid-rollout (overlap pauses). |
| `InvCanaryFrozenSubset` | `canaryPatched ⊆ canarySet` (frozen membership). |
| `RevisionMono` | XR revision numbers never decrease across any step. |
| `TerminalToIdle` | `Completed` / `Aborted` only move to `Idle` on the next transition. |

## Liveness / progress (TLC)

Checked under `SpecProgress` (weak fairness on reconcile, soak pass, new revision, and Resume; environment eventually cooperative with `AutoPromote` + `Queue`):

| Property | Plain meaning |
|----------|----------------|
| `LivenessFleetCaughtUpOrAborted` | Once `MaxRev` exists: either every XR reaches it and the machine is `Idle`, or that revision was `Aborted` (Abort pins `abortedRev` so AutoStart will not retry the same revision). |
| `LivenessNoStuckGate` | No infinite stay in `AwaitingApproval` when AutoPromote is forced. |

## Run locally

Requires Java 17+ (Temurin or similar).

```bash
make verify          # download pinned tla2tools.jar + TLC safety + progress
make verify-safety   # CompositionRollout.cfg only
make verify-progress # CompositionRolloutProgress.cfg only
```

The Makefile pins `TLA2TOOLS_VERSION` and verifies the jar `sha256` before running TLC.

Small model (CI): 3 XRs, canary limit 1, wave batch 1, max revision 2.

## Go property tests

```bash
go test ./internal/rollout/ -run TestProperty -count=1
```

These use `testing/quick` (stdlib) on `Transition`, `SelectCanaries`, and `ComputeBatchSize` — the same promotion-after-soak, canary/wave bounds, abort side effects, and terminal→Idle rules as the TLA+ invariants.

## Deterministic simulation (DST)

`internal/sim` runs the **real** `CompositionRolloutReconciler.Reconcile` against an in-memory client / dynamic fake with a seeded RNG for environment events and fault injection. Two `CompositionRollout` objects (different compositions) are interleaved each step. On failure it prints the seed and a minimal event trace; replay with:

```bash
make sim SEEDS=7
# or
SIM_SEEDS=7 go test ./internal/sim/ -run TestDSTQuickSweep -count=1 -v
```

| DST check | TLA+ counterpart |
|-----------|------------------|
| `InvValidPhase` | `InvValidPhase` |
| `InvCanaryBound` | `InvCanaryBound` / wave spot-check |
| `InvPromotionGate` | `InvPromotionGate` |
| `InvNoConcurrentActiveOwnership` | `InvNoConcurrentActiveOwnership` |
| `InvRevisionsNeverDecrease` | `RevisionMono` / `InvAbortDoesNotRevert` |
| step-budget quiet terminal | `LivenessFleetCaughtUpOrAborted` / `TerminalToIdle` |

Faults / environment simulated:

- XR patch failures and status-update conflicts (conflict retried in-step like a requeue)
- Stale XR list reads (lagged fleet snapshot served to the dynamic client)
- Missed or duplicated reconciles (watch loss / redelivery)
- Controller crash/restart between steps (fresh client stack; resume from persisted status only)
- Simulated clock advance past soak / wave deadlines (rewrites persisted `SoakEndsAt` / `WaveEndsAt`)
- Newer CompositionRevision mid-rollout, health Ready/Synced flips, heal-all
- `spec.suspend` / Resume, overlap claim on the primary composition, Approve / Abort
- Interleaved reconcile of a second rollout on a different composition

CI: `.github/workflows/sim.yml` (`make sim SEED_COUNT=15`, typically under a minute). Longer local runs: `make sim SEED_COUNT=200`.

## Mapping notes for reviewers

- **No rollback invariant:** a “rollback restores previous revision” property would be **false** for this controller by design. We check `InvAbortDoesNotRevert` / `RevisionMono` instead.
- **Overlap:** mid-rollout overlap pauses; clearing overlap does **not** auto-resume mid-rollout (only Idle pauses clear via `clearIdlePause`). Resume is required — see `TestClearIdlePause`.
- **Idempotency:** all model variables are status-like; `CrashRestart` is `UNCHANGED vars`.
