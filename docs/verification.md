# Formal verification

The repository keeps a TLA+ model of the per-composition rollout state machine next to the Go code that implements it.

**Source of truth for how to run checks and what each invariant means:** [verification/README.md](https://github.com/kanzifucius/xr-rollout-controller/blob/main/verification/README.md) in the GitHub repository.

## Why it exists

- Catch design bugs in phase transitions (canary → soak → environment gate → waves) before they land only in Go.
- Keep `internal/rollout.Transition` honest against the same safety and progress rules via TLC and `testing/quick` property tests.

## Quick commands

```bash
make verify                 # TLC safety + progress (downloads pinned tla2tools.jar)
go test ./internal/rollout/ -run TestProperty -count=1
make sim SEED_COUNT=15      # deterministic simulation (DST) seed sweep
make sim SEEDS=7            # replay one failing seed
```

Requires Java 17+ for TLC. CI runs `.github/workflows/verify.yml` (TLC) and `.github/workflows/sim.yml` (DST) on pull requests.

DST drives the real reconciler under a seeded fault injector (including stale lists, soak clock advance, crash/restart, and interleaved rollouts) and asserts the same safety properties as the TLA+ model. See [verification/README.md](https://github.com/kanzifucius/xr-rollout-controller/blob/main/verification/README.md#deterministic-simulation-dst).

## What the controller promises (and does not)

The controller **does not roll back**. Abort and pause leave XRs that already moved on the new CompositionRevision. The model checks that revisions never decrease and that Abort does not write an older revision — not a fictional “restore previous revision” property.

Promotion into waves requires a passed soak (or Approve after soak under `ManualApproval`). Canary and wave batch sizes stay within configured limits. Two `CompositionRollout` objects must not actively drive the same composition (overlap pauses).
