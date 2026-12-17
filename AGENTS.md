# Agent Guidelines for xr-rollout-controller

Guidelines for coding agents working in this repository.
The controller rolls Crossplane v2 CompositionRevision upgrades onto Manual composite resources (XRs): canary, soak, per-environment gate, then waves. It does not roll back.

## Project Overview

- **Language**: Go 1.23+ (`go.mod`)
- **Scaffold**: Kubebuilder / controller-runtime
- **Module path**: `github.com/kanzifucius/xr-rollout-controller`
- **API**: cluster-scoped `CompositionRollout` (`xp.kanzifucius.io/v1alpha1`, short name `xrollout`)
- **Crossplane**: v2 only. No claims. XRs may be namespaced or cluster-scoped.
- **Write surface**: server-side apply of `spec.crossplane.compositionRevisionRef.name` on Manual XRs only. Field manager `xr-rollout-controller`. Never write `compositionUpdatePolicy`, `compositionRef`, labels, or XR schema fields.

User docs: [https://kanzifucius.github.io/xr-rollout-controller/](https://kanzifucius.github.io/xr-rollout-controller/). Design notes that are not on that site: `docs/xr-rollout-controller-plan.md`, `docs/IMPLEMENTATION.md`.

## Build and test

```bash
make generate manifests   # controller-gen (deepcopy, CRDs, RBAC)
make sync-chart-crds      # copy config/crd/bases into the Helm chart
make test                 # unit tests; envtest skips when Kubebuilder assets are absent
make lint                 # golangci-lint (version pinned in the Makefile)
make verify               # TLC safety + progress (Java 17+; downloads pinned tla2tools.jar)
make sim SEED_COUNT=15    # deterministic simulation (DST) seed sweep
make docker-build IMG=xr-rollout-controller:dev

# One package or one test
go test ./internal/rollout/ -run TestTransitionSoakPassedPolicies -count=1
go test ./internal/rollout/ -run TestProperty -count=1
make sim SEEDS=7          # replay one DST seed
```

`make test` also runs `generate`, `manifests`, `fmt`, and `vet`. Do not commit `cover.out`, `bin/`, or `site/`. Formal model: `verification/` (see `verification/README.md`). DST harness: `internal/sim`.

Kind end-to-end is `make test-e2e` and needs a running kind cluster. `.github/workflows/test-e2e.yml` runs it on every PR (informational; not a required merge check). Required CI is `.github/workflows/test.yml` (`make test`), `.github/workflows/lint.yml`, `.github/workflows/verify.yml` (`make verify`), and `.github/workflows/sim.yml` (`make sim`). Scenario coverage lives under `test/e2e/` (`Label("scenarios")`): canary strategies, soak, promotion gates, triggers, dry-run, OwnerTree/Flat ordering, overlap, drift, and suspend.

## Code map

Published overview: `docs/code-map.md`.

```
cmd/manager/                # flags: --mode, --environment, --promoter, --metrics-aggregate-only
cmd/xr-rollout/             # CLI and terminal UI
api/v1alpha1/               # CompositionRollout + PromotionPipeline types and generated deepcopy
internal/compositionrollout/  # CompositionRollout reconciler, watches, indexes, SSA XR patch, hub remote
internal/rollout/           # pure state machine, canary, health, waves, triggers
internal/promotion/         # PromotionPipeline reconciler, catalogue, fleet, Start writer
internal/promotion/hop/     # pure hop DecideHop / DecideHopPolicy (no clients)
internal/clusters/          # kubeconfig Secret provider for remote and hub
internal/xp/                # unstructured XR accessors
internal/metrics/           # Prometheus metrics (no per-XR labels)
internal/notify/            # webhook POST helpers
internal/triggerssa/        # shared SSA for trigger map entries
internal/cli/               # CLI library for cmd/xr-rollout
charts/xr-rollout-controller/  # Helm chart, including CRDs and the admission policy
config/                     # kubebuilder CRD, RBAC, samples, kustomize installer
verification/               # TLA+ CompositionRollout model + TLC configs
internal/sim/               # deterministic simulation (DST) of Reconcile
```

Phase changes belong in `internal/rollout` (`Transition` and the trigger helpers). The CompositionRollout reconciler applies that decision: list the managed XRs from the cache, patch, write status. Hop gates belong in `internal/promotion/hop`; the promoter reconciler only walks clusters and writes `Start`. Keep both pure packages free of Kubernetes clients so table tests stay there. When changing `Transition` phases or promotion gates, update `verification/CompositionRollout.tla` (and property tests under `internal/rollout/properties_test.go`) so TLC and `make verify` stay aligned.

Switch on `RolloutPhase`, `TriggerAction`, `PromotionPolicy`, `CanaryStrategy`, `Ordering`, `NotificationStage`, and `NotificationAuthType` exhaustively (same for the promoter's `PromotionApproval` and `PromotionTriggerAction`). List every known constant before `default`; use `impossible*` helpers (`never` return) for unknown API values. The `exhaustive` golangci-lint rule (`default-signifies-exhaustive: false`) fails the lint job when a new constant is omitted.

## Behaviour that must stay true

- `spec.apiGroups` discovers Compositions by `compositeTypeRef` API group. `Exact` (default) matches one group; `DNSSubtree` also matches DNS children (`star.bob.platform.com` under `bob.platform.com`) and the apex, never a bare suffix (`notbob.platform.com`). Explicit `spec.compositions` win on name clash. Each discovered Composition keeps its own revision stream. `status.governedCompositions` / `status.discoveredAPIGroups` record the expand. At least one of `compositions` or `apiGroups` must be set.
- `spec.ordering` defaults to `OwnerTree`: canary/wave units are roots whose ownerReferences do not point at another Manual XR in this CompositionRollout's managed set; Count/Percent and wave batchSize apply to roots **across the whole object** via `status.ownerTree` (one canary cohort and one soak, not per-composition parallel soaks), or to the active `spec.ownerTree.groupOrder` entry's roots when that list is set (each API group finishes canary through waves before the next; unlisted groups follow in name order; full child trees still expand across groups); `status.ownerTree` reports progress for humans: `cycle` (id, startedAt, completedAt, outcome Succeeded/Aborted/Superseded, stage, currentGroup; persists after the phase returns to Idle until the next Start and drives the Succeeded and Ready conditions), `summary` (root and member counts), `groups[]`, and `roots[]` (max 50, active/unhealthy first, `rootsTruncated`; each with `id` kind/namespace/name/uid, `rootReason` NoOwner/OwnerNotManaged/CycleBroken, `tree` members and depth, per-composition counts, at most 3 unhealthy samples), plus `canary.selected` / `wave.selected`; no per-XR lists are kept, pending work is derived from live XRs; `onNewRevision: Restart` records a running cycle as Superseded; selecting a root patches that tree (each XR to its composition's target revision) parent-first; soak `maxUnhealthy` counts roots but waits for each whole tree Ready+Synced. `spec.settleWindow` (default 30s, `0` disables; OwnerTree only) holds a new cycle until no governed composition has published a CompositionRevision (creationTimestamp) for that long, so related compositions that publish seconds apart are pinned together. The coordinator persists the selection and pinned targets to status before it sends any canary or wave XR patch; a failed status write means no patch and a short requeue. `Flat` keeps independent per-composition XR selection and ignores `spec.ownerTree` and `spec.settleWindow`. OwnerRefs outside the managed set are ignored. Dependent-only compositions do not canary or soak on their own.
- Canary membership is frozen in `status.rollouts[].canary.selected`. Do not recompute it mid-rollout. Drop members that leave the live managed Manual set (deleted, Automatic, or out of selector); if the set empties mid-rollout, pause with `CanarySetEmpty`.
- `Count` and `Percent` selection is a hash of the XR UID, with namespace and name as the tie-break. `preferredNamespaces` is ignored for `LabelSelector`.
- Soak health is `Ready` and `Synced` both `True`, and stable since the soak started. A mid-window flip to `False` fails that XR (or that root's tree under `OwnerTree`).
- `--environment` selects `spec.promotion.environments[name]`. A missing key uses `defaultPolicy`, which defaults to `ManualApproval`.
- `spec.triggers` is append-only from the controller's point of view. Acknowledge in status. Do not delete or edit spec. `Approve`, `Resume`, and `Abort` must match the target revision or they are `Stale`.
- `spec.notifications` is optional. The controller that owns status sends one POST per matching event. An empty `stages` list means every phase change. `Wave` and `Trigger` are opt-in. Auth is none, bearer, a static header map, or basic, from a Secret in the controller namespace. There is no HMAC and no mTLS. A miss is recorded on `status.notificationMisses`, is not retried, and does not pause the rollout.
- Abort and pause do not revert XRs already moved to the new revision.
- A per-composition operational failure (list/discover/watch/patch for that Composition) pauses that composition in `status.rollouts[]` and continues the others on the same `CompositionRollout`. Reconcile always writes status when a composition fails (including overlap-list and apiGroups expand failures). XR patch failures in a canary or wave attempt every remaining XR in that batch, then pause with the failure reason. `CompositionUnavailable` clears when access works again; `CredentialDenied` still needs `Resume`. Overlap and `spec.suspend` still pause every composition.
- `spec.suspend` pauses every composition and ignores triggers until it is cleared.
- Two `CompositionRollout` objects must not claim the same composition. Admission rejects it; the reconciler still pauses on overlap.
- Metrics must not use per-XR labels. `--metrics-aggregate-only` drops the composition label.
- The promoter only appends a revision-bound `Start` on the next cluster after the previous cluster has completed that revision. It does not patch XRs, `compositionUpdatePolicy`, or `autoStart`. `Paused` and `Aborted` do not promote. Unset `PromotionPipeline` hop fields keep that gate. Opt-in approval, revision match, inter-cluster soak, or a completed-fleet percentage can hold the write. A `Skip` trigger can treat one cluster as satisfied for a named revision. `Skip` does not append `Start` when that cluster's rollout is a dry run.
- `spec.dryRun: true` simulates that `CompositionRollout`. It does not write `compositionRevisionRef` or `compositionUpdatePolicy`. It does not set `completedAt` or phase `Completed`. The promoter must not append `Start` because either cluster is a dry run. `spec.dryRunChain: true` records that `Start` on the pipeline and still does not append it.
- `--mode` defaults to `local`. `local` reconciles `CompositionRollout` on this cluster. `remote` only appends `Start`; each spoke runs its own controller. `hub` keeps `CompositionRollout` and status on this install and patches spoke `compositionRevisionRef`. `spec.cluster` is the promotion key. `spec.kubeconfigSecretRef` is hub mode only; when it is unset the Secret name is `spec.cluster`. Several Secrets may share one `spec.cluster`. Hub mode does not also run the local reconciler. The environment for `remote` and `hub` is the kubeconfig Secret annotation `xp.kanzifucius.io/environment`, not the cluster name and not the process `--environment`. The promoter still only appends `Start`.

## Helm and release

The chart is the supported install. `aggregationRule` on the XR ClusterRole is a top-level field (never under `metadata`). `TestAggregationRuleMustNotNestUnderMetadata` guards `config/rbac` and the chart; nesting was rejected by the API server in 291b3e3 / PR #2.

`make build-installer` rewrites `config/manager` image settings. Do not commit that kustomize edit.

`.github/workflows/release.yml` publishes the image, GitHub Release assets, and the OCI chart. It still runs on tag push and on `main` (image only). `workflow_dispatch` can cut a release-candidate or stable release without a prior local tag push: leave `version` empty to auto-calculate from git tags (`bump` = `patch` or `minor`), or pass an explicit SemVer without `v`; that path creates the annotated tag then publishes. Do not fold docs publishing into that file. `.github/workflows/docs.yml` publishes the site on the same tag push, and accepts an optional tag on its own `workflow_dispatch` after a manual Release run.

Image tags keep the leading `v` (`v1.2.3`). Chart versions strip it (`1.2.3`). A pre-release tag (`v1.2.3-rc.1`, `v1.2.3-alpha.1`, optional `+build` metadata) publishes that image tag only, a GitHub pre-release (`--prerelease`, `--latest=false`, generated notes, the same `install.yaml` and CRD assets), and the chart version without `v`. It does not move the image `latest` tag, retag a stable or `latest` chart, or move the mike `latest` alias. Stable `vMAJOR.MINOR.PATCH` tags (optional `+build`) keep the current publish path, including moving the mike `latest` alias. Pushes to `main` still publish the short SHA and image `latest`, and docs version `dev`. The split is `hack/release-tag.sh`, checked by `hack/release-tag_test.sh` (`make test-release-tag`). Packages are public (no pull secret in the default install).

## Docs site

```bash
python3 -m pip install -r requirements-docs.txt
mkdocs build --strict
```

- British English in user-facing docs (`organisation`, `behaviour`, `stabilisation`).
- The site URL is `https://kanzifucius.github.io/xr-rollout-controller/`. Do not add a custom domain.
- mike versions: `dev` from `main`; a stable tag `vX.Y.Z` (optional `+build`) becomes version `X.Y.Z` and moves the `latest` alias. A pre-release tag publishes its own version and leaves `latest` on the last stable version. A hyphen only in build metadata does not make a pre-release. mike commits that tree to `gh-pages`, which Pages serves. Do not put `environment: github-pages` on the docs job: that environment only allows the `gh-pages` branch, so a run on `main` is rejected before mike pushes. Do not call the Pages REST API to create the site: `GITHUB_TOKEN` cannot (HTTP 403).
- `docs/xr-rollout-controller-plan.md` and `docs/IMPLEMENTATION.md` are excluded from the site. Link them from GitHub, not as nav pages.
- Archify HTML under `docs/architecture/` is committed. Candidates under `.archify/` are not. Regenerate with `--repo-root` and `--quality showcase` when the runtime, rollout flow, or Approve sequence changes.

## Style

Imports stay at the top of the file, in gofmt groups: standard library, third-party, then this module. No inline imports.

Wrap errors with context: `fmt.Errorf("index CompositionRollout: %w", err)`. Check the error immediately.

New Go files use the Apache-2.0 header in `hack/boilerplate.go.txt`.

Tests in `internal/rollout` are table-style or direct `Transition` cases, call `t.Parallel()`, and use `t.Fatalf` with the got value. Do not add a Kubernetes client to those tests.

After API field changes, run `make generate manifests sync-chart-crds`. `make test` runs `hack/chart_crds_test.sh`, which fails when the Helm chart CRDs drift from `config/crd/bases`.
