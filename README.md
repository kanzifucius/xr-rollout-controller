# xr-rollout-controller

[![Tests](https://github.com/kanzifucius/xr-rollout-controller/actions/workflows/test.yml/badge.svg)](https://github.com/kanzifucius/xr-rollout-controller/actions/workflows/test.yml)
[![Lint](https://github.com/kanzifucius/xr-rollout-controller/actions/workflows/lint.yml/badge.svg)](https://github.com/kanzifucius/xr-rollout-controller/actions/workflows/lint.yml)
[![Verify](https://github.com/kanzifucius/xr-rollout-controller/actions/workflows/verify.yml/badge.svg)](https://github.com/kanzifucius/xr-rollout-controller/actions/workflows/verify.yml)
[![Docs](https://img.shields.io/badge/docs-GitHub%20Pages-blue)](https://kanzifucius.github.io/xr-rollout-controller/)
[![GitHub release](https://img.shields.io/github/v/release/kanzifucius/xr-rollout-controller?sort=semver)](https://github.com/kanzifucius/xr-rollout-controller/releases)
[![Go version](https://img.shields.io/github/go-mod/go-version/kanzifucius/xr-rollout-controller)](https://github.com/kanzifucius/xr-rollout-controller/blob/main/go.mod)
[![Licence](https://img.shields.io/badge/licence-Apache%202.0-blue.svg)](https://www.apache.org/licenses/LICENSE-2.0)

Kubebuilder controller that safely rolls out Crossplane **CompositionRevision** upgrades to composite resources (XRs) with canaries, soak-based health checks, per-environment promotion gates, and batched waves.

**Target:** Crossplane v2 only (no claims; XRs may be namespaced). Governs XRs with `compositionUpdatePolicy: Manual` by writing `spec.crossplane.compositionRevisionRef`.

**Documentation:** [https://kanzifucius.github.io/xr-rollout-controller/](https://kanzifucius.github.io/xr-rollout-controller/) (Material for MkDocs + mike; the docs workflow publishes the `gh-pages` tree to GitHub Pages).

## Modes

`--mode` chooses where `CompositionRollout` lives. The default is `local`.

| Mode | Pick it when | What this install does |
|------|----------------|------------------------|
| `local` | The controller and the composite resources (XRs) are on one cluster. Also the install on each spoke for `remote`. | Rolls XRs on this cluster. |
| `remote` | Each cluster should roll its own XRs, and one place should open the next cluster. | Appends `Start` only. Each spoke runs `local`. |
| `hub` | You want `CompositionRollout` objects on the management cluster, and no controller on the spokes. | Keeps the objects and status here, and patches `compositionRevisionRef` on spoke XRs. A rollout can name its own kubeconfig Secret. `spec.cluster` stays the promotion key. Hub mode only. |

Walkthroughs: [local](docs/getting-started/local.md), [remote](docs/getting-started/remote.md), [hub](docs/getting-started/hub.md).

`remote` and `hub` use [sigs.k8s.io/multicluster-runtime](https://github.com/kubernetes-sigs/multicluster-runtime) v0.20.4-alpha.7. That module is not a GA multi-cluster API, so engagement, kubeconfig Secrets, and the hub layout can change. `local` does not use it.

For `remote` and `hub`, the kubeconfig Secret needs a static token or a client certificate. A kubeconfig that uses `exec` (kubelogin, Azure CLI, Entra ID) will not work: the controller image cannot run that command.

Design: [docs/xr-rollout-controller-plan.md](docs/xr-rollout-controller-plan.md)  
Implementation phases: [docs/IMPLEMENTATION.md](docs/IMPLEMENTATION.md)

## Quick start

```bash
# requires Go 1.23+
make generate manifests
make test   # unit tests (envtest skipped if binaries absent)
make verify # TLA+ / TLC formal checks (needs Java 17+)
make sim SEED_COUNT=15  # deterministic simulation (DST)
make docker-build IMG=xr-rollout-controller:dev
make deploy IMG=xr-rollout-controller:dev
```

Controller flags (set on the Deployment):

| Flag | Default | Purpose |
|------|---------|---------|
| `--mode` | `local` | `local`, `remote`, or `hub`. See [Modes](#modes). |
| `--environment` | `dev` | Selects `spec.promotion.environments[name]` (or defaultPolicy). Used in `local`. |
| `--metrics-aggregate-only` | `false` | [Aggregate rollout metrics by cluster](docs/install.md#prometheus-metrics) |

## Install

Releases publish a multi-arch controller image and a Helm chart to GHCR. The image and chart are public, so pull and install them without a registry login or an image pull secret.

```bash
helm install xr-rollout-controller \
  oci://ghcr.io/kanzifucius/charts/xr-rollout-controller \
  --version 1.2.3 \
  --namespace xr-rollout-controller-system \
  --create-namespace \
  --set environment=dev
```

Replace `1.2.3` with the chart version. That is the git tag with the leading `v` removed. The chart installs the CompositionRollout CRD, the controller Deployment, RBAC, a metrics Service, and the example ValidatingAdmissionPolicy.

| Value | Default | Purpose |
|-------|---------|---------|
| `image.repository` | `ghcr.io/kanzifucius/xr-rollout-controller` | Controller image repository |
| `image.tag` | chart `appVersion` | Image tag. Release charts set `appVersion` to the git tag, for example `v1.2.3` |
| `environment` | `dev` | Passed as `--environment` |
| `mode` | `local` | `local`, `remote`, or `hub` |
| `resources` | 10m/64Mi request, 500m/128Mi limit | Container resources |
| `metrics.service.enabled` | `true` | Metrics Service on port 8443 |
| `metrics.serviceMonitor.enabled` | `false` | Prometheus Operator ServiceMonitor. Requires the metrics Service |
| `admissionPolicy.enabled` | `true` | Example ValidatingAdmissionPolicy |

The image reference inside a published chart is `ghcr.io/kanzifucius/xr-rollout-controller:vX.Y.Z`.

```bash
helm upgrade --install xr-rollout-controller \
  oci://ghcr.io/kanzifucius/charts/xr-rollout-controller \
  --version 1.2.3 \
  --namespace xr-rollout-controller-system \
  --set environment=prod
```

Approve and Resume triggers are rejected unless the caller is in the group `xp.kanzifucius.io:release-managers`. Set `admissionPolicy.enabled=false` to skip that policy.

XR access is aggregated from ClusterRoles labelled `xp.kanzifucius.io/aggregate-to-rollout-controller=true`. The chart binds that aggregate ClusterRole to the controller ServiceAccount. `aggregationRule` is a top-level field on the ClusterRole.

Helm installs CRDs from `crds/` on the first install and does not upgrade them. [Apply the matching `compositionrollouts.crd.yaml` release asset](docs/install.md#upgrading-the-crd) before upgrading the controller so that trigger acknowledgements survive composition withdrawal.

### Container image

Images are built for `linux/amd64` and `linux/arm64` from the repository Dockerfile.

| Tag | Published when |
|-----|----------------|
| `vX.Y.Z` | A stable semver tag is pushed, including optional `+build` metadata. The image is that tag only. |
| `vX.Y.Z-<pre>` | A pre-release tag such as `v1.2.3-rc.1` or `v1.2.3-alpha.1` is pushed. The image is that tag only. `latest` is left unchanged. |
| `<short-sha>` | A commit is pushed to `main` (7-character SHA) |
| `latest` | A commit is pushed to `main` |

```bash
docker pull ghcr.io/kanzifucius/xr-rollout-controller:latest
```

### Release manifests

Each GitHub Release also attaches `install.yaml` (from `make build-installer`), `compositionrollouts.crd.yaml`, and the `xr-rollout` binaries. `install.yaml` includes the CRDs, RBAC, and the controller Deployment pinned to the release image. It does not set `--environment` (the binary default is `dev`) and it does not include the ValidatingAdmissionPolicy. Use the Helm chart to set the environment and install the policy.

`install.yaml` is built from `config/`. Prefer the Helm chart when you need `--environment` or the ValidatingAdmissionPolicy.

Release assets are public with the repository. Download one and apply it:

```bash
gh release download v1.2.3 --repo kanzifucius/xr-rollout-controller --pattern install.yaml
kubectl apply -f install.yaml
```

## CLI

[`xr-rollout`](docs/cli.md) lists rollouts on the current kube context and appends triggers. With no subcommand it opens the terminal UI. Install the same binary as `kubectl-xr_rollout` to run `kubectl xr rollout`.

## CRD

Cluster-scoped `CompositionRollout` (`xrollout`). Sample: `config/samples/rollouts_v1alpha1_compositionrollout.yaml`.

Manual control is via `spec.triggers` (`Start` / `Approve` / `Resume` / `Abort`), revision-bound and acknowledged in status. A `Start` may set `changeNumber` and `metadata`. An empty change number means no ticket.

## RBAC

- Manager role: CompositionRollouts, Composition(Revision)s (read), Events.
- XR access: aggregate ClusterRole — label per-group roles with `xp.kanzifucius.io/aggregate-to-rollout-controller=true` (see `config/rbac/xr_aggregate_role.yaml`).
- Example admission policy: `config/policy/approval-vap.yaml`.

## Development layout

```
api/v1alpha1/                  CompositionRollout + PromotionPipeline types
cmd/manager/                   controller manager
cmd/xr-rollout/                xr-rollout CLI and terminal UI
internal/compositionrollout/   CompositionRollout reconciler, watches, indexes, hub remote
internal/rollout/              pure state machine, canary, health, waves, triggers
internal/promotion/            PromotionPipeline reconciler and Start writer
internal/promotion/hop/        pure hop decision helpers
internal/clusters/             kubeconfig Secret provider (remote / hub)
internal/xp/                   unstructured Crossplane XR helpers
internal/metrics/              Prometheus metrics
charts/                        Helm chart
config/                        CRD, RBAC, samples, admission policy
docs/                          published site (MkDocs) plus design notes
verification/                  TLA+ model of the rollout state machine (TLC)
internal/sim/                  deterministic simulation (DST) of Reconcile
AGENTS.md                      guidelines for coding agents
```

Package roles and dependency direction: [docs/code-map.md](docs/code-map.md).

Formal verification of the rollout lifecycle (invariants, liveness, `make verify`) and DST (`make sim`): [verification/README.md](verification/README.md).

## Support and contributing

- [Contributing](CONTRIBUTING.md) — build, test (`make test`), lint, verify (`make verify`), run, and pull requests.
- [Code of conduct](CODE_OF_CONDUCT.md)
- [Security](SECURITY.md) — report a vulnerability privately.
- [Bug and feature issues](https://github.com/kanzifucius/xr-rollout-controller/issues/new/choose)
- Documentation: [MkDocs site](https://kanzifucius.github.io/xr-rollout-controller/). Agent guidelines: [AGENTS.md](AGENTS.md).

## Licence

[Apache-2.0](LICENSE). Copyright 2026 kanzifucius.
