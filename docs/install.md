# Install

Install the public chart, then set `mode`. `local` is the default and does not use the alpha multi-cluster library. `remote` and `hub` do: [sigs.k8s.io/multicluster-runtime](https://github.com/kubernetes-sigs/multicluster-runtime) v0.20.4-alpha.7 is not a GA API. Pick the mode in [Local mode](getting-started/local.md), [Remote mode](getting-started/remote.md), or [Hub mode](getting-started/hub.md) before you rely on this command.

Releases publish a multi-arch controller image and a Helm chart to GHCR. Both packages are public: pull and install them without a registry login or an image pull secret.

Chart `--version` is SemVer **without** a leading `v`. Image tags **keep** `v`. A pre-release chart keeps the suffix, for example `1.2.3-rc.1`.

```bash
helm install xr-rollout-controller \
  oci://ghcr.io/kanzifucius/charts/xr-rollout-controller \
  --version 1.2.3 \
  --namespace xr-rollout-controller-system \
  --create-namespace \
  --set mode=local \
  --set environment=dev
```

Replace `1.2.3` with the chart version (the git tag with the leading `v` removed). The chart installs the CompositionRollout CRD, the controller Deployment, RBAC, a metrics Service, and the example ValidatingAdmissionPolicy.

## Image

Images are built for `linux/amd64` and `linux/arm64`.

| Tag | Published when |
|-----|----------------|
| `vX.Y.Z` | A stable semver tag is pushed, including optional `+build` metadata. The image is that tag only. |
| `vX.Y.Z-<pre>` | A pre-release tag such as `v1.2.3-rc.1` or `v1.2.3-alpha.1` is pushed. The image is that tag only. `latest` is left unchanged. |
| `<short-sha>` | A commit is pushed to `main` (7-character SHA) |
| `latest` | A commit is pushed to `main` |

```bash
docker pull ghcr.io/kanzifucius/xr-rollout-controller:latest
```

The image reference inside a published chart is `ghcr.io/kanzifucius/xr-rollout-controller:vX.Y.Z`.

Private forks still need a token with `read:packages` and an image pull secret. Pass it with `--set imagePullSecrets[0].name=ghcr`.

## Chart values

| Value | Default | Purpose |
|-------|---------|---------|
| `image.repository` | `ghcr.io/kanzifucius/xr-rollout-controller` | Controller image repository |
| `image.tag` | chart `appVersion` | Image tag. Release charts set `appVersion` to the git tag, for example `v1.2.3` |
| `environment` | `dev` | Passed as `--environment`. This is the promotion key in local mode and on each remote spoke. Hub reads `xp.kanzifucius.io/environment` on the kubeconfig Secret instead. |
| `mode` | `local` | `local` (default), `remote`, or `hub`. Remote and hub are alpha. |
| `metricsAggregateOnly` | `false` | [Aggregate rollout metrics by cluster](#prometheus-metrics) |
| `resources` | 10m/64Mi request, 500m/128Mi limit | Container resources |
| `metrics.service.enabled` | `true` | Metrics Service on port 8443 |
| `metrics.serviceMonitor.enabled` | `false` | Prometheus Operator ServiceMonitor |
| `admissionPolicy.enabled` | `true` | Example ValidatingAdmissionPolicy |

```bash
helm upgrade --install xr-rollout-controller \
  oci://ghcr.io/kanzifucius/charts/xr-rollout-controller \
  --version 1.2.3 \
  --namespace xr-rollout-controller-system \
  --set environment=prod
```

Approve and Resume triggers are rejected unless the caller is in the group `xp.kanzifucius.io:release-managers`. Set `admissionPolicy.enabled=false` to skip that policy.

XR access is aggregated from ClusterRoles labelled `xp.kanzifucius.io/aggregate-to-rollout-controller=true`. The chart binds that aggregate ClusterRole to the controller ServiceAccount. `aggregationRule` is a top-level field on the ClusterRole.

## Upgrading the CRD

Helm installs CRDs from `crds/` on the first install and does not upgrade them. **Before upgrading the controller**, download `compositionrollouts.crd.yaml` from the matching GitHub Release and apply it on each cluster that stores `CompositionRollout` objects:

```bash
kubectl apply --server-side -f compositionrollouts.crd.yaml
```

The new schema retains `status.retiredTriggers`. An older schema can discard this field when a composition leaves the governed set, so previously acknowledged triggers could run again if that composition returns.

## Prometheus metrics

By default, rollout gauges report each composition separately. `xr_rollout_phase` is `1` for its current phase and `0` for the others. No metric identifies individual XRs.

Set `metricsAggregateOnly=true` (`--metrics-aggregate-only`) to combine all rollouts and compositions in each cluster. The labels become `rollout="_all"` and `composition="_all"`. In hub mode the rollout label keeps the logical cluster prefix, for example `rollout="acc/_all"`.

- `xr_rollout_xrs` totals the fleet for each `state` (`managed`, `updated`, `healthy` or `unmanaged`). `xr_rollout_canary_unhealthy` totals unhealthy canary XRs.
- `xr_rollout_phase` counts compositions in each phase. To alert when any composition is paused, use `xr_rollout_phase{phase="Paused"} > 0` in either mode.
- `xr_rollout_promotion_hops` counts hops with the same pipeline, source, destination, action and reason. Only `composition` becomes `_all` for promotion metrics.

When the controller observes a removed target, a changed hop or a deleted object, its old values no longer contribute to gauges. Counters keep their cumulative values until the process restarts.

## Controller logs

The controller writes one structured Info line per meaningful transition: rollout started, canary selected, canary shrunk (members left the fleet), soak started, promotion started, each wave started, pause, abort, complete, and other phase changes. Every line carries `rollout`, `composition`, `cluster`, and `environment`, plus fleet counts such as `totalXRs`, `pendingXRs` / `upgradeCandidates`, `canaryXRs`, `updatedXRs`, `healthyXRs`, `unmanagedXRs`, and the target revision. At debug verbosity (`-v=1`) each reconcile also logs the XR GVK and listed/managed/unmanaged counts.

Per-XR revision patches are Debug only (`V(1)`). Raise verbosity with the usual controller-runtime zap flags, for example `--zap-log-level=debug`, when you need each patch.

Kubernetes Events on the CompositionRollout object remain the short human summary (`RolloutStarted`, `WaveStarted`, and so on). Use the pod logs when you want counts and revision detail in one place.

## Release manifests

Each GitHub Release also attaches `install.yaml` and `compositionrollouts.crd.yaml`. `install.yaml` includes the CRDs, RBAC, and the controller Deployment pinned to the release image. It does not set `--environment` (the binary default is `dev`) and it does not include the ValidatingAdmissionPolicy. Use the Helm chart when you need the environment flag and the policy.

`install.yaml` is built from `config/`. Prefer the Helm chart when you need `--environment` or the ValidatingAdmissionPolicy.

```bash
gh release download v1.2.3 --repo kanzifucius/xr-rollout-controller --pattern install.yaml
kubectl apply -f install.yaml
```

Cutting a tag publishes the image, the chart, the GitHub Release, and a docs version together. See [Releases](releases.md).
