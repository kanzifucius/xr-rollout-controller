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

Replace `1.2.3` with the chart version (the git tag with the leading `v` removed). The chart installs the CompositionRollout and PromotionPipeline CRDs, the controller Deployment, RBAC, a metrics Service, and the example ValidatingAdmissionPolicy.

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
| `forceOwnership` | `false` | Force server-side apply ownership of the revision ref |
| `metricsAggregateOnly` | `false` | Drop per-composition Prometheus labels |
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

The chart templates the CompositionRollout and PromotionPipeline CRDs, so this install and a later `helm upgrade` apply both. `helm uninstall` leaves the CRDs in place. A cluster that already has those CRDs from a chart that only shipped them under `crds/` (they were not part of the release) needs one upgrade with `--take-ownership` so Helm can adopt them.

## Release manifests

Each GitHub Release also attaches `install.yaml` and `compositionrollouts.crd.yaml`. `install.yaml` includes the CRDs, RBAC, and the controller Deployment pinned to the release image. It does not set `--environment` (the binary default is `dev`) and it does not include the ValidatingAdmissionPolicy. Use the Helm chart when you need the environment flag and the policy.

`install.yaml` is built from `config/`. In that tree, `aggregationRule` on the XR ClusterRole is nested under `metadata`, which the API server rejects. The Helm chart places `aggregationRule` at the top level. Prefer the chart until that manifest is corrected.

```bash
gh release download v1.2.3 --repo kanzifucius/xr-rollout-controller --pattern install.yaml
kubectl apply -f install.yaml
```

Cutting a tag publishes the image, the chart, the GitHub Release, and a docs version together. See [Releases](releases.md).
