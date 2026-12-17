# CompositionRollout

`CompositionRollout` is a cluster-scoped custom resource (`xp.kanzifucius.io/v1alpha1`). The short name is `xrollout`. One object covers a team's compositions. Each composition has its own revision stream and its own phase.

In hub mode set `spec.cluster`. Leave `kubeconfigSecretRef` unset to use a Secret of that same name, or set `kubeconfigSecretRef.name` when this rollout needs its own Secret. Both are hub only. The sample below is a local-mode object: `spec.cluster` is empty.

XRs are in scope when `spec.crossplane.compositionRef.name` matches a governed composition and `compositionUpdatePolicy` is `Manual`. An optional `xrSelector` narrows that set by namespace or labels. Governed compositions come from `spec.compositions`, from `spec.apiGroups` discovery, or both. At least one of those lists must be set.

## Spec

| Field | Role |
|-------|------|
| `compositions` | Composition names to govern. Optional when `apiGroups` is set. Optional [`xrSelector`](#which-xrs-a-composition-governs) narrows the managed XRs. |
| `apiGroups` | XR API groups used to discover Compositions by `compositeTypeRef`. See [API groups](#api-groups). |
| `cluster` | Logical cluster and the promotion key. Required in hub mode. Empty in local mode. |
| `kubeconfigSecretRef` | Hub mode only. Secret that holds the kubeconfig. `name` is required when the ref is set. `namespace` defaults to the controller namespace. Unset means the Secret name is `cluster`. |
| `suspend` | Pauses every in-flight rollout and ignores new revisions until cleared. |
| `dryRun` | When `true`, simulate the rollout and do not write XRs. Default `false`. See [Dry run](dry-run.md). |
| `autoStart` | Start a rollout when a newer revision appears. Default `true`. |
| `settleWindow` | OwnerTree only. A new cycle waits until no governed composition has published a CompositionRevision for this long (default `30s`, `0` disables), so compositions that publish seconds apart are rolled out in one cycle. |
| `onNewRevision` | `Restart` (default) abandons the current target for a newer revision. `Queue` finishes the current rollout first. |
| `ordering` | `OwnerTree` (default) selects canary and wave **roots** across the whole object from `ownerReferences` within this managed set (`status.ownerTree` with `cycle`, `summary`, `groups` and `roots`). `Flat` selects individual XRs per composition. See [Managed-set ordering](canary.md#managed-set-ordering). |
| `ownerTree` | OwnerTree-only options. `groupOrder` upgrades XR API groups one full cycle at a time. See [API-group order](canary.md#api-group-order-specownertreegrouporder). Ignored when `ordering` is `Flat`. |
| `canary` | How the first subset is chosen. See [Canary, soak, and waves](canary.md). |
| `soak` | How long canaries must stay healthy. |
| `promotion` | Per-environment policy after soak. See [Environment gate](environment.md). |
| `waves` | Batch size, concurrency, and the pause between waves. |
| `triggers` | Manual `Start`, `Approve`, `Resume`, and `Abort`. See [Triggers](triggers.md). |
| `notifications` | Webhook URLs, stage filter, and per-URL auth. An empty stage list is every phase change. A miss does not pause the rollout. See [Notifications](notifications.md). |

The controller does not write `compositionUpdatePolicy`, `compositionRef`, labels, or any schema field on the XR. Pinning XRs to Manual is done by the XR author or by the XRD's `defaultCompositionUpdatePolicy`.

## Label selectors

`compositions[].xrSelector.labelSelector` and `canary.labelSelector` are both a standard Kubernetes label selector. `matchLabels` and `matchExpressions` are ANDed. Each `matchLabels` entry is an `In` match on that single value. `matchExpressions[].operator` is `In`, `NotIn`, `Exists`, or `DoesNotExist`. `In` and `NotIn` take a non-empty `values` list. `Exists` and `DoesNotExist` take an empty one.

### API groups

`apiGroups` discovers Compositions whose `spec.compositeTypeRef.apiVersion` group matches. Each match is governed like an explicit composition entry, with its own revision stream and `status.rollouts[]` entry. Explicit `compositions` win when the same name appears in both places.

| Field | Role |
|-------|------|
| `name` | XR API group, for example `bob.platform.com`. |
| `match` | `Exact` (default) or `DNSSubtree`. |
| `xrSelector` | Optional narrow applied to every Composition expanded from this entry. |

`Exact` matches only that group. `DNSSubtree` also matches DNS children such as `star.bob.platform.com` under `bob.platform.com`, and the apex itself. It does not match `notbob.platform.com`.

```yaml
apiGroups:
  - name: bob.platform.com
    match: DNSSubtree
```

`status.governedCompositions` lists the expanded Composition names. `status.discoveredAPIGroups` lists the XR API groups that matched. Label one aggregate ClusterRole per discovered group so the controller can list and patch those XR types.

### Which XRs a composition governs

`xrSelector` is optional and sits on top of the composition ref. A Manual XR is in that composition's fleet only when:

- `spec.crossplane.compositionRef.name` equals a governed composition name
- `compositionUpdatePolicy` is `Manual`
- `xrSelector.namespaces`, when set, includes the XR's namespace
- `xrSelector.labelSelector`, when set, matches the XR's labels

`namespaces` is the other optional narrow. Names in the list are alternatives. The label selector is applied as well, and both have to match. Omit `xrSelector`, or omit one of its fields, and that narrow is not applied. A cluster-scoped XR has an empty namespace, so a `namespaces` list leaves it out.

```yaml
compositions:
  - name: platformdb.example.org
    xrSelector:
      namespaces: [payments-prod]
      labelSelector:
        matchLabels:
          team: payments
        matchExpressions:
          - key: rollout.example.org/skip
            operator: DoesNotExist
```

That keeps Manual `platformdb.example.org` XRs in `payments-prod` with `team=payments` and without `rollout.example.org/skip`.

### Fleet and canary together

`canary.labelSelector` does not change the managed set. It chooses the canary set, and only when `canary.strategy` is `LabelSelector`. The strategy is documented in [LabelSelector strategy](canary.md#labelselector-strategy).

```yaml
apiVersion: xp.kanzifucius.io/v1alpha1
kind: CompositionRollout
metadata:
  name: team-payments
spec:
  compositions:
    - name: platformdb.example.org
      xrSelector:
        namespaces: [payments-dev, payments-prod]
        labelSelector:
          matchLabels:
            team: payments
          matchExpressions:
            - key: env
              operator: In
              values: [dev, prod]
  canary:
    strategy: LabelSelector
    labelSelector:
      matchLabels:
        rollout.example.org/canary: "true"
  soak:
    duration: 30m
  promotion:
    defaultPolicy: ManualApproval
  waves:
    batchSize: "10%"
```

The fleet is Manual `platformdb.example.org` XRs in `payments-dev` or `payments-prod`, with `team=payments` and `env` of `dev` or `prod`. The canary set is those XRs that also have `rollout.example.org/canary=true`. If none do, the rollout pauses with `CanarySetEmpty`.

## Sample

```yaml
apiVersion: xp.kanzifucius.io/v1alpha1
kind: CompositionRollout
metadata:
  name: team-payments
spec:
  compositions:
    - name: platformdb.example.org
    - name: platformcache.example.org
      xrSelector:
        namespaces: [payments-dev, payments-prod]
  autoStart: true
  onNewRevision: Restart
  canary:
    strategy: Percent
    percent: 5
    preferredNamespaces: [payments-dev]
  soak:
    duration: 1h
    maxUnhealthy: 0
    stabilisationTimeout: 30m
  promotion:
    defaultPolicy: ManualApproval
    environments:
      dev: AutoPromote
      test: AutoPromote
      acceptance: ManualApproval
      prod: ManualApproval
  waves:
    batchSize: "10%"
    maxConcurrentUpdates: 25
    waveSoak: 10m
```

The repository sample is [`config/samples/rollouts_v1alpha1_compositionrollout.yaml`](https://github.com/kanzifucius/xr-rollout-controller/blob/main/config/samples/rollouts_v1alpha1_compositionrollout.yaml).

## Status

Top-level conditions aggregate the currently governed compositions: `Progressing`, `AwaitingApproval`, `Paused`, and `Succeeded`.

When a successful discovery or spec change removes a composition, the controller drops its rollout and notification misses, even if no targets remain. A failed discovery keeps the previous set. Only consumed triggers survive withdrawal, under `status.retiredTriggers[composition]`. If that composition returns, the controller moves its acknowledgements back into the new rollout without replaying the actions or sending duplicate `Trigger` notifications. [Upgrade the CRD](install.md#upgrading-the-crd) before upgrading the controller.

`status.rollouts[]` is one entry per composition:

| Field | Role |
|-------|------|
| `phase` | `Idle`, `Canarying`, `Soaking`, `AwaitingApproval`, `Promoting`, `Paused`, `Completed`, `Aborted` |
| `targetRevision` | CompositionRevision name and `spec.revision` number being rolled out |
| `totalXRs`, `updatedXRs`, `healthyXRs`, `unmanagedXRs` | Fleet accounting. Unmanaged includes Automatic XRs. |
| `canary.selected` | Frozen canary members (`namespace` / `name`) |
| `wave` | Current wave, total waves, and when the wave soak ends |
| `pauseReason` | Machine-readable reason while `Paused` (for example `CanaryUnhealthy`, `PatchFailed`, `CompositionUnavailable`). One composition's pause does not stop the others. |
| `acknowledgedTriggers` | Triggers already consumed, so each entry acts once |
| `changeNumber` | Ticket copied from the `Start` that opened this cycle. Empty means no ticket. The next cycle replaces it. |
| `metadata` | String map copied from that `Start`. The next cycle replaces it. |
| `dryRun` | Simulation report: `active`, `promotion`, `wouldUpdate`, `completedAt`. Empty on a real rollout. |

`status.notificationMisses` records a webhook that failed or timed out. One entry per URL, composition, and stage. The controller does not retry it and does not pause the rollout. A later success for that same key removes the entry. See [Notifications](notifications.md).

`kubectl get compositionrollouts` prints Phase, Stage, Outcome, Roots, Healthy and Age. `kubectl get compositionrollouts -o wide` adds Dry-run, Cluster, Cycle, Started, Completed, Canary, In-wave, Pending, Unhealthy, Paused and Awaiting-approval.

Two `CompositionRollout` objects must not claim the same composition. The example admission policy rejects the overlap, and the controller still pauses both if admission is bypassed. In hub mode two objects may share `spec.cluster` when their compositions differ and each names its own kubeconfig.
