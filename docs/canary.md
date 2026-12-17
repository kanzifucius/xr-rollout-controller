# Canary, soak, and waves

Each composition on a `CompositionRollout` runs its own state machine.

```text
Idle → Canarying → Soaking → AwaitingApproval or Promoting → Completed → Idle
                 ↘ Paused ← Soaking / Promoting
                   Resume returns to the phase that paused
                   Abort → Aborted → Idle (no rollback)
```

`autoStart: true` (the default) enters `Canarying` when a newer revision appears. `onNewRevision: Restart` drops an in-flight target and starts again on the newest revision. `Queue` finishes the current rollout first. With OwnerTree ordering, a cycle only starts once no governed composition has published a revision for `spec.settleWindow` (default 30s; `0` disables). The controller writes the selection and pinned target revisions to status before it patches any XR; if that write fails, it patches nothing and retries.

## Managed-set ordering

`spec.ordering` is `OwnerTree` (default) or `Flat`.

| Ordering | Unit of work |
|----------|--------------|
| `OwnerTree` | A **root** Manual XR whose `ownerReferences` do not point at another Manual XR in this `CompositionRollout`'s managed set. Canary `Count` / `Percent`, wave `batchSize`, and soak `maxUnhealthy` count **roots** (across the whole object, or per `spec.ownerTree.groupOrder` entry — see below). Selecting a root patches that XR and its dependent Manual XRs (each to its own composition's target revision), parent first. One soak timer covers the canary set of root-trees. Progress is recorded on `status.ownerTree` (`cycle`, `summary`, `groups`, `roots`, `canary.selected`, `wave.selected`) and mirrored onto `status.rollouts[]` with `role: Root` / `Dependent`. OwnerRefs outside this managed set are ignored, so those XRs are roots. Dependent-only compositions do not run their own canary or soak; they move when a parent root-tree is upgraded. |
| `Flat` | Individual XRs; each composition keeps its own independent canary, soak, and waves (legacy behaviour). |

### API-group order (`spec.ownerTree.groupOrder`)

Under `OwnerTree`, an optional `spec.ownerTree.groupOrder` list upgrades roots by XR API group, one group at a time through a **full** cycle (canary → soak → waves) before the next group starts:

```yaml
ordering: OwnerTree
ownerTree:
  groupOrder:
    - name: x.bob.platform.org
    - name: y.bob.platform.org
      match: Exact   # default; DNSSubtree also allowed
```

`Count` / `Percent` and wave `batchSize` apply to **pending roots whose root XR API group matches the active entry**. Selecting a root still expands and patches its **full** child tree, including dependents whose API group is listed later. Entries with no pending roots are skipped. Groups not listed run afterwards, each as its own phase, in stable name order. An empty `groupOrder` keeps one forest-wide cycle. Flat ignores this field.

### Reading `status.ownerTree`

| Field | Meaning |
|-------|---------|
| `phase` | Returns to `Idle` after a cycle |
| `cycle` | `id`, `startedAt`, `completedAt`, `outcome` (`Succeeded`, `Aborted`, `Superseded`, empty while running), `stage` (`Canary`, `Soak`, `AwaitingApproval`, `Wave n/m`, `Paused`, `Done`) and `currentGroup`. It persists after the phase returns to `Idle` until the next Start, and drives the `Succeeded` and `Ready` conditions. |
| `summary` | `roots` (`total`, `updated`, `canary`, `inWave`, `pending`, `unhealthy`) and `members` (`total`, `updated`, `healthy`, `unmanaged`), plus `rootsProgress` / `healthyProgress` strings for the printcolumns |
| `groups[]` | One entry per `groupOrder` phase: `name`, `state` (`Pending`, `Active`, `Done`), `roots` as `updated/total` |
| `roots[]` | Up to 50 roots, active and unhealthy first; `rootsTruncated` is true when more exist. Each has `id` (`kind`, `namespace`, `name`, `uid`), `composition`, `rootReason` (`NoOwner`, `OwnerNotManaged` with `ownerKind` / `ownerName` of the first owner, or `CycleBroken`), `stage` (`Canary`, `Wave`, `Pending`, `Updated`), `tree` (`members` at all depths, `depth` with root = 0), `members` (`total`, `updated`, `healthy`, and `compositions[]` splitting those counts per composition: `composition`, `total`, `updated`, `healthy`) and up to 3 `unhealthy` samples with the Ready/Synced reason |
| `canary.selected` | Frozen canary roots for this cycle |
| `wave.selected` | Roots in the current wave |

Per-XR lists are not kept in status. The coordinator derives pending work from the live XRs, so it resumes correctly after a restart. `status.rollouts[]` keeps `sourceRevision` and `targetRevision` after the rollout returns to `Idle`. `kubectl get xrollout` shows phase, stage, the last cycle's outcome, roots (`updated/total`), healthy members and age. `-o wide` adds dry-run, cluster, cycle id, started and completed times, the canary / in-wave / pending / unhealthy root counts, and the `Paused` and `AwaitingApproval` condition status.

When Idle and caught up, canary/wave are omitted; compositions with no Manual XRs are omitted from `rollouts[]`.

## Canary selection

`spec.canary.strategy` is one of:

| Strategy | Behaviour |
|----------|-----------|
| `LabelSelector` | The candidates that match [`canary.labelSelector`](#labelselector-strategy) are the canary set. An empty match pauses with `CanarySetEmpty`. |
| `Count` | A fixed number of candidates (XRs when `Flat`, roots when `OwnerTree`). |
| `Percent` | A percentage of the candidate set, rounded up, minimum 1. |

`Count` and `Percent` order candidates by a hash of the XR UID, with namespace and name as the tie-break, so the same XRs are chosen across restarts. `preferredNamespaces` draws from those namespaces first, in list order, and is ignored for `LabelSelector`. Those two strategies do not read `canary.labelSelector`.

Under `Flat`, the chosen set is stored in `status.rollouts[].canary.selected` when canarying starts and is not recomputed for that rollout. Under `OwnerTree`, frozen roots are stored in `status.ownerTree.canary.selected` (and mirrored onto compositions that own those roots). A canary that leaves the live managed Manual set (deleted, flipped to Automatic, or outside `xrSelector`) is dropped from that list. If the set becomes empty while canarying, soaking, awaiting approval, or promoting, the rollout pauses with `CanarySetEmpty`.

## LabelSelector strategy

`canary.labelSelector` is used only when `canary.strategy` is `LabelSelector`. It is the same standard selector as [`xrSelector.labelSelector`](crd.md#which-xrs-a-composition-governs): `matchLabels` and `matchExpressions` are ANDed, and the operators are `In`, `NotIn`, `Exists`, and `DoesNotExist`.

The governed XRs that match become the canary set. `preferredNamespaces` is ignored. Leaving `labelSelector` unset, or setting an empty selector, matches every governed XR. A selector that matches nobody pauses the rollout with `CanarySetEmpty`.

```yaml
canary:
  strategy: LabelSelector
  labelSelector:
    matchExpressions:
      - key: rollout.example.org/canary
        operator: In
        values: ["true"]
```

A manifest that sets both the XR selector and this canary selector is in [Managed XRs and canary together](crd.md#fleet-and-canary-together).

Canaries are patched with server-side apply, field manager `xr-rollout-controller`, changing only `spec.crossplane.compositionRevisionRef.name`. The apply is forced, so the controller takes ownership of that field from any other manager, including Crossplane. It never forces any other field.

A dry run records those patches in `status.rollouts[].dryRun.wouldUpdate` and does not apply them. See [Dry run](dry-run.md).

## Soak

`spec.soak.duration` (default `30m`) is how long every canary must hold `Ready=True` and `Synced=True`. Health means the conditions are currently `True` and their `lastTransitionTime` is at or before the soak start, so a flip to `False` during the window fails that XR even if it recovers. Under `OwnerTree`, each canary root is healthy only when every Manual member of its tree is Ready and Synced and stable.

`maxUnhealthy` (default `0`) is how many unhealthy canaries (roots under `OwnerTree`) are tolerated. `stabilisationTimeout` (default `30m`) bounds how long the controller waits for canaries to become healthy the first time. Exceeding either pauses the rollout. Already-updated XRs stay on the new revision.

## Waves

After the gate, the remainder moves in waves. `waves.batchSize` is an integer or a percentage string such as `"10%"` of remaining candidates (XRs or roots). `maxConcurrentUpdates` (default 20) caps in-flight patches. `waveSoak` (default `5m`) is the health hold between waves, with its own `maxUnhealthy` (default `0`).

A failed wave pauses with `WaveUnhealthy`. The last wave must also pass its full health hold. `wave.total` is an estimate: if pending XRs leave the managed set, the controller finishes once the remaining XRs are on target and healthy. It records the actual wave count on completion.

If every XR is a canary (including a set of one), the canary soak and promotion gate still apply. The controller rechecks health after the gate and finishes without starting an empty wave. A live rollout enters `Completed`, then `Idle`. A dry run counts simulated updates and goes straight to `Idle`, recording only `dryRun.completedAt`.

## Pause

While `Paused`, the controller writes no further revision refs for that composition. `spec.suspend: true` pauses everything with reason `Suspended` and ignores triggers until it is cleared.

A failure that is local to one composition (canary or wave health, a bad XR patch, or list/discover of that Composition and its XR type) pauses **that** composition only. Other compositions on the same `CompositionRollout` keep going, and status is still written. Within a canary or wave batch the controller patches every XR it can, then pauses with `PatchFailed` / `CredentialDenied` naming the failures. `CompositionUnavailable` is set when the controller cannot list revisions, resolve the XR GVK, watch, or list XRs for that composition (or when listing Compositions for `apiGroups`, or CompositionRollouts for overlap, fails). That reason clears on the next reconcile that succeeds for that composition — no `Resume` required. `CredentialDenied` still needs `Resume`. Overlap and `spec.suspend` still pause every composition on the object.

There is no automatic rollback. [Triggers](triggers.md) covers Resume and Abort. The diagram of this path is [Rollout flow](architecture/workflow.md).
