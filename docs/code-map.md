# Code map

How the Go packages fit together. Behaviour and invariants stay in [AGENTS.md](https://github.com/kanzifucius/xr-rollout-controller/blob/main/AGENTS.md). Design notes that are not on this site: [IMPLEMENTATION.md](https://github.com/kanzifucius/xr-rollout-controller/blob/main/docs/IMPLEMENTATION.md), [xr-rollout-controller-plan.md](https://github.com/kanzifucius/xr-rollout-controller/blob/main/docs/xr-rollout-controller-plan.md).

## Two cluster-scoped CRDs

| CRD | Short name | Owner package |
|-----|------------|---------------|
| `CompositionRollout` | `xrollout` | `internal/compositionrollout` |
| `PromotionPipeline` | — | `internal/promotion` |

`CompositionRollout` rolls a revision onto Manual XRs on one cluster (canary → soak → environment gate → waves). `PromotionPipeline` only appends a revision-bound `Start` on the next cluster after the previous one has completed that revision. It does not patch XRs.

## Layout

```
cmd/manager/                 manager binary (--mode, --environment, --promoter)
cmd/xr-rollout/              CLI and terminal UI
api/v1alpha1/                CRD types and generated deepcopy

internal/compositionrollout/ CompositionRollout reconciler, watches, indexes, SSA XR patch,
                             hub RemoteReconciler (patches spoke compositionRevisionRef)
internal/rollout/            pure state machine: Transition, canary, health, waves, triggers
internal/promotion/          PromotionPipeline reconciler, catalogue, fleet, SSA Start writer
internal/promotion/hop/      pure hop decision (DecideHop / DecideHopPolicy) and trigger acks
internal/clusters/           kubeconfig Secret provider for remote and hub modes
internal/xp/                 unstructured XR accessors
internal/metrics/            Prometheus metrics (no per-XR labels)
internal/notify/             webhook POST helpers
internal/triggerssa/         shared server-side apply for trigger map entries
internal/cli/                CLI library used by cmd/xr-rollout
internal/sim/                deterministic simulation (DST) of Reconcile (`make sim`)

charts/xr-rollout-controller/  Helm chart (CRDs + admission policy)
config/                        kubebuilder CRD, RBAC, samples, kustomize installer
verification/                  TLA+ model + TLC configs (`make verify`)
```

## Dependency direction

```
cmd/manager
  ├── compositionrollout  (local + hub placement)
  ├── promotion           (when --promoter, remote, or hub)
  ├── clusters            (kubeconfig Secrets for remote/hub)
  ├── notify
  └── metrics

compositionrollout ──► rollout, xp, notify, metrics, triggerssa
promotion          ──► promotion/hop, metrics, triggerssa
promotion/hop      ──► rollout, api   (no Kubernetes clients)
clusters           ──► (controller-runtime / multicluster only)
```

`promotion/hop` stays free of clients so hop gates stay table-testable. `internal/rollout` is the same idea for per-composition phase changes.

`compositionrollout` does not import `promotion` or `clusters`. Hub mode takes a `ClusterSource` interface implemented by the kubeconfig provider, so there is no import cycle.

## Where to change what

| Change | Package |
|--------|---------|
| Phase transitions, canary membership, soak health, wave sizing, trigger consume/ack on a rollout | `internal/rollout` |
| List fleet, SSA `compositionRevisionRef`, watches, status write, notifications | `internal/compositionrollout` |
| Whether the next cluster should receive `Start` (approval, soak, fleet %, dry-run chain) | `internal/promotion/hop` |
| Walk the pipeline, discover rollouts, append `Start`, write pipeline status | `internal/promotion` |
| Engage spoke clients from kubeconfig Secrets | `internal/clusters` |
| Flags and which controllers start for `local` / `remote` / `hub` | `cmd/manager` |

## Modes (short)

- **local** — reconcile `CompositionRollout` on this cluster.
- **remote** — promoter only on the management install; each spoke runs its own local controller.
- **hub** — `CompositionRollout` and status live here; this process patches spoke XR revision refs. The promoter still only appends `Start`.

Details: [Local](getting-started/local.md), [Remote](getting-started/remote.md), [Hub](getting-started/hub.md), [Promotion](promotion.md).
