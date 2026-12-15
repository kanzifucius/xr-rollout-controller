# Notifications

`spec.notifications` is an optional list of webhook endpoints on a `CompositionRollout`. The controller that owns status sends one JSON POST per matching event. Local mode owns status on this cluster. Hub mode owns status on the management cluster and still sends the POST from there. Remote mode does not send from the management cluster: each spoke runs local mode and sends for its own object.

A failed or timed-out call is recorded on `status.notificationMisses` and is not retried. The rollout continues. A miss does not pause the rollout, and it does not change which XRs have moved.

## Which events are sent

| `stages` | What is sent |
|----------|----------------|
| Empty or omitted | Every phase change: `Idle`, `Canarying`, `Soaking`, `AwaitingApproval`, `Promoting`, `Paused`, `Completed`, `Aborted`. |
| Phase names | Only a change into those phases. |
| `Wave` | Wave progress. `status.rollouts[].wave.current` increased. |
| `Trigger` | A trigger was acknowledged. |

`Wave` and `Trigger` are opt-in. An empty list does not include them. To receive every phase change and wave progress, list every phase and `Wave`.

One endpoint receives one POST per matching event. Calls in one reconcile are sent one after another. A reconcile that changes phase and acknowledges a trigger sends two POSTs when the endpoint lists both. The next reconcile does not send those events again: the phase, wave, and acknowledgement are already on status.

A dry run still sends when the simulated phase or wave changes. It does not write `compositionRevisionRef`.

## Payload

`Content-Type` is `application/json`. The deadline is 10 seconds. A redirect is a miss and is not followed. There is no HMAC and no mTLS.

| Field | Meaning |
|-------|---------|
| `rollout` | `CompositionRollout` name |
| `composition` | Composition name |
| `targetRevision` | `name` and `revision` of the CompositionRevision being rolled out |
| `previousPhase` | Phase before this reconcile. Empty when the composition is first observed. |
| `phase` | Phase after this reconcile |
| `pauseReason` | `reason` and `message` while paused. Omitted otherwise. |
| `cluster` | `spec.cluster`. Empty in local mode. |
| `environment` | Promotion environment. `--environment` in local mode. The kubeconfig annotation `xp.kanzifucius.io/environment` in hub mode. Empty when that Secret could not be read. |
| `changeNumber` | Ticket for this cycle, copied from the `Start` that opened it. Omitted when empty, which means no ticket. Present on every event for that cycle. |
| `metadata` | String map copied from that `Start`. Omitted when the `Start` set none. Present on every event for that cycle. |
| `canary` | Counts: `selected`, `healthy`, `unhealthy` |
| `wave` | `current` and `total` |
| `stage` | The event: the new phase, `Wave`, or `Trigger` |
| `trigger` | Present only when `stage` is `Trigger`: `action`, `revision`, `actor`, `outcome` |

```json
{
  "rollout": "team-payments",
  "composition": "platformdb.example.org",
  "targetRevision": {"name": "platformdb.example.org-9f8a2c1", "revision": 4},
  "previousPhase": "Soaking",
  "phase": "Paused",
  "pauseReason": {"reason": "CanaryUnhealthy", "message": "canary failed"},
  "cluster": "",
  "environment": "dev",
  "changeNumber": "CHG0012345",
  "metadata": {"env": "dev", "service": "payments"},
  "canary": {"selected": 1, "healthy": 0, "unhealthy": 1},
  "wave": {"current": 0, "total": 0},
  "stage": "Paused"
}
```

## Authentication

Each entry has its own auth. The Secret is read in the controller namespace, which is the release namespace. `secretRef.namespace` defaults to that namespace. A different namespace is a miss, and the Secret is not read.

| `auth.type` | Secret data | Request |
|-------------|-------------|---------|
| Omitted or `None` | No Secret | No credential header |
| `Bearer` | Key `token` | `Authorization: Bearer <token>` |
| `Header` | Each key is a header name | That header, with the value unchanged |
| `Basic` | Keys `username` and `password` | HTTP basic auth |

The URL is `http` or `https`, without user info. Put the credential in the Secret, not in the URL.

The chart grants `get` on Secrets in the release namespace for `local` and `hub`. `install.yaml` includes the same Role.

## Example

```yaml
apiVersion: xp.kanzifucius.io/v1alpha1
kind: CompositionRollout
metadata:
  name: team-payments
spec:
  compositions:
    - name: platformdb.example.org
  canary:
    strategy: Percent
    percent: 5
  soak:
    duration: 30m
  promotion:
    defaultPolicy: ManualApproval
  waves:
    batchSize: "10%"
  notifications:
    - url: https://hooks.example.com/rollout
      auth:
        type: Bearer
        secretRef:
          name: rollout-hook
    - url: https://waves.example.com/progress
      stages: [Wave, Trigger]
      auth:
        type: Header
        secretRef:
          name: rollout-headers
```

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: rollout-hook
  namespace: xr-rollout-controller-system
type: Opaque
stringData:
  token: replace-me
---
apiVersion: v1
kind: Secret
metadata:
  name: rollout-headers
  namespace: xr-rollout-controller-system
type: Opaque
stringData:
  X-Team: payments
  X-Env: dev
```

The first endpoint receives every phase change. The second receives wave progress and acknowledged triggers. Neither call pauses the rollout when it fails.

## Status

`status.notificationMisses` has one entry per URL, composition, and stage:

| Field | Meaning |
|-------|---------|
| `url` | Endpoint that failed |
| `composition` | Composition the event belongs to |
| `stage` | Phase name, `Wave`, or `Trigger` |
| `message` | Why the call failed. The Secret value is not included. |
| `recordedAt` | When the miss was recorded |

A later success for that same URL, composition, and stage removes the entry. The rollout phase is unchanged by the miss.
