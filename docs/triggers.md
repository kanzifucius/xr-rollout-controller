# Triggers

`spec.triggers` is the manual control surface. The controller never deletes or edits spec (GitOps would fight that). It records consumption on `status.rollouts[].acknowledgedTriggers`. A trigger already acknowledged for the same composition, action, and revision is a no-op.

Each entry names the composition, the action, an optional revision, and an optional `actor` string for audit. An omitted `Start` revision is stored as an empty string. That empty string is the map key for latest.

`Start` may also set `changeNumber` and `metadata`. `changeNumber` is a ticket. An empty value means the cycle has no ticket. `metadata` is a map of strings. `Approve`, `Resume`, and `Abort` do not use either field.

The controller copies both onto `status.rollouts[]` for the cycle that `Start` opens, and onto every webhook for that cycle. A `Start` acknowledged as `Stale` does not change them. The next cycle replaces them. A cycle opened by `autoStart`, or by `onNewRevision: Restart`, clears them, so that cycle has no ticket.

The same `CompositionRollout` stays. A new cycle appends one `Start`. The list key is still composition, action, and revision. The CLI and the promoter already append that `Start`.

| Action | When it applies | Revision |
|--------|-----------------|----------|
| `Start` | Phase is `Idle`. Begins canarying the latest revision, or the named revision when it is that latest revision. | Optional. An explicit name must be the latest revision. |
| `Approve` | Phase is `AwaitingApproval`. Enters `Promoting`. | Required, and must equal the target revision. |
| `Resume` | Phase is `Paused`. Returns to the phase stored in `phaseBeforePause` (or `Canarying` if that is empty) and clears the pause reason. | Required, and must equal the target revision. |
| `Abort` | Phase is `AwaitingApproval` or `Paused`. Moves to `Aborted`, then `Idle`. | Required, and must equal the target revision. |

A promoter may append `Start` for one revision. The controller still only acknowledges that entry. A `Stale` acknowledgement is not retried for that revision.

Cross-cluster `Approve` and `Skip` are triggers on the `PromotionPipeline`, not on this object. The spoke controller does not consume them. See [Promotion across clusters](promotion.md#optional-hop-rules).

A trigger that does not match the phase or revision is acknowledged with outcome `Stale` and does not change the phase. `autoStart` will not immediately start a rollout for a revision that was aborted. A later `Start` can run that revision again from `Canarying`.

If the target CompositionRevision disappears, the controller pauses with `TargetRevisionGone` before writing any more revision refs. An `Approve` or `Resume` that would continue that rollout is acknowledged as `Stale`. A matching `Abort` still works in `AwaitingApproval` or `Paused`.

Abort does not revert XRs. Canaries already on the new revision stay there. The rest stay on the old one until a later rollout moves them.

```yaml
spec:
  triggers:
    - composition: platformdb.example.org
      action: Start
      revision: platformdb.example.org-9f8a2c1
      actor: ricardo@example.org
      changeNumber: CHG0012345
      metadata:
        service: payments
        environment: dev
    - composition: platformdb.example.org
      action: Approve
      revision: platformdb.example.org-9f8a2c1
      actor: ricardo@example.org
```

Append the `Start` with `xr-rollout start team-payments --composition platformdb.example.org --revision platformdb.example.org-9f8a2c1 --change-number CHG0012345 --metadata service=payments --metadata environment=dev`. Append the `Approve` with `xr-rollout approve team-payments --composition platformdb.example.org --revision platformdb.example.org-9f8a2c1`. Each command is a server-side apply of one trigger, field manager `xr-rollout-cli`. See [xr-rollout CLI](cli.md). A client-side apply of the whole `CompositionRollout` takes ownership of the trigger list, including a promoter `Start`.

## Admission

The chart's ValidatingAdmissionPolicy allows `Start` and `Abort` for any caller who can update the object. `Approve` and `Resume` require the group `xp.kanzifucius.io:release-managers`. Approve, Resume, and Abort must set `revision`.

Disable the policy with `--set admissionPolicy.enabled=false` only when another control covers that group.

The message order for a successful Approve is [Approve sequence](architecture/sequence.md).

An acknowledged trigger can also POST a webhook when an endpoint lists the `Trigger` stage. See [Notifications](notifications.md).
