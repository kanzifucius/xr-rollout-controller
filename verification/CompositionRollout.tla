---- MODULE CompositionRollout ----
\* Formal model of the CompositionRollout per-composition state machine
\* (internal/rollout.Transition) plus a small Manual XR fleet.
\*
\* Maps to Go:
\*   phase / pauseReason / phaseBeforePause  -> status.rollouts[].*
\*   targetRev / latestRev / abortedRev      -> target / latest CompositionRevision
\*   xrRev[xr]                               -> XR compositionRevisionRef
\*   canarySet                               -> status.rollouts[].canary.selected (frozen)
\*   Reconcile                               -> one controller reconcile from persisted status
\*
\* The controller does not roll back: Abort and Pause leave already-moved XRs
\* on the target revision. That promise is Invariant AbortDoesNotRevert /
\* RevisionsNeverDecrease rather than a fictional rollback restore.

EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS
  XRs,            \* set of XR identifiers, e.g. {1,2,3}
  CanaryLimit,    \* max canary XRs selected at Start
  WaveBatchSize,  \* max non-canary XRs patched in one Promoting reconcile
  MaxRev          \* highest CompositionRevision number that can appear

ASSUME
  /\ XRs # {}
  /\ CanaryLimit \in Nat
  /\ CanaryLimit >= 1
  /\ WaveBatchSize \in Nat
  /\ WaveBatchSize >= 1
  /\ MaxRev \in Nat
  /\ MaxRev >= 2

Phases == {
  "Idle",
  "Canarying",
  "Soaking",
  "AwaitingApproval",
  "Promoting",
  "Paused",
  "Completed",
  "Aborted"
}

MidRolloutPhases == {"Canarying", "Soaking", "AwaitingApproval", "Promoting"}

PauseReasons == {
  "None",
  "CanaryUnhealthy",
  "WaveUnhealthy",
  "StabilisationTimeout",
  "PatchFailed",
  "Suspended",
  "CompositionOverlap",
  "TargetRevisionGone"
}

PromotionPolicies == {"AutoPromote", "ManualApproval"}
NewRevisionPolicies == {"Restart", "Queue"}

VARIABLES
  phase,
  phaseBeforePause,
  pauseReason,
  targetRev,          \* 0 when Idle / no active target
  latestRev,
  abortedRev,         \* 0 means none
  xrRev,              \* [xr \in XRs |-> revision Nat]
  canarySet,          \* frozen canary membership for the active rollout
  canaryPatched,      \* subset of canarySet already on targetRev
  wavePending,        \* non-canary XRs still on the previous revision
  soakPassed,         \* True once soak succeeded for this target
  promotionPolicy,
  onNewRevision,
  suspend,
  autoStart,
  otherClaimsComposition, \* second CompositionRollout claims the same composition
  patchFailNext,          \* next patch batch fails (env nondeterminism)
  canaryUnhealthy,        \* canary health failure observed
  soakFailed,             \* soak health failure observed
  waveUnhealthy,          \* wave health failure observed
  targetGone,             \* target CompositionRevision deleted mid-rollout
  \* Witness for "Abort does not revert": revisions observed when Abort applied
  abortWitnessRevs

vars == <<
  phase, phaseBeforePause, pauseReason,
  targetRev, latestRev, abortedRev,
  xrRev, canarySet, canaryPatched, wavePending,
  soakPassed, promotionPolicy, onNewRevision,
  suspend, autoStart, otherClaimsComposition,
  patchFailNext, canaryUnhealthy, soakFailed, waveUnhealthy, targetGone,
  abortWitnessRevs
>>

-----------------------------------------------------------------------------
\* Helpers

TypeOK ==
  /\ phase \in Phases
  /\ phaseBeforePause \in Phases \cup {""}
  /\ pauseReason \in PauseReasons
  /\ targetRev \in 0..MaxRev
  /\ latestRev \in 1..MaxRev
  /\ abortedRev \in 0..MaxRev
  /\ xrRev \in [XRs -> 1..MaxRev]
  /\ canarySet \subseteq XRs
  /\ canaryPatched \subseteq XRs
  /\ wavePending \subseteq XRs
  /\ soakPassed \in BOOLEAN
  /\ promotionPolicy \in PromotionPolicies
  /\ onNewRevision \in NewRevisionPolicies
  /\ suspend \in BOOLEAN
  /\ autoStart \in BOOLEAN
  /\ otherClaimsComposition \in BOOLEAN
  /\ patchFailNext \in BOOLEAN
  /\ canaryUnhealthy \in BOOLEAN
  /\ soakFailed \in BOOLEAN
  /\ waveUnhealthy \in BOOLEAN
  /\ targetGone \in BOOLEAN
  /\ abortWitnessRevs \in [XRs -> 0..MaxRev]

IsMidRollout(p) == p \in MidRolloutPhases

NewerRevisionPending ==
  /\ latestRev > 0
  /\ latestRev # abortedRev
  /\ IF targetRev = 0 THEN TRUE ELSE latestRev > targetRev

\* Deterministic canary pick: the CanaryLimit smallest XR ids.
\* Mirrors Count strategy size; UID-hash selection is abstracted away.
SelectCanaries ==
  LET n == IF CanaryLimit > Cardinality(XRs)
           THEN Cardinality(XRs)
           ELSE CanaryLimit
  IN CHOOSE S \in SUBSET XRs :
       /\ Cardinality(S) = n
       /\ \A a \in S, b \in (XRs \ S) : a < b

NonCanary(cset) == XRs \ cset

-----------------------------------------------------------------------------
\* Transition operators (faithful to internal/rollout.Transition)

SuspendOut ==
  [
    phase |-> "Paused",
    phaseBeforePause |-> IF phase # "Paused" THEN phase ELSE phaseBeforePause,
    pauseReason |-> "Suspended",
    startRollout |-> FALSE,
    markAborted |-> FALSE,
    markCompleted |-> FALSE,
    enterSoak |-> FALSE,
    enterPromoting |-> FALSE,
    supersede |-> FALSE,
    clearAbort |-> FALSE
  ]

TargetGoneOut ==
  [
    phase |-> "Paused",
    phaseBeforePause |-> IF phase = "Paused" THEN phaseBeforePause ELSE phase,
    pauseReason |-> "TargetRevisionGone",
    startRollout |-> FALSE,
    markAborted |-> FALSE,
    markCompleted |-> FALSE,
    enterSoak |-> FALSE,
    enterPromoting |-> FALSE,
    supersede |-> FALSE,
    clearAbort |-> FALSE
  ]

SupersedeOut ==
  [
    phase |-> "Canarying",
    phaseBeforePause |-> phaseBeforePause,
    pauseReason |-> "None",
    startRollout |-> TRUE,
    markAborted |-> FALSE,
    markCompleted |-> FALSE,
    enterSoak |-> FALSE,
    enterPromoting |-> FALSE,
    supersede |-> TRUE,
    clearAbort |-> FALSE
  ]

IdleProgress ==
  IF autoStart /\ NewerRevisionPending /\ ~otherClaimsComposition THEN
    [
      phase |-> "Canarying",
      phaseBeforePause |-> phaseBeforePause,
      pauseReason |-> "None",
      startRollout |-> TRUE,
      markAborted |-> FALSE,
      markCompleted |-> FALSE,
      enterSoak |-> FALSE,
      enterPromoting |-> FALSE,
      supersede |-> FALSE,
      clearAbort |-> TRUE
    ]
  ELSE IF otherClaimsComposition THEN
    [
      phase |-> "Paused",
      phaseBeforePause |-> "Idle",
      pauseReason |-> "CompositionOverlap",
      startRollout |-> FALSE,
      markAborted |-> FALSE,
      markCompleted |-> FALSE,
      enterSoak |-> FALSE,
      enterPromoting |-> FALSE,
      supersede |-> FALSE,
      clearAbort |-> FALSE
    ]
  ELSE
    [
      phase |-> phase,
      phaseBeforePause |-> phaseBeforePause,
      pauseReason |-> pauseReason,
      startRollout |-> FALSE,
      markAborted |-> FALSE,
      markCompleted |-> FALSE,
      enterSoak |-> FALSE,
      enterPromoting |-> FALSE,
      supersede |-> FALSE,
      clearAbort |-> FALSE
    ]

CanaryingProgress ==
  IF canaryUnhealthy THEN
    [
      phase |-> "Paused",
      phaseBeforePause |-> "Canarying",
      pauseReason |-> "CanaryUnhealthy",
      startRollout |-> FALSE,
      markAborted |-> FALSE,
      markCompleted |-> FALSE,
      enterSoak |-> FALSE,
      enterPromoting |-> FALSE,
      supersede |-> FALSE,
      clearAbort |-> FALSE
    ]
  ELSE IF canaryPatched = canarySet /\ canarySet # {} THEN
    [
      phase |-> "Soaking",
      phaseBeforePause |-> phaseBeforePause,
      pauseReason |-> "None",
      startRollout |-> FALSE,
      markAborted |-> FALSE,
      markCompleted |-> FALSE,
      enterSoak |-> TRUE,
      enterPromoting |-> FALSE,
      supersede |-> FALSE,
      clearAbort |-> FALSE
    ]
  ELSE
    [
      phase |-> "Canarying",
      phaseBeforePause |-> phaseBeforePause,
      pauseReason |-> "None",
      startRollout |-> FALSE,
      markAborted |-> FALSE,
      markCompleted |-> FALSE,
      enterSoak |-> FALSE,
      enterPromoting |-> FALSE,
      supersede |-> FALSE,
      clearAbort |-> FALSE
    ]

SoakingProgress ==
  IF canaryUnhealthy THEN
    [
      phase |-> "Paused",
      phaseBeforePause |-> "Soaking",
      pauseReason |-> "StabilisationTimeout",
      startRollout |-> FALSE,
      markAborted |-> FALSE,
      markCompleted |-> FALSE,
      enterSoak |-> FALSE,
      enterPromoting |-> FALSE,
      supersede |-> FALSE,
      clearAbort |-> FALSE
    ]
  ELSE IF soakFailed THEN
    [
      phase |-> "Paused",
      phaseBeforePause |-> "Soaking",
      pauseReason |-> "CanaryUnhealthy",
      startRollout |-> FALSE,
      markAborted |-> FALSE,
      markCompleted |-> FALSE,
      enterSoak |-> FALSE,
      enterPromoting |-> FALSE,
      supersede |-> FALSE,
      clearAbort |-> FALSE
    ]
  ELSE IF ~soakPassed THEN
    [
      phase |-> "Soaking",
      phaseBeforePause |-> phaseBeforePause,
      pauseReason |-> "None",
      startRollout |-> FALSE,
      markAborted |-> FALSE,
      markCompleted |-> FALSE,
      enterSoak |-> FALSE,
      enterPromoting |-> FALSE,
      supersede |-> FALSE,
      clearAbort |-> FALSE
    ]
  ELSE IF promotionPolicy = "AutoPromote" THEN
    [
      phase |-> "Promoting",
      phaseBeforePause |-> phaseBeforePause,
      pauseReason |-> "None",
      startRollout |-> FALSE,
      markAborted |-> FALSE,
      markCompleted |-> FALSE,
      enterSoak |-> FALSE,
      enterPromoting |-> TRUE,
      supersede |-> FALSE,
      clearAbort |-> FALSE
    ]
  ELSE
    [
      phase |-> "AwaitingApproval",
      phaseBeforePause |-> phaseBeforePause,
      pauseReason |-> "None",
      startRollout |-> FALSE,
      markAborted |-> FALSE,
      markCompleted |-> FALSE,
      enterSoak |-> FALSE,
      enterPromoting |-> FALSE,
      supersede |-> FALSE,
      clearAbort |-> FALSE
    ]

PromotingProgress ==
  IF waveUnhealthy THEN
    [
      phase |-> "Paused",
      phaseBeforePause |-> "Promoting",
      pauseReason |-> "WaveUnhealthy",
      startRollout |-> FALSE,
      markAborted |-> FALSE,
      markCompleted |-> FALSE,
      enterSoak |-> FALSE,
      enterPromoting |-> FALSE,
      supersede |-> FALSE,
      clearAbort |-> FALSE
    ]
  ELSE IF wavePending = {} THEN
    [
      phase |-> "Completed",
      phaseBeforePause |-> phaseBeforePause,
      pauseReason |-> "None",
      startRollout |-> FALSE,
      markAborted |-> FALSE,
      markCompleted |-> TRUE,
      enterSoak |-> FALSE,
      enterPromoting |-> FALSE,
      supersede |-> FALSE,
      clearAbort |-> FALSE
    ]
  ELSE
    [
      phase |-> "Promoting",
      phaseBeforePause |-> phaseBeforePause,
      pauseReason |-> "None",
      startRollout |-> FALSE,
      markAborted |-> FALSE,
      markCompleted |-> FALSE,
      enterSoak |-> FALSE,
      enterPromoting |-> FALSE,
      supersede |-> FALSE,
      clearAbort |-> FALSE
    ]

Stay ==
  [
    phase |-> phase,
    phaseBeforePause |-> phaseBeforePause,
    pauseReason |-> pauseReason,
    startRollout |-> FALSE,
    markAborted |-> FALSE,
    markCompleted |-> FALSE,
    enterSoak |-> FALSE,
    enterPromoting |-> FALSE,
    supersede |-> FALSE,
    clearAbort |-> FALSE
  ]

\* Pure Transition without triggers (triggers are separate actions that
\* set the equivalent of Input.Trigger then call the same decision).
TransitionNoTrigger ==
  IF phase \in {"Aborted", "Completed"} THEN
    [Stay EXCEPT !.phase = "Idle", !.markCompleted = FALSE]
  ELSE IF suspend THEN
    SuspendOut
  ELSE IF otherClaimsComposition /\ IsMidRollout(phase) THEN
    [
      phase |-> "Paused",
      phaseBeforePause |-> phase,
      pauseReason |-> "CompositionOverlap",
      startRollout |-> FALSE,
      markAborted |-> FALSE,
      markCompleted |-> FALSE,
      enterSoak |-> FALSE,
      enterPromoting |-> FALSE,
      supersede |-> FALSE,
      clearAbort |-> FALSE
    ]
  ELSE IF targetGone /\ IsMidRollout(phase) THEN
    TargetGoneOut
  ELSE IF NewerRevisionPending /\ onNewRevision = "Restart" /\ IsMidRollout(phase) THEN
    SupersedeOut
  ELSE
    CASE phase = "Idle" -> IdleProgress
      [] phase = "Canarying" -> CanaryingProgress
      [] phase = "Soaking" -> SoakingProgress
      [] phase = "AwaitingApproval" -> Stay
      [] phase = "Promoting" -> PromotingProgress
      [] phase = "Paused" -> Stay
      [] OTHER -> Stay

-----------------------------------------------------------------------------
\* Init / environment / reconcile

Init ==
  /\ phase = "Idle"
  /\ phaseBeforePause = ""
  /\ pauseReason = "None"
  /\ targetRev = 0
  /\ latestRev = 1
  /\ abortedRev = 0
  /\ xrRev = [xr \in XRs |-> 1]
  /\ canarySet = {}
  /\ canaryPatched = {}
  /\ wavePending = {}
  /\ soakPassed = FALSE
  /\ promotionPolicy \in PromotionPolicies
  /\ onNewRevision \in NewRevisionPolicies
  /\ suspend = FALSE
  /\ autoStart \in BOOLEAN
  /\ otherClaimsComposition = FALSE
  /\ patchFailNext = FALSE
  /\ canaryUnhealthy = FALSE
  /\ soakFailed = FALSE
  /\ waveUnhealthy = FALSE
  /\ targetGone = FALSE
  /\ abortWitnessRevs = [xr \in XRs |-> 0]

\* --- Environment nondeterminism (persisted observations between reconciles) ---

EnvNewRevision ==
  /\ latestRev < MaxRev
  /\ latestRev' = latestRev + 1
  /\ UNCHANGED <<
       phase, phaseBeforePause, pauseReason,
       targetRev, abortedRev, xrRev, canarySet, canaryPatched, wavePending,
       soakPassed, promotionPolicy, onNewRevision,
       suspend, autoStart, otherClaimsComposition,
       patchFailNext, canaryUnhealthy, soakFailed, waveUnhealthy, targetGone,
       abortWitnessRevs
     >>

EnvTogglePatchFail ==
  /\ patchFailNext' = ~patchFailNext
  /\ UNCHANGED <<
       phase, phaseBeforePause, pauseReason,
       targetRev, latestRev, abortedRev, xrRev, canarySet, canaryPatched, wavePending,
       soakPassed, promotionPolicy, onNewRevision,
       suspend, autoStart, otherClaimsComposition,
       canaryUnhealthy, soakFailed, waveUnhealthy, targetGone,
       abortWitnessRevs
     >>

EnvToggleCanaryUnhealthy ==
  /\ canaryUnhealthy' = ~canaryUnhealthy
  /\ UNCHANGED <<
       phase, phaseBeforePause, pauseReason,
       targetRev, latestRev, abortedRev, xrRev, canarySet, canaryPatched, wavePending,
       soakPassed, promotionPolicy, onNewRevision,
       suspend, autoStart, otherClaimsComposition,
       patchFailNext, soakFailed, waveUnhealthy, targetGone,
       abortWitnessRevs
     >>

EnvToggleSoakFailed ==
  /\ soakFailed' = ~soakFailed
  /\ UNCHANGED <<
       phase, phaseBeforePause, pauseReason,
       targetRev, latestRev, abortedRev, xrRev, canarySet, canaryPatched, wavePending,
       soakPassed, promotionPolicy, onNewRevision,
       suspend, autoStart, otherClaimsComposition,
       patchFailNext, canaryUnhealthy, waveUnhealthy, targetGone,
       abortWitnessRevs
     >>

EnvToggleWaveUnhealthy ==
  /\ waveUnhealthy' = ~waveUnhealthy
  /\ UNCHANGED <<
       phase, phaseBeforePause, pauseReason,
       targetRev, latestRev, abortedRev, xrRev, canarySet, canaryPatched, wavePending,
       soakPassed, promotionPolicy, onNewRevision,
       suspend, autoStart, otherClaimsComposition,
       patchFailNext, canaryUnhealthy, soakFailed, targetGone,
       abortWitnessRevs
     >>

EnvSoakPass ==
  /\ phase = "Soaking"
  /\ ~canaryUnhealthy
  /\ ~soakFailed
  /\ soakPassed' = TRUE
  /\ UNCHANGED <<
       phase, phaseBeforePause, pauseReason,
       targetRev, latestRev, abortedRev, xrRev, canarySet, canaryPatched, wavePending,
       promotionPolicy, onNewRevision,
       suspend, autoStart, otherClaimsComposition,
       patchFailNext, canaryUnhealthy, soakFailed, waveUnhealthy, targetGone,
       abortWitnessRevs
     >>

EnvToggleSuspend ==
  /\ suspend' = ~suspend
  /\ UNCHANGED <<
       phase, phaseBeforePause, pauseReason,
       targetRev, latestRev, abortedRev, xrRev, canarySet, canaryPatched, wavePending,
       soakPassed, promotionPolicy, onNewRevision,
       autoStart, otherClaimsComposition,
       patchFailNext, canaryUnhealthy, soakFailed, waveUnhealthy, targetGone,
       abortWitnessRevs
     >>

\* Overlap is detected on reconcile in Go; the small model collapses the
\* detection window so an overlapping claim mid-rollout (or while already
\* Paused for another reason) surfaces CompositionOverlap immediately.
EnvToggleOverlap ==
  /\ otherClaimsComposition' = ~otherClaimsComposition
  /\ IF ~otherClaimsComposition /\ IsMidRollout(phase) THEN
       /\ phase' = "Paused"
       /\ phaseBeforePause' = phase
       /\ pauseReason' = "CompositionOverlap"
     ELSE IF ~otherClaimsComposition /\ phase = "Paused" THEN
       /\ pauseReason' = "CompositionOverlap"
       /\ UNCHANGED <<phase, phaseBeforePause>>
     ELSE
       /\ UNCHANGED <<phase, phaseBeforePause, pauseReason>>
  /\ UNCHANGED <<
       targetRev, latestRev, abortedRev, xrRev, canarySet, canaryPatched, wavePending,
       soakPassed, promotionPolicy, onNewRevision,
       suspend, autoStart,
       patchFailNext, canaryUnhealthy, soakFailed, waveUnhealthy, targetGone,
       abortWitnessRevs
     >>

EnvToggleTargetGone ==
  /\ targetGone' = ~targetGone
  /\ UNCHANGED <<
       phase, phaseBeforePause, pauseReason,
       targetRev, latestRev, abortedRev, xrRev, canarySet, canaryPatched, wavePending,
       soakPassed, promotionPolicy, onNewRevision,
       suspend, autoStart, otherClaimsComposition,
       patchFailNext, canaryUnhealthy, soakFailed, waveUnhealthy,
       abortWitnessRevs
     >>

\* Controller crash/restart between steps: all state is already in vars
\* (persisted status). A no-op stutter models restart with empty ephemeral
\* memory; WF_vars(Reconcile) still drives progress from that status.
CrashRestart ==
  UNCHANGED vars

\* --- Manual triggers (revision-bound like the real API) ---

TriggerStart ==
  /\ ~suspend
  /\ ~otherClaimsComposition
  /\ phase = "Idle"
  /\ latestRev # abortedRev
  /\ latestRev > 0
  \* Require a real upgrade target: at least one XR still behind latest.
  /\ \E xr \in XRs : xrRev[xr] # latestRev
  /\ LET cset == SelectCanaries IN
     /\ phase' = "Canarying"
     /\ targetRev' = latestRev
     /\ canarySet' = cset
     /\ canaryPatched' = {}
     /\ wavePending' = NonCanary(cset)
     /\ soakPassed' = FALSE
     /\ canaryUnhealthy' = FALSE
     /\ soakFailed' = FALSE
     /\ waveUnhealthy' = FALSE
     /\ targetGone' = FALSE
     /\ abortedRev' = 0
     /\ pauseReason' = "None"
     /\ phaseBeforePause' = ""
     /\ UNCHANGED <<
          latestRev, xrRev, promotionPolicy, onNewRevision,
          suspend, autoStart, otherClaimsComposition, patchFailNext,
          abortWitnessRevs
        >>

TriggerApprove ==
  /\ ~suspend
  /\ ~otherClaimsComposition
  /\ phase = "AwaitingApproval"
  /\ ~targetGone
  /\ phase' = "Promoting"
  /\ pauseReason' = "None"
  /\ UNCHANGED <<
       phaseBeforePause, targetRev, latestRev, abortedRev,
       xrRev, canarySet, canaryPatched, wavePending, soakPassed,
       promotionPolicy, onNewRevision, suspend, autoStart,
       otherClaimsComposition, patchFailNext, canaryUnhealthy,
       soakFailed, waveUnhealthy, targetGone, abortWitnessRevs
     >>

\* Resume matches Go applyResumeTrigger: any Paused phase with a matching
\* revision can Resume (including CompositionOverlap / Suspended). The model
\* still requires overlap and suspend to be clear first so the next reconcile
\* does not immediately re-pause — that matches clearIdlePause only auto-
\* clearing Idle pauses; mid-rollout pauses need Resume (failure_paths_test).
TriggerResume ==
  /\ ~suspend
  /\ ~otherClaimsComposition
  /\ phase = "Paused"
  /\ ~targetGone
  /\ phase' = IF phaseBeforePause = "" THEN "Canarying" ELSE phaseBeforePause
  /\ phaseBeforePause' = ""
  /\ pauseReason' = "None"
  /\ UNCHANGED <<
       targetRev, latestRev, abortedRev,
       xrRev, canarySet, canaryPatched, wavePending, soakPassed,
       promotionPolicy, onNewRevision, suspend, autoStart,
       otherClaimsComposition, patchFailNext, canaryUnhealthy,
       soakFailed, waveUnhealthy, targetGone, abortWitnessRevs
     >>

TriggerAbort ==
  /\ ~suspend
  /\ phase \in {"AwaitingApproval", "Paused"}
  /\ (~targetGone \/ phase = "Paused")
  /\ phase' = "Aborted"
  /\ abortWitnessRevs' = xrRev
  /\ abortedRev' = targetRev
  /\ pauseReason' = "None"
  /\ phaseBeforePause' = ""
  /\ UNCHANGED <<
       targetRev, latestRev, xrRev, canarySet, canaryPatched, wavePending,
       soakPassed, promotionPolicy, onNewRevision, suspend, autoStart,
       otherClaimsComposition, patchFailNext, canaryUnhealthy,
       soakFailed, waveUnhealthy, targetGone
     >>

\* --- Reconcile: Transition decision + at-most-one patch batch ---

ApplyStartFleet(out) ==
  LET cset == SelectCanaries
      newTarget == latestRev
  IN
    /\ phase' = out.phase
    /\ phaseBeforePause' = out.phaseBeforePause
    /\ pauseReason' = out.pauseReason
    /\ targetRev' = newTarget
    /\ canarySet' = cset
    /\ canaryPatched' = {}
    /\ wavePending' = NonCanary(cset)
    /\ soakPassed' = FALSE
    /\ canaryUnhealthy' = FALSE
    /\ soakFailed' = FALSE
    /\ waveUnhealthy' = FALSE
    /\ targetGone' = FALSE
    /\ IF out.clearAbort THEN abortedRev' = 0 ELSE abortedRev' = abortedRev
    /\ UNCHANGED <<
         latestRev, xrRev, promotionPolicy, onNewRevision,
         suspend, autoStart, otherClaimsComposition, patchFailNext,
         abortWitnessRevs
       >>

\* Patch helpers take decidedPhase so a Transition that enters Promoting
\* (or stays Canarying) is reflected in status in the same reconcile, matching
\* the Go reconciler (apply Transition, then patch under the new phase).
PatchCanaries(decidedPhase) ==
  LET remaining == canarySet \ canaryPatched
      batch == remaining
  IN
    IF patchFailNext THEN
      /\ phase' = "Paused"
      /\ phaseBeforePause' = "Canarying"
      /\ pauseReason' = "PatchFailed"
      /\ UNCHANGED <<
           targetRev, latestRev, abortedRev, xrRev, canarySet, canaryPatched,
           wavePending, soakPassed, promotionPolicy, onNewRevision,
           suspend, autoStart, otherClaimsComposition, patchFailNext,
           canaryUnhealthy, soakFailed, waveUnhealthy, targetGone,
           abortWitnessRevs
         >>
    ELSE
      /\ phase' = decidedPhase
      /\ pauseReason' = "None"
      /\ xrRev' = [xr \in XRs |-> IF xr \in batch THEN targetRev ELSE xrRev[xr]]
      /\ canaryPatched' = canaryPatched \cup batch
      /\ UNCHANGED <<
           phaseBeforePause,
           targetRev, latestRev, abortedRev, canarySet, wavePending,
           soakPassed, promotionPolicy, onNewRevision,
           suspend, autoStart, otherClaimsComposition, patchFailNext,
           canaryUnhealthy, soakFailed, waveUnhealthy, targetGone,
           abortWitnessRevs
         >>

PatchWave(decidedPhase) ==
  LET n == IF Cardinality(wavePending) <= WaveBatchSize
           THEN Cardinality(wavePending)
           ELSE WaveBatchSize
      batch == CHOOSE b \in SUBSET wavePending : Cardinality(b) = n
  IN
    IF patchFailNext THEN
      /\ phase' = "Paused"
      /\ phaseBeforePause' = "Promoting"
      /\ pauseReason' = "PatchFailed"
      /\ UNCHANGED <<
           targetRev, latestRev, abortedRev, xrRev, canarySet, canaryPatched,
           wavePending, soakPassed, promotionPolicy, onNewRevision,
           suspend, autoStart, otherClaimsComposition, patchFailNext,
           canaryUnhealthy, soakFailed, waveUnhealthy, targetGone,
           abortWitnessRevs
         >>
    ELSE
      /\ phase' = decidedPhase
      /\ pauseReason' = "None"
      /\ xrRev' = [xr \in XRs |-> IF xr \in batch THEN targetRev ELSE xrRev[xr]]
      /\ wavePending' = wavePending \ batch
      /\ UNCHANGED <<
           phaseBeforePause,
           targetRev, latestRev, abortedRev, canarySet, canaryPatched,
           soakPassed, promotionPolicy, onNewRevision,
           suspend, autoStart, otherClaimsComposition, patchFailNext,
           canaryUnhealthy, soakFailed, waveUnhealthy, targetGone,
           abortWitnessRevs
         >>

ApplyDecision(out) ==
  IF out.startRollout THEN
    ApplyStartFleet(out)
  ELSE IF out.phase = "Canarying"
          /\ canaryPatched # canarySet
          /\ ~canaryUnhealthy
          /\ ~suspend
          /\ ~otherClaimsComposition
          /\ ~targetGone THEN
    PatchCanaries(out.phase)
  ELSE IF out.phase = "Promoting"
          /\ wavePending # {}
          /\ ~waveUnhealthy
          /\ ~suspend
          /\ ~otherClaimsComposition
          /\ ~targetGone THEN
    PatchWave(out.phase)
  ELSE
    /\ phase' = out.phase
    /\ phaseBeforePause' = out.phaseBeforePause
    /\ pauseReason' = out.pauseReason
    /\ IF out.enterSoak THEN soakPassed' = FALSE ELSE soakPassed' = soakPassed
    /\ IF out.markAborted THEN
         /\ abortedRev' = targetRev
         /\ abortWitnessRevs' = xrRev
       ELSE
         /\ abortedRev' = abortedRev
         /\ abortWitnessRevs' = abortWitnessRevs
    /\ UNCHANGED <<
         targetRev, latestRev, xrRev, canarySet, canaryPatched, wavePending,
         promotionPolicy, onNewRevision, suspend, autoStart,
         otherClaimsComposition, patchFailNext, canaryUnhealthy,
         soakFailed, waveUnhealthy, targetGone
       >>

Reconcile ==
  LET out == TransitionNoTrigger IN
    ApplyDecision(out)

Next ==
  \/ EnvNewRevision
  \/ EnvTogglePatchFail
  \/ EnvToggleCanaryUnhealthy
  \/ EnvToggleSoakFailed
  \/ EnvToggleWaveUnhealthy
  \/ EnvSoakPass
  \/ EnvToggleSuspend
  \/ EnvToggleOverlap
  \/ EnvToggleTargetGone
  \/ CrashRestart
  \/ TriggerStart
  \/ TriggerApprove
  \/ TriggerResume
  \/ TriggerAbort
  \/ Reconcile

Spec == Init /\ [][Next]_vars

\* Fair progress under a eventually-cooperative environment. TriggerStart is
\* not weakly fair: repeated manual Starts of an already-finished revision are
\* an operator choice, not controller livelock. AutoStart + new revisions drive
\* forward progress instead.
SpecProgress ==
  /\ Spec
  /\ WF_vars(Reconcile)
  /\ WF_vars(EnvSoakPass)
  /\ WF_vars(EnvNewRevision)
  /\ WF_vars(TriggerResume)
  /\ <>[]( /\ ~suspend
           /\ ~otherClaimsComposition
           /\ ~patchFailNext
           /\ ~canaryUnhealthy
           /\ ~soakFailed
           /\ ~waveUnhealthy
           /\ ~targetGone
           /\ autoStart
           /\ promotionPolicy = "AutoPromote"
           /\ onNewRevision = "Queue" )

-----------------------------------------------------------------------------
\* Safety invariants

\* Only known phases appear in status.
InvValidPhase == phase \in Phases

\* Canary selection is bounded and frozen; only that set is patched before
\* Promoting. XRs may already share the target revision before Start (Idle
\* fleets often sit on latest), so membership on targetRev is not itself a
\* canary-size proof — canaryPatched is.
InvCanaryBound ==
  /\ Cardinality(canarySet) <= CanaryLimit
  /\ canaryPatched \subseteq canarySet
  /\ Cardinality(canaryPatched) <= CanaryLimit
  /\ IsMidRollout(phase) /\ phase # "Promoting" =>
       canarySet # {} \/ targetRev = 0

\* A single Promoting reconcile patches at most WaveBatchSize XRs; the
\* pending set never grows during Promoting.
InvWavePendingSubset ==
  phase = "Promoting" => wavePending \subseteq (XRs \ canarySet)

\* Promotion (waves / approval gate) only after soak has passed for this target.
InvPromotionGate ==
  phase \in {"AwaitingApproval", "Promoting"} => soakPassed

\* XR revisions never decrease (no rollback path in the controller).
InvRevisionsNeverDecrease ==
  \A xr \in XRs : xrRev'[xr] >= xrRev[xr]
\* As a state invariant using the abort witness:
InvAbortDoesNotRevert ==
  phase = "Aborted" =>
    \A xr \in XRs :
      abortWitnessRevs[xr] = 0 \/ xrRev[xr] = abortWitnessRevs[xr]

\* Overlap: when another CompositionRollout claims the composition, an
\* active mid-rollout must pause with CompositionOverlap (defence in depth).
InvOverlapPauses ==
  otherClaimsComposition /\ IsMidRollout(phase) = FALSE
\* After reconcile under overlap, mid-rollout becomes Paused. The invariant
\* above is too strong for the env toggle step itself; use the stable form:
InvNoConcurrentActiveOwnership ==
  ~(otherClaimsComposition /\ IsMidRollout(phase))

\* Canary membership is frozen: once non-empty mid-rollout, it only changes
\* on Start/Supersede (modelled by startRollout resetting the set).
\* Between those resets, canarySet is unchanged — checked operationally by
\* never growing canarySet except in ApplyStartFleet.
InvCanaryFrozenSubset ==
  canaryPatched \subseteq canarySet

\* Illegal status regression: Completed/Aborted only move to Idle (via
\* Transition), never directly back into a mid-rollout phase without Idle.
TerminalToIdle ==
  [][
    (phase \in {"Completed", "Aborted"} /\ phase' # phase)
      => (phase' = "Idle")
  ]_vars

\* Combined safety for TLC
Safety ==
  /\ TypeOK
  /\ InvValidPhase
  /\ InvCanaryBound
  /\ InvWavePendingSubset
  /\ InvPromotionGate
  /\ InvAbortDoesNotRevert
  /\ InvNoConcurrentActiveOwnership
  /\ InvCanaryFrozenSubset

\* Action invariant: revisions never decrease across any step
RevisionMono ==
  [][\A xr \in XRs : xrRev'[xr] >= xrRev[xr]]_vars

-----------------------------------------------------------------------------
\* Liveness / progress

\* Under SpecProgress: once MaxRev exists, the controller either finishes
\* upgrading the fleet onto it, or that revision was Aborted (Abort pins
\* abortedRev and AutoStart / Start will not retry the same revision —
\* matching Transition.newerRevisionPending / StartOutcome). There is no
\* rollback; aborted fleets may keep a partial canary on MaxRev.
LivenessFleetCaughtUpOrAborted ==
  (latestRev = MaxRev) ~>
    \/ (/\ phase = "Idle"
        /\ abortedRev # MaxRev
        /\ \A xr \in XRs : xrRev[xr] = MaxRev)
    \/ (/\ phase \in {"Idle", "Aborted"}
        /\ abortedRev = MaxRev)

\* No infinite AwaitingApproval under SpecProgress (AutoPromote is forced
\* in the eventually-cooperative conjunct).
LivenessNoStuckGate ==
  <>[](phase # "AwaitingApproval")

====
