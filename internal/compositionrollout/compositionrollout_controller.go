/*
Copyright 2026 Ricardo Pinto.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package compositionrollout

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"sync"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
	"github.com/kanzifucius/xr-rollout-controller/internal/metrics"
)

const defaultFieldManager = "xr-rollout-controller"

// CompositionRolloutReconciler reconciles a CompositionRollout object.
type CompositionRolloutReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Dynamic  dynamic.Interface
	Recorder record.EventRecorder
	Mapper   meta.RESTMapper

	Environment          string
	MetricsAggregateOnly bool
	FieldManager         string
	// Namespace is the only namespace notification Secrets are read from.
	Namespace string
	// HTTPClient posts spec.notifications. Nil uses the default client.
	HTTPClient *http.Client

	mgr        ctrl.Manager
	controller controller.Controller
	remote     *RemoteReconciler
	xrWatchMu  sync.Mutex
	xrWatches  sync.Map
}

// +kubebuilder:rbac:groups=xp.kanzifucius.io,resources=compositionrollouts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=xp.kanzifucius.io,resources=compositionrollouts/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=xp.kanzifucius.io,resources=compositionrollouts/finalizers,verbs=update
// +kubebuilder:rbac:groups=apiextensions.crossplane.io,resources=compositionrevisions,verbs=get;list;watch
// +kubebuilder:rbac:groups=apiextensions.crossplane.io,resources=compositions,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile moves cluster state toward the desired CompositionRollout spec.
// With a remote reconciler attached, the object lives on the hub and spec.cluster
// selects the spoke whose composite resources are patched.
func (r *CompositionRolloutReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.remote != nil {
		return r.reconcileHub(ctx, req)
	}
	return r.reconcile(ctx, localClients(r), req)
}

func (r *CompositionRolloutReconciler) reconcile(ctx context.Context, cc clusterClients, req ctrl.Request) (ctrl.Result, error) {
	cr := &rolloutsv1alpha1.CompositionRollout{}
	if err := cc.apiClient().Get(ctx, req.NamespacedName, cr); err != nil {
		if errors.IsNotFound(err) {
			metrics.DeleteRollout(req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	beforeStatus := cr.Status.DeepCopy()
	if cc.clientID != "" {
		clearCredentialUnavailable(cr)
	}

	targets, err := r.resolveGovernedTargets(ctx, cc, cr)
	if err != nil {
		if credentialDenied(err) {
			return r.writeExpandCredentialDenied(ctx, cc, cr, beforeStatus, err)
		}
		// Discovery/list of Compositions failed (apiGroups path). Pause every
		// composition we already know about and continue to status write so a
		// transient list error does not leave siblings without an update.
		return r.writeGovernedExpandFailed(ctx, cc, cr, beforeStatus, err)
	}

	overlap, message, err := r.detectOverlap(ctx, cc, cr)
	if err != nil {
		// List failure must not skip status: pause known compositions and write.
		return r.writeGovernedExpandFailed(ctx, cc, cr, beforeStatus,
			fmt.Errorf("list CompositionRollouts for overlap: %w", err))
	}
	if overlap {
		for i := range targets {
			st := findCompositionState(&cr.Status, targets[i].Name)
			pauseWithReason(st, rolloutsv1alpha1.PauseReasonOverlap, message)
		}
		if err := r.finalizeStatus(ctx, cc, cr, beforeStatus); err != nil {
			return ctrl.Result{}, err
		}
		if cc.recorder != nil {
			cc.recorder.Eventf(cr, "Warning", "RolloutPaused", "%s", message)
		}
		return ctrl.Result{RequeueAfter: periodicRequeue}, nil
	}

	if cr.Spec.Suspend {
		for i := range targets {
			st := findCompositionState(&cr.Status, targets[i].Name)
			pauseWithReason(st, rolloutsv1alpha1.PauseReasonSuspended, "spec.suspend is true")
		}
		if err := r.finalizeStatus(ctx, cc, cr, beforeStatus); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: periodicRequeue}, nil
	}

	minRequeue := periodicRequeue
	if cr.Spec.EffectiveOrdering() == rolloutsv1alpha1.OrderingOwnerTree {
		forest, err := r.buildRolloutForest(ctx, cc, cr, targets)
		if err != nil {
			if credentialDenied(err) {
				return r.writeExpandCredentialDenied(ctx, cc, cr, beforeStatus, err)
			}
			return r.writeGovernedExpandFailed(ctx, cc, cr, beforeStatus, err)
		}
		for i := range targets {
			st := findCompositionState(&cr.Status, targets[i].Name)
			if st.Phase == "" {
				st.Phase = rolloutsv1alpha1.PhaseIdle
			}
			clearIdlePause(st, rolloutsv1alpha1.PauseReasonOverlap)
			clearIdlePause(st, rolloutsv1alpha1.PauseReasonSuspended)
		}
		persisted := beforeStatus.DeepCopy()
		persist := func(ctx context.Context) error {
			// Patch a copy so the live object keeps the coordinator's pointers.
			snap := cr.DeepCopy()
			snap.Status.ObservedGeneration = cr.Generation
			if err := patchStatusIfChanged(ctx, cc.apiClient(), snap, persisted); err != nil {
				return err
			}
			persisted = cr.Status.DeepCopy()
			return nil
		}
		if after := r.reconcileOwnerTree(ctx, cc, cr, targets, forest, persist); after > 0 && after < minRequeue {
			minRequeue = after
		}
	} else {
		cr.Status.OwnerTree = nil
		for i := range targets {
			target := targets[i]
			state := findCompositionState(&cr.Status, target.Name)
			if state.Phase == "" {
				state.Phase = rolloutsv1alpha1.PhaseIdle
			}
			clearIdlePause(state, rolloutsv1alpha1.PauseReasonOverlap)
			clearIdlePause(state, rolloutsv1alpha1.PauseReasonSuspended)

			compRes := r.reconcileComposition(ctx, cc, cr, target, state, rolloutForest{})
			if compRes.requeueAfter > 0 && compRes.requeueAfter < minRequeue {
				minRequeue = compRes.requeueAfter
			}
		}
	}

	if err := r.finalizeStatus(ctx, cc, cr, beforeStatus); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: minRequeue}, nil
}

// finalizeStatus persists status before delivering webhooks so a 409 Conflict
// or transient write failure does not duplicate notifications on retry.
func (r *CompositionRolloutReconciler) finalizeStatus(
	ctx context.Context,
	cc clusterClients,
	cr *rolloutsv1alpha1.CompositionRollout,
	beforeStatus *rolloutsv1alpha1.CompositionRolloutStatus,
) error {
	cr.Status.ObservedGeneration = cr.Generation
	updateRolloutConditions(cr)
	if err := patchStatusIfChanged(ctx, cc.apiClient(), cr, beforeStatus); err != nil {
		return err
	}
	metrics.SetRollout(cc.cluster, cr, r.MetricsAggregateOnly)
	if len(cr.Spec.Notifications) == 0 {
		return nil
	}
	missesBefore := slices.Clone(cr.Status.NotificationMisses)
	notifyBase := cr.DeepCopy()
	r.deliverNotifications(ctx, cc.apiClient(), cc.recorder, cc.cluster, cc.environment, notificationBaseline(beforeStatus, cr.Status.Rollouts), cr)
	if !equality.Semantic.DeepEqual(missesBefore, cr.Status.NotificationMisses) {
		if err := cc.apiClient().Status().Patch(ctx, cr, client.MergeFrom(notifyBase)); err != nil {
			log.FromContext(ctx).Error(err, "patch notification misses status", "rollout", cr.Name)
		}
	}
	return nil
}

func pauseWithReason(st *rolloutsv1alpha1.CompositionRolloutState, reason, message string) {
	if st.Phase != rolloutsv1alpha1.PhasePaused {
		prev := st.Phase
		if prev == "" {
			prev = rolloutsv1alpha1.PhaseIdle
		}
		st.PhaseBeforePause = prev
	}
	st.Phase = rolloutsv1alpha1.PhasePaused
	st.PauseReason = &rolloutsv1alpha1.PauseReason{
		Reason:  reason,
		Message: message,
	}
}

// pauseComposition records a per-composition pause once. A changed
// discovery error is worth reporting even while access is unavailable.
func (r *CompositionRolloutReconciler) pauseComposition(
	cc clusterClients, cr *rolloutsv1alpha1.CompositionRollout, name string,
	state *rolloutsv1alpha1.CompositionRolloutState, reason, message string,
) {
	already := state.Phase == rolloutsv1alpha1.PhasePaused && state.PauseReason != nil &&
		state.PauseReason.Reason == reason &&
		(reason != rolloutsv1alpha1.PauseReasonCompositionUnavailable || state.PauseReason.Message == message)
	pauseWithReason(state, reason, message)
	if already {
		return
	}
	metrics.IncPause(cc.cluster, cr.Name, name, reason, r.MetricsAggregateOnly)
	if cc.recorder != nil {
		cc.recorder.Eventf(cr, "Warning", "RolloutPaused", "composition %s paused: %s", name, message)
	}
}

// clearIdlePause restores an Idle composition after an object-wide pause
// (such as spec.suspend or overlap) is lifted, because Idle compositions have
// no target revision and cannot be resumed with a manual Resume trigger.
func clearIdlePause(st *rolloutsv1alpha1.CompositionRolloutState, reason string) {
	if st.Phase != rolloutsv1alpha1.PhasePaused || st.PauseReason == nil || st.PauseReason.Reason != reason {
		return
	}
	wasIdle := st.PhaseBeforePause == rolloutsv1alpha1.PhaseIdle ||
		(st.PhaseBeforePause == "" && st.TargetRevision.Name == "")
	if !wasIdle {
		return
	}
	st.Phase = rolloutsv1alpha1.PhaseIdle
	st.PhaseBeforePause = ""
	st.PauseReason = nil
}

// patchStatusIfChanged compares first and skips the write when nothing
// changed, so an idle reconcile does not bump resourceVersion and requeue
// itself. Changes go out as a merge patch of the status subresource without
// a resourceVersion precondition, so concurrent spec edits and trigger
// appends do not cause 409 Conflict retries. A merge patch replaces whole
// lists (conditions, rollouts, ownerTree.roots) without a resourceVersion
// check. That is safe because this controller is the only status writer.
func patchStatusIfChanged(ctx context.Context, c client.Client, cr *rolloutsv1alpha1.CompositionRollout, before *rolloutsv1alpha1.CompositionRolloutStatus) error {
	if equality.Semantic.DeepEqual(before, &cr.Status) {
		return nil
	}
	base := cr.DeepCopy()
	base.Status = *before.DeepCopy()
	return c.Status().Patch(ctx, cr, client.MergeFrom(base))
}

func (r *CompositionRolloutReconciler) detectOverlap(ctx context.Context, cc clusterClients, cr *rolloutsv1alpha1.CompositionRollout) (bool, string, error) {
	var all rolloutsv1alpha1.CompositionRolloutList
	if err := cc.apiClient().List(ctx, &all); err != nil {
		return false, "", err
	}
	message := overlapMessage(cr, all.Items, cc.cluster)
	if message == "" {
		return false, "", nil
	}
	return true, message, nil
}

// SetupWithManager registers the reconciler with the Manager.
func (r *CompositionRolloutReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.FieldManager == "" {
		r.FieldManager = defaultFieldManager
	}
	if err := setupIndexes(mgr); err != nil {
		return err
	}

	r.mgr = mgr
	r.Mapper = mgr.GetRESTMapper()

	bld := ctrl.NewControllerManagedBy(mgr).
		For(&rolloutsv1alpha1.CompositionRollout{}).
		Named("compositionrollout")
	// Remote mode watches Compositions and composite resources on the spokes.
	// The hub manager only needs the CompositionRollout informer.
	if r.remote == nil {
		bld = r.setupStaticWatches(bld)
	}

	ctr, err := bld.Build(r)
	if err != nil {
		return err
	}
	r.controller = ctr
	return nil
}
