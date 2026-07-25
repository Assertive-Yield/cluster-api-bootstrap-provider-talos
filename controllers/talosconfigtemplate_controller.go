// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"fmt"
	"reflect"
	"time"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	capiv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/annotations"
	"sigs.k8s.io/cluster-api/util/patch"
	"sigs.k8s.io/cluster-api/util/predicates"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	bootstrapv1alpha3 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1alpha3"
)

// TalosConfigTemplateReconciler propagates mutable template Spec into
// per-Machine TalosConfigs. The TalosConfig controller then applies the
// configuration over the Talos API (UpdateInProgress path).
//
// Day-2 API surface:
//   - TalosConfigTemplate (workers) — mutable
//   - TalosControlPlane (control plane, CACPPT) — mutable
//   - TalosConfig — derived; immutable except controlled in-place updates
type TalosConfigTemplateReconciler struct {
	client.Client
	Log              logr.Logger
	Scheme           *runtime.Scheme
	WatchFilterValue string
}

// +kubebuilder:rbac:groups=bootstrap.cluster.x-k8s.io,resources=talosconfigtemplates,verbs=get;list;watch
// +kubebuilder:rbac:groups=bootstrap.cluster.x-k8s.io,resources=talosconfigs,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=cluster.x-k8s.io,resources=machines;machines/status;machinesets;machinesets/status,verbs=get;list;watch

func (r *TalosConfigTemplateReconciler) SetupWithManager(ctx context.Context, mgr ctrl.Manager, options controller.Options) error {
	r.Scheme = mgr.GetScheme()

	return ctrl.NewControllerManagedBy(mgr).
		For(&bootstrapv1alpha3.TalosConfigTemplate{}).
		WithOptions(options).
		WithEventFilter(predicates.ResourceNotPausedAndHasFilterLabel(r.Scheme, ctrl.LoggerFrom(ctx), r.WatchFilterValue)).
		Watches(
			&capiv1.Machine{},
			handler.EnqueueRequestsFromMapFunc(r.MachineToTemplate),
		).
		Complete(r)
}

func (r *TalosConfigTemplateReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := r.Log.WithValues("talosconfigtemplate", req.NamespacedName)

	tpl := &bootstrapv1alpha3.TalosConfigTemplate{}
	if err := r.Get(ctx, req.NamespacedName, tpl); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}

		return ctrl.Result{}, err
	}

	if annotations.HasPaused(tpl) {
		log.Info("reconciliation is paused")

		return ctrl.Result{}, nil
	}

	updated, err := r.propagateToMachines(ctx, log, tpl)
	if err != nil {
		return ctrl.Result{}, err
	}

	if updated > 0 {
		log.Info("propagated template Spec to TalosConfigs", "count", updated)

		// TalosConfig controller applies asynchronously; requeue to confirm
		// convergence (or retry machines that conflicted).
		return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
	}

	return ctrl.Result{}, nil
}

// propagateToMachines finds Machines whose MachineSet bootstrap configRef
// points at this template and patches their TalosConfig Spec to match.
func (r *TalosConfigTemplateReconciler) propagateToMachines(ctx context.Context, log logr.Logger, tpl *bootstrapv1alpha3.TalosConfigTemplate) (int, error) {
	msList := &capiv1.MachineSetList{}
	if err := r.List(ctx, msList, client.InNamespace(tpl.Namespace)); err != nil {
		return 0, fmt.Errorf("list machinesets: %w", err)
	}

	desired := tpl.Spec.Template.Spec
	updated := 0

	for i := range msList.Items {
		ms := &msList.Items[i]
		ref := ms.Spec.Template.Spec.Bootstrap.ConfigRef

		if !bootstrapRefIsTalosConfigTemplate(ref, tpl.Name) {
			continue
		}

		// Prefer set-name label; fall back to full namespace list + owner filter.
		machines := &capiv1.MachineList{}
		if err := r.List(ctx, machines, client.InNamespace(tpl.Namespace), client.MatchingLabels{
			capiv1.MachineSetNameLabel: ms.Name,
		}); err != nil {
			return updated, fmt.Errorf("list machines for machineset %s: %w", ms.Name, err)
		}

		if len(machines.Items) == 0 {
			if err := r.List(ctx, machines, client.InNamespace(tpl.Namespace)); err != nil {
				return updated, fmt.Errorf("list machines: %w", err)
			}
		}

		for j := range machines.Items {
			machine := &machines.Items[j]
			if machine.Labels[capiv1.MachineSetNameLabel] != ms.Name && !machineOwnedByMachineSet(machine, ms) {
				continue
			}

			if !machine.DeletionTimestamp.IsZero() {
				continue
			}

			ok, err := r.syncMachineTalosConfig(ctx, log, machine, desired)
			if err != nil {
				return updated, err
			}

			if ok {
				updated++
			}
		}
	}

	return updated, nil
}

func (r *TalosConfigTemplateReconciler) syncMachineTalosConfig(ctx context.Context, log logr.Logger, machine *capiv1.Machine, desired bootstrapv1alpha3.TalosConfigSpec) (bool, error) {
	ref := machine.Spec.Bootstrap.ConfigRef
	if ref.Name == "" {
		return false, nil
	}

	if ref.Kind != "" && ref.Kind != "TalosConfig" {
		return false, nil
	}

	cfg := &bootstrapv1alpha3.TalosConfig{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: machine.Namespace, Name: ref.Name}, cfg); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}

		return false, err
	}

	if reflect.DeepEqual(cfg.Spec, desired) {
		return false, nil
	}

	helper, err := patch.NewHelper(cfg, r.Client)
	if err != nil {
		return false, err
	}

	cfg.Spec = *desired.DeepCopy()
	if cfg.Annotations == nil {
		cfg.Annotations = map[string]string{}
	}

	// Allow webhook to accept Spec mutation; TalosConfig controller applies.
	cfg.Annotations[capiv1.UpdateInProgressAnnotation] = ""

	if err := helper.Patch(ctx, cfg); err != nil {
		return false, fmt.Errorf("patch talosconfig %s/%s: %w", cfg.Namespace, cfg.Name, err)
	}

	log.Info("queued in-place TalosConfig update from template", "machine", machine.Name, "talosconfig", cfg.Name)

	return true, nil
}

func bootstrapRefIsTalosConfigTemplate(ref capiv1.ContractVersionedObjectReference, templateName string) bool {
	if ref.Name != templateName {
		return false
	}

	if ref.Kind != "" && ref.Kind != "TalosConfigTemplate" {
		return false
	}

	return true
}

func machineOwnedByMachineSet(machine *capiv1.Machine, ms *capiv1.MachineSet) bool {
	for _, ref := range machine.OwnerReferences {
		if ref.Kind == "MachineSet" && ref.Name == ms.Name {
			return true
		}
	}

	return false
}

// MachineToTemplate maps a Machine to its bootstrap TalosConfigTemplate (via
// the owning MachineSet) so template reconcile re-runs when machines appear.
func (r *TalosConfigTemplateReconciler) MachineToTemplate(ctx context.Context, o client.Object) []reconcile.Request {
	machine, ok := o.(*capiv1.Machine)
	if !ok {
		return nil
	}

	msName := machine.Labels[capiv1.MachineSetNameLabel]
	if msName == "" {
		for _, ref := range machine.OwnerReferences {
			if ref.Kind == "MachineSet" {
				msName = ref.Name

				break
			}
		}
	}

	if msName == "" {
		return nil
	}

	ms := &capiv1.MachineSet{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: machine.Namespace, Name: msName}, ms); err != nil {
		return nil
	}

	ref := ms.Spec.Template.Spec.Bootstrap.ConfigRef
	if ref.Name == "" {
		return nil
	}

	if ref.Kind != "" && ref.Kind != "TalosConfigTemplate" {
		return nil
	}

	return []reconcile.Request{{
		NamespacedName: client.ObjectKey{Namespace: machine.Namespace, Name: ref.Name},
	}}
}
