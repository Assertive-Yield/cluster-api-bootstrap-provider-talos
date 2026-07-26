// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	capiv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
	bsutil "sigs.k8s.io/cluster-api/bootstrap/util"
	"sigs.k8s.io/cluster-api/util"
	"sigs.k8s.io/controller-runtime/pkg/client"

	bootstrapv1alpha3 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1alpha3"
)

// InPlaceUpdatesAnnotation is retained for backwards compatibility but is no
// longer required: with --enable-in-place-updates, every TalosConfigTemplate
// content change is claimed for in-place update. Rolling recreate is reserved
// for pool generation/revision bumps (encoded in the template name) and for
// InfrastructureMachineTemplate changes (never claimed here).
const InPlaceUpdatesAnnotation = "bootstrap.talos.dev/in-place-updates"

// InPlaceUpdateHandler implements the CAPI v1.12 in-place update runtime
// hooks for TalosConfig-bootstrapped machines.
//
// Claim surface:
//   - Full TalosConfigTemplate.spec.template.spec content changes → in-place
//     (UpdateMachine re-renders and applies the complete machine config).
//   - MachineSet.spec.template.spec.version (Kubernetes version) → in-place
//     (re-render embeds the new version into machine config; Talos applies it).
//   - Template generation change (name …-v{generation}[ -{hash}]) →
//     force rolling recreate.
//   - InfrastructureMachineTemplate / other MachineSet diffs → never claimed
//     → rolling recreate.
//
// CanUpdateMachine (KubeadmControlPlane-only) is intentionally not served;
// Talos control-plane in-place is handled by the CACPPT fork, which updates
// TalosConfig objects and relies on the controller apply path below.
type InPlaceUpdateHandler struct {
	client     client.Client
	reconciler *TalosConfigReconciler
	applier    inPlaceApplier
	state      *inPlaceStateTracker
	log        logr.Logger
}

// NewInPlaceUpdateHandler creates the hook handler.
func NewInPlaceUpdateHandler(c client.Client, log logr.Logger) *InPlaceUpdateHandler {
	return &InPlaceUpdateHandler{
		client: c,
		reconciler: &TalosConfigReconciler{
			Client: c,
			Log:    log,
		},
		applier: newTalosAPIApplier(c),
		state:   newInPlaceStateTracker(),
		log:     log,
	}
}

// CanUpdateMachineSet claims BootstrapConfigTemplate content diffs and
// Kubernetes version changes this extension can reconcile in place. It never
// claims the InfrastructureMachineTemplate. A pool generation bump (template
// name …-v{N}) deliberately leaves a residual MachineSet mismatch so CAPI
// falls back to rolling recreate.
func (h *InPlaceUpdateHandler) CanUpdateMachineSet(ctx context.Context, req *runtimehooksv1.CanUpdateMachineSetRequest, resp *runtimehooksv1.CanUpdateMachineSetResponse) {
	log := h.log.WithValues("hook", "CanUpdateMachineSet", "machineset", req.Current.MachineSet.Name)

	resp.Status = runtimehooksv1.ResponseStatusSuccess

	currentObj, err := rawToUnstructured(req.Current.BootstrapConfigTemplate)
	if err != nil {
		resp.Status = runtimehooksv1.ResponseStatusFailure
		resp.Message = err.Error()

		return
	}

	desiredObj, err := rawToUnstructured(req.Desired.BootstrapConfigTemplate)
	if err != nil {
		resp.Status = runtimehooksv1.ResponseStatusFailure
		resp.Message = err.Error()

		return
	}

	if currentObj.GetKind() == "TalosConfigTemplate" && desiredObj.GetKind() == "TalosConfigTemplate" &&
		generationsDiffer(currentObj.GetName(), desiredObj.GetName()) {
		// Force CAPI's coverage check to fail → rolling recreate.
		patch, err := forceRollMachineSetPatch()
		if err != nil {
			resp.Status = runtimehooksv1.ResponseStatusFailure
			resp.Message = err.Error()

			return
		}

		resp.MachineSetPatch = runtimehooksv1.Patch{
			PatchType: runtimehooksv1.JSONMergePatchType,
			Patch:     patch,
		}
		resp.Message = "template generation/revision change requires rolling recreate"

		log.Info("refusing in-place update: generation change",
			"current", currentObj.GetName(), "desired", desiredObj.GetName())

		return
	}

	contentPatch, contentOK, err := claimBootstrapTemplatePatch(req.Current.BootstrapConfigTemplate, req.Desired.BootstrapConfigTemplate)
	if err != nil {
		resp.Status = runtimehooksv1.ResponseStatusFailure
		resp.Message = err.Error()

		return
	}

	versionPatch, versionOK, err := claimKubernetesVersionPatch(req.Current.MachineSet, req.Desired.MachineSet)
	if err != nil {
		resp.Status = runtimehooksv1.ResponseStatusFailure
		resp.Message = err.Error()

		return
	}

	if !contentOK && !versionOK {
		resp.Message = "no bootstrap template or kubernetes version diff (infra/other MachineSet changes fall through to rolling update)"

		return
	}

	if contentOK {
		resp.BootstrapConfigTemplatePatch = runtimehooksv1.Patch{
			PatchType: runtimehooksv1.JSONMergePatchType,
			Patch:     contentPatch,
		}
	}

	if versionOK {
		resp.MachineSetPatch = runtimehooksv1.Patch{
			PatchType: runtimehooksv1.JSONMergePatchType,
			Patch:     versionPatch,
		}
	}

	switch {
	case contentOK && versionOK:
		resp.Message = "TalosConfigTemplate content and Kubernetes version can be applied in-place"
	case versionOK:
		resp.Message = "Kubernetes version change can be applied in-place via Talos machine config"
	default:
		resp.Message = "TalosConfigTemplate content change can be applied in-place"
	}

	log.Info("claimed in-place update",
		"bootstrapContent", contentOK,
		"kubernetesVersion", versionOK,
		"fromVersion", req.Current.MachineSet.Spec.Template.Spec.Version,
		"toVersion", req.Desired.MachineSet.Spec.Template.Spec.Version,
	)
}

// UpdateMachine re-renders the machine's full configuration from the desired
// TalosConfig and applies it over the Talos API, reporting progress via the
// retry contract. Must be idempotent — CAPI polls until done.
func (h *InPlaceUpdateHandler) UpdateMachine(ctx context.Context, req *runtimehooksv1.UpdateMachineRequest, resp *runtimehooksv1.UpdateMachineResponse) {
	machine := req.Desired.Machine
	key := machine.Namespace + "/" + machine.Name
	log := h.log.WithValues("hook", "UpdateMachine", "machine", key)

	if state := h.state.get(key); state != nil {
		switch state.phase {
		case inPlaceRunning:
			resp.Status = runtimehooksv1.ResponseStatusSuccess
			resp.RetryAfterSeconds = 30
			resp.Message = "in-place update in progress"

			return
		case inPlaceCompleted:
			h.state.delete(key)

			resp.Status = runtimehooksv1.ResponseStatusSuccess
			resp.RetryAfterSeconds = 0
			resp.Message = "in-place update completed"

			return
		case inPlaceFailed:
			// fall through: startAttempt below either grants a retry or
			// exhausts the budget.
		}
	}

	talosConfig := &bootstrapv1alpha3.TalosConfig{}
	if req.Desired.BootstrapConfig.Raw == nil {
		resp.Status = runtimehooksv1.ResponseStatusFailure
		resp.Message = "request carries no bootstrap config"

		return
	}

	if err := json.Unmarshal(req.Desired.BootstrapConfig.Raw, talosConfig); err != nil {
		resp.Status = runtimehooksv1.ResponseStatusFailure
		resp.Message = fmt.Sprintf("failed to parse desired TalosConfig: %v", err)

		return
	}

	scope, err := h.buildScope(ctx, &machine, talosConfig)
	if err != nil {
		resp.Status = runtimehooksv1.ResponseStatusFailure
		resp.Message = err.Error()

		return
	}

	// Serialize Talos applies across the management cluster so a large MD
	// (or many metal3 host MDs) cannot reboot the fleet in parallel.
	if !tryAcquireInPlaceApply() {
		resp.Status = runtimehooksv1.ResponseStatusSuccess
		resp.RetryAfterSeconds = 30
		resp.Message = fmt.Sprintf("in-place update queued (max concurrent applies=%d)", MaxConcurrentInPlaceApplies())

		return
	}

	attempt, ok := h.state.startAttempt(key)
	if !ok {
		releaseInPlaceApply()

		state := h.state.get(key)
		h.state.delete(key)

		resp.Status = runtimehooksv1.ResponseStatusFailure
		resp.Message = fmt.Sprintf("in-place update failed after %d attempts: %s", attempt, state.message)

		return
	}

	log.Info("starting in-place update attempt", "attempt", attempt, "maxConcurrent", MaxConcurrentInPlaceApplies())

	go h.runUpdate(key, scope, &machine)

	resp.Status = runtimehooksv1.ResponseStatusSuccess
	resp.RetryAfterSeconds = 30
	resp.Message = fmt.Sprintf("in-place update started (attempt %d)", attempt)
}

// runUpdate renders and applies the configuration in the background; the
// polling UpdateMachine calls observe the outcome through the state tracker.
// Uses h.applier so unit tests can inject a fake without exercising Talos API.
//
// Timeout covers optional OS upgrade (install.image change) plus AUTO/REBOOT
// apply modes that may reboot the node before config verification succeeds.
func (h *InPlaceUpdateHandler) runUpdate(key string, scope *TalosConfigScope, machine *capiv1.Machine) {
	// Slot was acquired by UpdateMachine; always free it when this goroutine ends.
	defer releaseInPlaceApply()

	// independent context: the hook request that spawned this returns immediately
	ctx, cancel := context.WithTimeout(context.Background(), inPlaceOperationTimeout)
	defer cancel()

	log := h.log.WithValues("machine", key)

	rendered, err := h.reconciler.renderBootstrapData(ctx, scope)
	if err != nil {
		log.Error(err, "in-place update: failed to render configuration")
		h.state.setFailed(key, fmt.Sprintf("render: %v", err))

		return
	}

	if err := h.applier.Apply(ctx, scope.Cluster, machine, []byte(rendered.BootstrapData)); err != nil {
		log.Error(err, "in-place update: apply failed")
		h.state.setFailed(key, fmt.Sprintf("apply: %v", err))

		return
	}

	if err := h.reconciler.updateBootstrapData(ctx, scope, []byte(rendered.BootstrapData)); err != nil {
		log.Error(err, "in-place update: failed to update bootstrap data secret")
		h.state.setFailed(key, fmt.Sprintf("bootstrap data secret: %v", err))

		return
	}

	log.Info("in-place update applied")
	h.state.setCompleted(key)
}

// buildScope assembles the same scope the bootstrap path uses, with the
// Machine (from the hook request) acting as the config owner.
func (h *InPlaceUpdateHandler) buildScope(ctx context.Context, machine *capiv1.Machine, talosConfig *bootstrapv1alpha3.TalosConfig) (*TalosConfigScope, error) {
	cluster, err := util.GetClusterByName(ctx, h.client, machine.Namespace, machine.Spec.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("failed to get cluster %s: %w", machine.Spec.ClusterName, err)
	}

	u, err := runtime.DefaultUnstructuredConverter.ToUnstructured(machine)
	if err != nil {
		return nil, fmt.Errorf("failed to convert machine: %w", err)
	}

	owner := &unstructured.Unstructured{Object: u}
	owner.SetKind("Machine")
	owner.SetAPIVersion(capiv1.GroupVersion.String())

	return &TalosConfigScope{
		Config:      talosConfig,
		ConfigOwner: &bsutil.ConfigOwner{Unstructured: owner},
		Cluster:     cluster,
	}, nil
}
