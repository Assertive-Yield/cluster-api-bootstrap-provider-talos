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

// InPlaceUpdatesAnnotation opts a MachineDeployment (propagated to its
// MachineSets) into in-place updates handled by this extension.
const InPlaceUpdatesAnnotation = "bootstrap.talos.dev/in-place-updates"

// InPlaceUpdateHandler implements the CAPI v1.12 in-place update runtime
// hooks for TalosConfig-bootstrapped machines.
//
// Claim surface (milestone 1): TalosConfigTemplate spec.template.spec
// changes limited to strategicPatches, on MachineDeployments that carry the
// opt-in annotation. Anything else is not claimed and CAPI falls back to a
// rolling recreate. CanUpdateMachine (KCP-only) is intentionally not served.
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
		applier: &talosAPIApplier{client: c},
		state:   newInPlaceStateTracker(),
		log:     log,
	}
}

// CanUpdateMachineSet claims BootstrapConfigTemplate diffs this extension can
// reconcile in place. It never patches the MachineSet or the
// InfrastructureMachineTemplate: any diff there makes CAPI's coverage check
// fail and triggers the (always safe) rolling recreate.
func (h *InPlaceUpdateHandler) CanUpdateMachineSet(ctx context.Context, req *runtimehooksv1.CanUpdateMachineSetRequest, resp *runtimehooksv1.CanUpdateMachineSetResponse) {
	log := h.log.WithValues("hook", "CanUpdateMachineSet", "machineset", req.Current.MachineSet.Name)

	resp.Status = runtimehooksv1.ResponseStatusSuccess

	if req.Current.MachineSet.Annotations[InPlaceUpdatesAnnotation] != "enabled" {
		resp.Message = "in-place updates not enabled for this MachineSet"

		return
	}

	patch, ok, err := claimBootstrapTemplatePatch(req.Current.BootstrapConfigTemplate, req.Desired.BootstrapConfigTemplate)
	if err != nil {
		resp.Status = runtimehooksv1.ResponseStatusFailure
		resp.Message = err.Error()

		return
	}

	if !ok {
		resp.Message = "changes outside strategicPatches — falling back to rolling update"

		return
	}

	resp.BootstrapConfigTemplatePatch = runtimehooksv1.Patch{
		PatchType: runtimehooksv1.JSONMergePatchType,
		Patch:     patch,
	}
	resp.Message = "strategicPatches change can be applied in-place"

	log.Info("claimed strategicPatches change for in-place update")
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

	attempt, ok := h.state.startAttempt(key)
	if !ok {
		state := h.state.get(key)
		h.state.delete(key)

		resp.Status = runtimehooksv1.ResponseStatusFailure
		resp.Message = fmt.Sprintf("in-place update failed after %d attempts: %s", attempt, state.message)

		return
	}

	log.Info("starting in-place update attempt", "attempt", attempt)

	go h.runUpdate(key, scope, &machine)

	resp.Status = runtimehooksv1.ResponseStatusSuccess
	resp.RetryAfterSeconds = 30
	resp.Message = fmt.Sprintf("in-place update started (attempt %d)", attempt)
}

// runUpdate renders and applies the configuration in the background; the
// polling UpdateMachine calls observe the outcome through the state tracker.
func (h *InPlaceUpdateHandler) runUpdate(key string, scope *TalosConfigScope, machine *capiv1.Machine) {
	// independent context: the hook request that spawned this returns immediately
	ctx := context.Background()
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

	// CABPT owns the bootstrap data secret: keep it in sync so a reprovision
	// of this Machine boots with the configuration that is actually applied.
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
