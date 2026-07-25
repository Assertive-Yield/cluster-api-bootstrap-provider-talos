// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	capiv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	bootstrapv1alpha3 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1alpha3"
)

// fakeApplier records applies and returns scripted results.
type fakeApplier struct {
	errs    chan error // one result per expected Apply call
	applied chan []byte
}

func (f *fakeApplier) Apply(_ context.Context, _ *capiv1.Cluster, _ *capiv1.Machine, desired []byte) error {
	err := <-f.errs
	if err == nil {
		f.applied <- desired
	}

	return err
}

func newTestHandler(t *testing.T, applier inPlaceApplier, objs ...runtime.Object) *InPlaceUpdateHandler {
	t.Helper()

	c := fake.NewClientBuilder().WithRuntimeObjects(objs...).Build()
	h := NewInPlaceUpdateHandler(c, ctrl.Log.WithName("test"))
	h.applier = applier

	return h
}

func testCluster(name string) *capiv1.Cluster {
	return &capiv1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: capiv1.ClusterSpec{
			ControlPlaneEndpoint: capiv1.APIEndpoint{Host: "cp.example.com", Port: 6443},
		},
	}
}

func testMachine(clusterName string) *capiv1.Machine {
	return &capiv1.Machine{
		TypeMeta:   metav1.TypeMeta{Kind: "Machine", APIVersion: capiv1.GroupVersion.String()},
		ObjectMeta: metav1.ObjectMeta{Name: "worker-0", Namespace: "default"},
		Spec: capiv1.MachineSpec{
			ClusterName: clusterName,
			Version:     "v1.36.2",
		},
	}
}

func updateMachineRequest(t *testing.T, machine *capiv1.Machine) *runtimehooksv1.UpdateMachineRequest {
	t.Helper()

	talosConfig := &bootstrapv1alpha3.TalosConfig{
		TypeMeta:   metav1.TypeMeta{Kind: "TalosConfig", APIVersion: bootstrapv1alpha3.GroupVersion.String()},
		ObjectMeta: metav1.ObjectMeta{Name: machine.Name, Namespace: machine.Namespace},
		Spec: bootstrapv1alpha3.TalosConfigSpec{
			GenerateType: "worker",
			TalosVersion: "v1.13",
			StrategicPatches: []string{
				"machine:\n  sysctls:\n    vm.swappiness: \"10\"\n",
			},
		},
	}

	raw, err := json.Marshal(talosConfig)
	require.NoError(t, err)

	return &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:         *machine,
			BootstrapConfig: runtime.RawExtension{Raw: raw},
		},
	}
}

func waitForPhase(t *testing.T, h *InPlaceUpdateHandler, key string, phase inPlacePhase) {
	t.Helper()

	require.Eventually(t, func() bool {
		s := h.state.get(key)

		return s != nil && s.phase == phase
	}, 10*time.Second, 10*time.Millisecond)
}

func TestUpdateMachineLifecycle(t *testing.T) {
	cluster := testCluster("test-cluster")
	machine := testMachine(cluster.Name)
	bootstrapData := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: machine.Name + "-bootstrap-data", Namespace: "default"},
		Data:       map[string][]byte{"value": []byte("old")},
	}

	applier := &fakeApplier{errs: make(chan error, 1), applied: make(chan []byte, 1)}
	h := newTestHandler(t, applier, cluster, bootstrapData)

	req := updateMachineRequest(t, machine)
	key := "default/worker-0"

	// first call starts the update
	resp := &runtimehooksv1.UpdateMachineResponse{}
	applier.errs <- nil

	h.UpdateMachine(t.Context(), req, resp)
	assert.Equal(t, runtimehooksv1.ResponseStatusSuccess, resp.Status)
	assert.EqualValues(t, 30, resp.RetryAfterSeconds)

	// the rendered config must have reached the applier and contain the patch
	applied := <-applier.applied
	assert.Contains(t, string(applied), "swappiness")

	waitForPhase(t, h, key, inPlaceCompleted)

	// poll observes completion
	resp = &runtimehooksv1.UpdateMachineResponse{}
	h.UpdateMachine(t.Context(), req, resp)
	assert.Equal(t, runtimehooksv1.ResponseStatusSuccess, resp.Status)
	assert.EqualValues(t, 0, resp.RetryAfterSeconds)

	// bootstrap data secret was rewritten with the applied config
	updated := &corev1.Secret{}
	require.NoError(t, h.client.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: machine.Name + "-bootstrap-data"}, updated))
	assert.Equal(t, applied, updated.Data["value"])
}

func TestUpdateMachineFailureExhaustsAttempts(t *testing.T) {
	cluster := testCluster("test-cluster")
	machine := testMachine(cluster.Name)

	applier := &fakeApplier{errs: make(chan error, inPlaceMaxAttempts), applied: make(chan []byte, inPlaceMaxAttempts)}
	h := newTestHandler(t, applier, cluster)

	req := updateMachineRequest(t, machine)
	key := "default/worker-0"

	for i := 0; i < inPlaceMaxAttempts; i++ {
		applier.errs <- errors.New("apply exploded")

		resp := &runtimehooksv1.UpdateMachineResponse{}
		h.UpdateMachine(t.Context(), req, resp)
		require.Equal(t, runtimehooksv1.ResponseStatusSuccess, resp.Status, "attempt %d should report in progress", i+1)

		waitForPhase(t, h, key, inPlaceFailed)
	}

	// budget exhausted: hook reports Failure and clears state
	resp := &runtimehooksv1.UpdateMachineResponse{}
	h.UpdateMachine(t.Context(), req, resp)
	assert.Equal(t, runtimehooksv1.ResponseStatusFailure, resp.Status)
	assert.Contains(t, resp.Message, "apply exploded")
	assert.Nil(t, h.state.get(key))
}

func TestCanUpdateMachineSetContentAndGeneration(t *testing.T) {
	t.Parallel()

	h := newTestHandler(t, &fakeApplier{})

	base := map[string]any{
		"generateType":     "worker",
		"strategicPatches": []any{"a"},
	}
	desired := map[string]any{
		"generateType":     "worker",
		"strategicPatches": []any{"b"},
	}

	// content change, same generation → claim full bootstrap template
	req := &runtimehooksv1.CanUpdateMachineSetRequest{
		Current: runtimehooksv1.CanUpdateMachineSetRequestObjects{
			MachineSet:              capiv1.MachineSet{ObjectMeta: metav1.ObjectMeta{Name: "ms", Namespace: "default"}},
			BootstrapConfigTemplate: templateRawNamed(t, "c-p-v1-aaaaaaaa", base),
		},
		Desired: runtimehooksv1.CanUpdateMachineSetRequestObjects{
			MachineSet:              capiv1.MachineSet{ObjectMeta: metav1.ObjectMeta{Name: "ms", Namespace: "default"}},
			BootstrapConfigTemplate: templateRawNamed(t, "c-p-v1-bbbbbbbb", desired),
		},
	}

	resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
	h.CanUpdateMachineSet(t.Context(), req, resp)
	assert.Equal(t, runtimehooksv1.ResponseStatusSuccess, resp.Status)
	assert.True(t, resp.BootstrapConfigTemplatePatch.IsDefined())
	assert.False(t, resp.MachineSetPatch.IsDefined())
	assert.False(t, resp.InfrastructureMachineTemplatePatch.IsDefined())

	// generation bump → force-roll MachineSet sentinel, no bootstrap claim
	req.Current.BootstrapConfigTemplate = templateRawNamed(t, "c-p-v1-aaaaaaaa", base)
	req.Desired.BootstrapConfigTemplate = templateRawNamed(t, "c-p-v2-aaaaaaaa", base)

	resp = &runtimehooksv1.CanUpdateMachineSetResponse{}
	h.CanUpdateMachineSet(t.Context(), req, resp)
	assert.Equal(t, runtimehooksv1.ResponseStatusSuccess, resp.Status)
	assert.False(t, resp.BootstrapConfigTemplatePatch.IsDefined())
	assert.True(t, resp.MachineSetPatch.IsDefined(), "generation change must force residual MS mismatch")
	assert.Contains(t, resp.Message, "generation")

	// kubernetes version only (same bootstrap content + generation) → claim MS version
	req.Current = runtimehooksv1.CanUpdateMachineSetRequestObjects{
		MachineSet: capiv1.MachineSet{
			ObjectMeta: metav1.ObjectMeta{Name: "ms", Namespace: "default"},
			Spec: capiv1.MachineSetSpec{
				Template: capiv1.MachineTemplateSpec{
					Spec: capiv1.MachineSpec{Version: "v1.35.0"},
				},
			},
		},
		BootstrapConfigTemplate: templateRawNamed(t, "c-p-v1", base),
	}
	req.Desired = runtimehooksv1.CanUpdateMachineSetRequestObjects{
		MachineSet: capiv1.MachineSet{
			ObjectMeta: metav1.ObjectMeta{Name: "ms", Namespace: "default"},
			Spec: capiv1.MachineSetSpec{
				Template: capiv1.MachineTemplateSpec{
					Spec: capiv1.MachineSpec{Version: "v1.35.1"},
				},
			},
		},
		BootstrapConfigTemplate: templateRawNamed(t, "c-p-v1", base),
	}

	resp = &runtimehooksv1.CanUpdateMachineSetResponse{}
	h.CanUpdateMachineSet(t.Context(), req, resp)
	assert.Equal(t, runtimehooksv1.ResponseStatusSuccess, resp.Status)
	assert.False(t, resp.BootstrapConfigTemplatePatch.IsDefined(), "bootstrap content identical")
	assert.True(t, resp.MachineSetPatch.IsDefined(), "kubernetes version must be claimed")
	assert.Contains(t, resp.Message, "Kubernetes version")
}
