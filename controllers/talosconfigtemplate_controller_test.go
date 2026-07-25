// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	capiv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	bootstrapv1alpha3 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1alpha3"
)

func testLog(t *testing.T) logr.Logger {
	t.Helper()

	return ctrl.Log.WithName("test")
}

func TestBootstrapRefIsTalosConfigTemplate(t *testing.T) {
	t.Parallel()

	assert.True(t, bootstrapRefIsTalosConfigTemplate(capiv1.ContractVersionedObjectReference{
		Kind: "TalosConfigTemplate",
		Name: "my-tpl",
	}, "my-tpl"))
	assert.True(t, bootstrapRefIsTalosConfigTemplate(capiv1.ContractVersionedObjectReference{
		Name: "my-tpl",
	}, "my-tpl"), "empty kind allowed")
	assert.False(t, bootstrapRefIsTalosConfigTemplate(capiv1.ContractVersionedObjectReference{
		Kind: "KubeadmConfigTemplate",
		Name: "my-tpl",
	}, "my-tpl"))
	assert.False(t, bootstrapRefIsTalosConfigTemplate(capiv1.ContractVersionedObjectReference{
		Kind: "TalosConfigTemplate",
		Name: "other",
	}, "my-tpl"))
}

func TestSyncMachineTalosConfigPropagatesSpec(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, bootstrapv1alpha3.AddToScheme(scheme))
	require.NoError(t, capiv1.AddToScheme(scheme))

	cfg := &bootstrapv1alpha3.TalosConfig{
		ObjectMeta: metav1.ObjectMeta{Name: "m0", Namespace: "default"},
		Spec: bootstrapv1alpha3.TalosConfigSpec{
			GenerateType: "worker",
			TalosVersion: "v1.13.0",
		},
	}
	machine := &capiv1.Machine{
		ObjectMeta: metav1.ObjectMeta{Name: "m0", Namespace: "default"},
		Spec: capiv1.MachineSpec{
			Bootstrap: capiv1.Bootstrap{
				ConfigRef: capiv1.ContractVersionedObjectReference{
					Kind: "TalosConfig",
					Name: "m0",
				},
			},
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cfg, machine).Build()
	r := &TalosConfigTemplateReconciler{Client: c, Log: testLog(t)}

	desired := bootstrapv1alpha3.TalosConfigSpec{
		GenerateType:     "worker",
		TalosVersion:     "v1.13.7",
		StrategicPatches: []string{"machine:\n  sysctls:\n    vm.swappiness: \"1\"\n"},
	}

	ok, err := r.syncMachineTalosConfig(t.Context(), r.Log, machine, desired)
	require.NoError(t, err)
	assert.True(t, ok)

	updated := &bootstrapv1alpha3.TalosConfig{}
	require.NoError(t, c.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "m0"}, updated))
	assert.Equal(t, "v1.13.7", updated.Spec.TalosVersion)
	assert.Contains(t, updated.Annotations, capiv1.UpdateInProgressAnnotation)

	// second sync is a no-op
	ok, err = r.syncMachineTalosConfig(t.Context(), r.Log, machine, desired)
	require.NoError(t, err)
	assert.False(t, ok)
}
