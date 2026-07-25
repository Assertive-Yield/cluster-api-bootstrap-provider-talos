// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	capiv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
)

func templateRawNamed(t *testing.T, name string, spec map[string]any) runtime.RawExtension {
	t.Helper()

	raw, err := json.Marshal(map[string]any{
		"apiVersion": "bootstrap.cluster.x-k8s.io/v1alpha3",
		"kind":       "TalosConfigTemplate",
		"metadata":   map[string]any{"name": name},
		"spec": map[string]any{
			"template": map[string]any{
				"spec": spec,
			},
		},
	})
	require.NoError(t, err)

	return runtime.RawExtension{Raw: raw}
}

func templateRaw(t *testing.T, spec map[string]any) runtime.RawExtension {
	t.Helper()

	return templateRawNamed(t, "test", spec)
}

func TestTemplateRevision(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "1", templateRevision("htz-ops-ml-runners-v1-a1b2c3d4"))
	assert.Equal(t, "2", templateRevision("htz-ops-ml-runners-v2-deadbeef"))
	assert.Equal(t, "1a", templateRevision("cluster-pool-v1a-01234567"))
	assert.Equal(t, "1", templateRevision("htz-ops-ml-runners-v1"), "stable bootstrap name")
	assert.Equal(t, "2", templateRevision("cluster-pool-v2"))
	assert.Equal(t, "", templateRevision("no-revision-here"))
	assert.Equal(t, "", templateRevision("almost-v1-nothex12"))
}

func TestGenerationsDiffer(t *testing.T) {
	t.Parallel()

	assert.False(t, generationsDiffer(
		"c-p-v1-aaaaaaaa",
		"c-p-v1-bbbbbbbb",
	), "same generation, different content hash")
	assert.True(t, generationsDiffer(
		"c-p-v1-aaaaaaaa",
		"c-p-v2-aaaaaaaa",
	), "generation bump with hash")
	assert.True(t, generationsDiffer(
		"c-p-v1",
		"c-p-v2",
	), "generation bump stable names")
	assert.False(t, generationsDiffer(
		"c-p-v1",
		"c-p-v1",
	), "same stable generation")
	assert.False(t, generationsDiffer("plain", "also-plain"), "unparseable names")
	assert.False(t, generationsDiffer("c-p-v1-aaaaaaaa", "plain"), "one unparseable")
}

func TestClaimKubernetesVersionPatch(t *testing.T) {
	t.Parallel()

	cur := capiv1.MachineSet{
		Spec: capiv1.MachineSetSpec{
			Template: capiv1.MachineTemplateSpec{
				Spec: capiv1.MachineSpec{Version: "v1.35.0"},
			},
		},
	}
	des := capiv1.MachineSet{
		Spec: capiv1.MachineSetSpec{
			Template: capiv1.MachineTemplateSpec{
				Spec: capiv1.MachineSpec{Version: "v1.35.1"},
			},
		},
	}

	patch, ok, err := claimKubernetesVersionPatch(cur, des)
	require.NoError(t, err)
	assert.True(t, ok)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal(patch, &decoded))
	assert.Equal(t, "v1.35.1", decoded["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["version"])

	_, ok, err = claimKubernetesVersionPatch(des, des)
	require.NoError(t, err)
	assert.False(t, ok, "identical versions claim nothing")
}

func TestClaimBootstrapTemplatePatch(t *testing.T) {
	t.Parallel()

	base := map[string]any{
		"generateType":     "worker",
		"talosVersion":     "v1.13.7",
		"strategicPatches": []any{"machine:\n  sysctls:\n    vm.swappiness: \"1\"\n"},
	}

	for _, tt := range []struct {
		name        string
		desiredSpec map[string]any
		wantClaim   bool
	}{
		{
			name: "strategicPatches only diff is claimed",
			desiredSpec: map[string]any{
				"generateType":     "worker",
				"talosVersion":     "v1.13.7",
				"strategicPatches": []any{"machine:\n  sysctls:\n    vm.swappiness: \"10\"\n"},
			},
			wantClaim: true,
		},
		{
			name: "talosVersion change is claimed",
			desiredSpec: map[string]any{
				"generateType":     "worker",
				"talosVersion":     "v1.14.0",
				"strategicPatches": []any{"machine:\n  sysctls:\n    vm.swappiness: \"1\"\n"},
			},
			wantClaim: true,
		},
		{
			name: "hostname change is claimed",
			desiredSpec: map[string]any{
				"generateType": "worker",
				"talosVersion": "v1.13.7",
				"hostname":     map[string]any{"source": "MachineName"},
				"strategicPatches": []any{
					"machine:\n  sysctls:\n    vm.swappiness: \"1\"\n",
				},
			},
			wantClaim: true,
		},
		{
			name:        "identical specs claim nothing",
			desiredSpec: base,
			wantClaim:   false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			patch, ok, err := claimBootstrapTemplatePatch(templateRaw(t, base), templateRaw(t, tt.desiredSpec))
			require.NoError(t, err)
			assert.Equal(t, tt.wantClaim, ok)

			if !tt.wantClaim {
				return
			}

			var decoded map[string]any
			require.NoError(t, json.Unmarshal(patch, &decoded))

			spec, found := nestedMap(decoded, "spec", "template", "spec")
			require.True(t, found)
			assert.Equal(t, tt.desiredSpec, spec)
		})
	}
}

func TestClaimBootstrapTemplatePatchWrongKind(t *testing.T) {
	t.Parallel()

	raw, err := json.Marshal(map[string]any{
		"apiVersion": "bootstrap.cluster.x-k8s.io/v1beta1",
		"kind":       "KubeadmConfigTemplate",
		"spec":       map[string]any{"template": map[string]any{"spec": map[string]any{}}},
	})
	require.NoError(t, err)

	_, ok, err := claimBootstrapTemplatePatch(runtime.RawExtension{Raw: raw}, runtime.RawExtension{Raw: raw})
	require.NoError(t, err)
	assert.False(t, ok)
}
