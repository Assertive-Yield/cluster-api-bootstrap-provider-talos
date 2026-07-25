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
)

func templateRaw(t *testing.T, spec map[string]any) runtime.RawExtension {
	t.Helper()

	raw, err := json.Marshal(map[string]any{
		"apiVersion": "bootstrap.cluster.x-k8s.io/v1alpha3",
		"kind":       "TalosConfigTemplate",
		"metadata":   map[string]any{"name": "test"},
		"spec": map[string]any{
			"template": map[string]any{
				"spec": spec,
			},
		},
	})
	require.NoError(t, err)

	return runtime.RawExtension{Raw: raw}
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
			name: "talosVersion change is not claimed",
			desiredSpec: map[string]any{
				"generateType":     "worker",
				"talosVersion":     "v1.14.0",
				"strategicPatches": []any{"machine:\n  sysctls:\n    vm.swappiness: \"10\"\n"},
			},
			wantClaim: false,
		},
		{
			name: "generateType change is not claimed",
			desiredSpec: map[string]any{
				"generateType":     "controlplane",
				"talosVersion":     "v1.13.7",
				"strategicPatches": []any{"machine:\n  sysctls:\n    vm.swappiness: \"10\"\n"},
			},
			wantClaim: false,
		},
		{
			name: "configPatches change is not claimed",
			desiredSpec: map[string]any{
				"generateType":     "worker",
				"talosVersion":     "v1.13.7",
				"strategicPatches": []any{"machine:\n  sysctls:\n    vm.swappiness: \"10\"\n"},
				"configPatches":    []any{map[string]any{"op": "replace", "path": "/machine/time", "value": map[string]any{}}},
			},
			wantClaim: false,
		},
		{
			name:        "identical specs claim nothing",
			desiredSpec: base,
			wantClaim:   false,
		},
		{
			name: "strategicPatches removal is claimed",
			desiredSpec: map[string]any{
				"generateType": "worker",
				"talosVersion": "v1.13.7",
			},
			wantClaim: true,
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

			// the patch must cover exactly spec.template.spec.strategicPatches
			var decoded map[string]any
			require.NoError(t, json.Unmarshal(patch, &decoded))

			spec, found := nestedMap(decoded, "spec", "template", "spec")
			require.True(t, found)
			assert.Len(t, spec, 1)
			assert.Contains(t, spec, "strategicPatches")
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
