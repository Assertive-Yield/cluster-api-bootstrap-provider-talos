// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	capiv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
)

// templateRevisionWithHashRE extracts the generation from content-addressed
// infra-style names: {cluster}-{pool}-v{generation}-{hash8}.
// templateRevisionPlainRE matches the stable bootstrap form:
// {cluster}-{pool}-v{generation} (mutable TalosConfigTemplate names).
//
// A generation change means the operator wants a rolling recreate; a hash-only
// or content-only change is claimed for in-place update.
var (
	templateRevisionWithHashRE = regexp.MustCompile(`-v([^-]+)-[0-9a-f]{8}$`)
	templateRevisionPlainRE    = regexp.MustCompile(`-v([^-]+)$`)
)

// templateRevision returns the generation/revision embedded in a template
// name, or "" if the name does not follow the convention (then generation
// gating is skipped and only content comparison applies).
func templateRevision(name string) string {
	if m := templateRevisionWithHashRE.FindStringSubmatch(name); len(m) == 2 {
		return m[1]
	}

	if m := templateRevisionPlainRE.FindStringSubmatch(name); len(m) == 2 {
		return m[1]
	}

	return ""
}

// generationsDiffer reports whether current and desired bootstrap template
// names encode different pool generations. Empty/unparseable revisions are
// treated as equal so non-convention names still get content-based claims.
func generationsDiffer(currentName, desiredName string) bool {
	cur := templateRevision(currentName)
	des := templateRevision(desiredName)

	if cur == "" || des == "" {
		return false
	}

	return cur != des
}

// claimBootstrapTemplatePatch computes a JSON merge patch that rewrites the
// BootstrapConfigTemplate's full spec.template.spec to the desired content,
// or returns ok=false when there is no content diff (CAPI then decides based
// on remaining object equality — typically a no-op move or a roll driven by
// infra template changes).
//
// Generation/revision gating is handled by the caller (CanUpdateMachineSet):
// when generations differ the extension deliberately leaves a residual
// MachineSet mismatch so CAPI falls back to rolling recreate.
func claimBootstrapTemplatePatch(current, desired runtime.RawExtension) ([]byte, bool, error) {
	currentObj, err := rawToUnstructured(current)
	if err != nil {
		return nil, false, fmt.Errorf("failed to parse current BootstrapConfigTemplate: %w", err)
	}

	desiredObj, err := rawToUnstructured(desired)
	if err != nil {
		return nil, false, fmt.Errorf("failed to parse desired BootstrapConfigTemplate: %w", err)
	}

	if currentObj.GetKind() != "TalosConfigTemplate" || desiredObj.GetKind() != "TalosConfigTemplate" {
		return nil, false, nil
	}

	currentSpec, currentOK := nestedMap(currentObj.Object, "spec", "template", "spec")
	desiredSpec, desiredOK := nestedMap(desiredObj.Object, "spec", "template", "spec")

	if !currentOK || !desiredOK {
		return nil, false, nil
	}

	if reflect.DeepEqual(currentSpec, desiredSpec) {
		return nil, false, nil
	}

	// Full spec rewrite: UpdateMachine re-renders the complete machine config
	// from the desired TalosConfig, so any TalosConfigTemplate field is safe
	// to claim (instance-type / disk / image changes live on the infra
	// template, which this extension never claims — those still roll).
	patch, err := json.Marshal(map[string]any{
		"spec": map[string]any{
			"template": map[string]any{
				"spec": desiredSpec,
			},
		},
	})
	if err != nil {
		return nil, false, err
	}

	return patch, true, nil
}

// claimKubernetesVersionPatch claims a MachineSet template Kubernetes version
// change for in-place update. CABPT re-renders machine config from
// Machine.Spec.Version (kubelet / control-plane component images) and applies
// it over the Talos API — no Machine recreate.
//
// Returns ok=false when current and desired versions are equal (including both
// empty).
func claimKubernetesVersionPatch(current, desired capiv1.MachineSet) ([]byte, bool, error) {
	cur := current.Spec.Template.Spec.Version
	des := desired.Spec.Template.Spec.Version

	if cur == des {
		return nil, false, nil
	}

	patch, err := json.Marshal(map[string]any{
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"version": des,
				},
			},
		},
	})
	if err != nil {
		return nil, false, err
	}

	return patch, true, nil
}

// forceRollMachineSetPatch is applied to the *in-memory* CanUpdateMachineSet
// request only (never written to the cluster). It introduces a residual
// MachineSpec.version mismatch so CAPI's coverage check fails and falls back
// to a rolling recreate when pool generation changes.
func forceRollMachineSetPatch() ([]byte, error) {
	return json.Marshal(map[string]any{
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					// Sentinel that will never equal the desired Machine version.
					"version": "__force-generation-rollout__",
				},
			},
		},
	})
}

func rawToUnstructured(raw runtime.RawExtension) (*unstructured.Unstructured, error) {
	if obj, ok := raw.Object.(*unstructured.Unstructured); ok && obj != nil {
		return obj, nil
	}

	if raw.Raw == nil {
		return nil, fmt.Errorf("raw extension carries no data")
	}

	u := &unstructured.Unstructured{}
	if err := u.UnmarshalJSON(raw.Raw); err != nil {
		return nil, err
	}

	return u, nil
}

func nestedMap(obj map[string]any, fields ...string) (map[string]any, bool) {
	m, ok, err := unstructured.NestedMap(obj, fields...)
	if err != nil || !ok {
		return nil, false
	}

	return m, true
}
