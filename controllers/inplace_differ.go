// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"encoding/json"
	"fmt"
	"reflect"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

// strategicPatchesField is the single TalosConfig spec field the in-place
// update path knows how to actuate (by re-rendering the full machine config
// and applying it over the Talos API). This predicate is shared by the
// CanUpdateMachineSet claim logic and the UpdateMachine applier so the two
// can never drift apart: anything outside this field is never claimed and,
// if encountered by the applier, fails loudly.
const strategicPatchesField = "strategicPatches"

// talosConfigTemplateSpecsDiffOnlyInStrategicPatches reports whether the two
// TalosConfigTemplate objects' spec.template.spec differ exclusively in
// strategicPatches. Returns (desiredPatches, true) when the claim can be made.
func talosConfigTemplateSpecsDiffOnlyInStrategicPatches(current, desired map[string]any) ([]any, bool) {
	currentSpec, currentOK := nestedMap(current, "spec", "template", "spec")
	desiredSpec, desiredOK := nestedMap(desired, "spec", "template", "spec")

	if !currentOK || !desiredOK {
		return nil, false
	}

	currentStripped := withoutField(currentSpec, strategicPatchesField)
	desiredStripped := withoutField(desiredSpec, strategicPatchesField)

	if !reflect.DeepEqual(currentStripped, desiredStripped) {
		return nil, false
	}

	if reflect.DeepEqual(currentSpec[strategicPatchesField], desiredSpec[strategicPatchesField]) {
		// no diff at all — nothing to claim
		return nil, false
	}

	desiredPatches, _ := desiredSpec[strategicPatchesField].([]any)

	return desiredPatches, true
}

// claimBootstrapTemplatePatch computes the JSON merge patch for the
// BootstrapConfigTemplate covering exactly the strategicPatches change, or
// returns ok=false when the diff is outside the claimable surface (CAPI then
// falls back to a rolling update).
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

	desiredPatches, ok := talosConfigTemplateSpecsDiffOnlyInStrategicPatches(currentObj.Object, desiredObj.Object)
	if !ok {
		return nil, false, nil
	}

	patch, err := json.Marshal(map[string]any{
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					strategicPatchesField: desiredPatches,
				},
			},
		},
	})
	if err != nil {
		return nil, false, err
	}

	return patch, true, nil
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

func withoutField(m map[string]any, field string) map[string]any {
	out := make(map[string]any, len(m))

	for k, v := range m {
		if k == field {
			continue
		}

		out[k] = v
	}

	return out
}
