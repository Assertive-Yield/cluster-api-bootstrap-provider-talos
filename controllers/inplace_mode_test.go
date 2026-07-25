// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	machineapi "github.com/siderolabs/talos/pkg/machinery/api/machine"
)

func TestParseInPlaceApplyMode(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		in   string
		want machineapi.ApplyConfigurationRequest_Mode
	}{
		{"", machineapi.ApplyConfigurationRequest_AUTO},
		{"auto", machineapi.ApplyConfigurationRequest_AUTO},
		{"AUTO", machineapi.ApplyConfigurationRequest_AUTO},
		{"no-reboot", machineapi.ApplyConfigurationRequest_NO_REBOOT},
		{"noreboot", machineapi.ApplyConfigurationRequest_NO_REBOOT},
		{"reboot", machineapi.ApplyConfigurationRequest_REBOOT},
		{"staged", machineapi.ApplyConfigurationRequest_STAGED},
	} {
		t.Run(tt.in, func(t *testing.T) {
			t.Parallel()

			got, err := ParseInPlaceApplyMode(tt.in)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}

	_, err := ParseInPlaceApplyMode("bogus")
	assert.Error(t, err)
}
