// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInPlaceApplySemaphoreSerializes(t *testing.T) {
	// Isolate from other tests that may leave slots filled.
	SetMaxConcurrentInPlaceApplies(1)
	t.Cleanup(func() { SetMaxConcurrentInPlaceApplies(1) })

	require.True(t, tryAcquireInPlaceApply(), "first acquire should succeed")
	assert.False(t, tryAcquireInPlaceApply(), "second acquire must block when max=1")

	releaseInPlaceApply()
	require.True(t, tryAcquireInPlaceApply(), "after release acquire succeeds again")
	releaseInPlaceApply()
}

func TestInPlaceApplySemaphoreAllowsConfiguredConcurrency(t *testing.T) {
	SetMaxConcurrentInPlaceApplies(2)
	t.Cleanup(func() { SetMaxConcurrentInPlaceApplies(1) })

	require.True(t, tryAcquireInPlaceApply())
	require.True(t, tryAcquireInPlaceApply())
	assert.False(t, tryAcquireInPlaceApply())

	releaseInPlaceApply()
	require.True(t, tryAcquireInPlaceApply())
	releaseInPlaceApply()
	releaseInPlaceApply()
}
