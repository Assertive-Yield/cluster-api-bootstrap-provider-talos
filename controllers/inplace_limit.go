// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"fmt"
	"sync"
)

// Global limit on concurrent Talos in-place ApplyConfiguration calls.
// Shared by the UpdateMachine runtime hook and the TalosConfig
// UpdateInProgress controller path so MD workers and CACPPT CP updates
// cannot fan out applies across the fleet.
//
// Default is 1 (strictly serial). Configured once at process start via
// SetMaxConcurrentInPlaceApplies; not safe to resize under load.
var (
	inPlaceLimitMu   sync.Mutex
	inPlaceApplySlots chan struct{}
	maxConcurrentInPlaceApplies = 1
)

func init() {
	inPlaceApplySlots = make(chan struct{}, maxConcurrentInPlaceApplies)
}

// SetMaxConcurrentInPlaceApplies sets how many Talos ApplyConfiguration
// operations may run at once (default 1). Must be called at startup before
// any apply begins. Values < 1 are clamped to 1.
func SetMaxConcurrentInPlaceApplies(n int) {
	if n < 1 {
		n = 1
	}

	inPlaceLimitMu.Lock()
	defer inPlaceLimitMu.Unlock()

	maxConcurrentInPlaceApplies = n
	inPlaceApplySlots = make(chan struct{}, n)
}

// MaxConcurrentInPlaceApplies returns the configured limit.
func MaxConcurrentInPlaceApplies() int {
	inPlaceLimitMu.Lock()
	defer inPlaceLimitMu.Unlock()

	return maxConcurrentInPlaceApplies
}

// tryAcquireInPlaceApply attempts a non-blocking slot take. Used by the
// UpdateMachine hook so CAPI can poll/retry without holding the request.
func tryAcquireInPlaceApply() bool {
	select {
	case inPlaceApplySlots <- struct{}{}:
		return true
	default:
		return false
	}
}

// acquireInPlaceApply blocks until a slot is free or ctx is cancelled.
// Used by the synchronous TalosConfig UpdateInProgress controller path.
func acquireInPlaceApply(ctx context.Context) error {
	select {
	case inPlaceApplySlots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waiting for in-place apply slot: %w", ctx.Err())
	}
}

// releaseInPlaceApply frees a previously acquired slot.
func releaseInPlaceApply() {
	select {
	case <-inPlaceApplySlots:
	default:
		// should not happen; avoid panic if double-release
	}
}
