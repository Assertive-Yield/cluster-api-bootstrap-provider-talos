// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"sync"
	"time"
)

type inPlacePhase string

const (
	inPlaceRunning   inPlacePhase = "Running"
	inPlaceCompleted inPlacePhase = "Completed"
	inPlaceFailed    inPlacePhase = "Failed"

	// inPlaceMaxAttempts bounds retries of a failing apply for the same
	// machine+config generation; once exhausted the UpdateMachine hook
	// reports Failure so CAPI surfaces it instead of retrying forever.
	inPlaceMaxAttempts = 3
)

type inPlaceState struct {
	phase       inPlacePhase
	message     string
	attempts    int
	lastUpdated time.Time
}

// inPlaceStateTracker tracks in-flight in-place updates per machine.
// UpdateMachine is invoked repeatedly by CAPI; the tracker bridges those
// polls to the single background apply goroutine.
type inPlaceStateTracker struct {
	mu     sync.Mutex
	states map[string]*inPlaceState
}

func newInPlaceStateTracker() *inPlaceStateTracker {
	return &inPlaceStateTracker{states: map[string]*inPlaceState{}}
}

func (t *inPlaceStateTracker) get(key string) *inPlaceState {
	t.mu.Lock()
	defer t.mu.Unlock()

	s, ok := t.states[key]
	if !ok {
		return nil
	}

	copied := *s

	return &copied
}

// startAttempt transitions the key to Running and returns the attempt number.
// The second return is false when the attempt budget is exhausted.
func (t *inPlaceStateTracker) startAttempt(key string) (int, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	s, ok := t.states[key]
	if !ok {
		s = &inPlaceState{}
		t.states[key] = s
	}

	if s.attempts >= inPlaceMaxAttempts {
		return s.attempts, false
	}

	s.attempts++
	s.phase = inPlaceRunning
	s.message = ""
	s.lastUpdated = time.Now()

	return s.attempts, true
}

func (t *inPlaceStateTracker) setCompleted(key string) {
	t.set(key, inPlaceCompleted, "")
}

func (t *inPlaceStateTracker) setFailed(key, message string) {
	t.set(key, inPlaceFailed, message)
}

func (t *inPlaceStateTracker) set(key string, phase inPlacePhase, message string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if s, ok := t.states[key]; ok {
		s.phase = phase
		s.message = message
		s.lastUpdated = time.Now()
	}
}

func (t *inPlaceStateTracker) delete(key string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	delete(t.states, key)
}
