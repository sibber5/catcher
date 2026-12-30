// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package relay

import (
	"sync"
	"time"
)

// LatestSlot is a mutex-guarded O(1) single-item slot implementing drop-oldest
// overwrite semantics and age-based stale rejection on take.
type LatestSlot[T any] struct {
	mu        sync.Mutex
	item      T
	fetchedAt time.Time
	hasItem   bool
}

// Put stores item with its fetch timestamp, overwriting any unconsumed item.
// It returns true if a previous unconsumed item was replaced and dropped.
func (s *LatestSlot[T]) Put(item T, fetchedAt time.Time) (droppedOld bool) {
	s.mu.Lock()
	droppedOld = s.hasItem
	s.item = item
	s.fetchedAt = fetchedAt
	s.hasItem = true
	s.mu.Unlock()
	return droppedOld
}

// TakeFresh removes and returns the stored item if present and not older than
// maxAge relative to now. If the slot is empty it returns (zero, false, false).
// If the stored item exceeds maxAge it is discarded and (zero, false, true) is
// returned.
func (s *LatestSlot[T]) TakeFresh(now time.Time, maxAge time.Duration) (item T, ok bool, droppedStale bool) {
	s.mu.Lock()
	if !s.hasItem {
		s.mu.Unlock()
		return item, false, false
	}

	val := s.item
	ts := s.fetchedAt
	var zero T
	s.item = zero
	s.fetchedAt = time.Time{}
	s.hasItem = false
	s.mu.Unlock()

	if now.Sub(ts) > maxAge {
		return zero, false, true
	}
	return val, true, false
}
