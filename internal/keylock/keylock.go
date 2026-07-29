// Package keylock provides a reference-counted keyed mutex: critical sections
// on the same key are mutually exclusive, different keys never contend.
package keylock

import "sync"

// Map is a keyed mutex. Entries are created on demand and dropped once the last
// holder unlocks, so an idle Map retains no memory.
//
// The zero value is not usable; call New.
type Map[K comparable] struct {
	mu sync.Mutex
	m  map[K]*entry
}

type entry struct {
	mu   sync.Mutex
	refs int
}

// New creates an empty Map.
func New[K comparable]() *Map[K] {
	return &Map[K]{m: make(map[K]*entry)}
}

// Lock acquires the mutex for key and returns its unlock function, which must be
// called exactly once. Typical use:
//
//	defer m.Lock(k)()
func (m *Map[K]) Lock(key K) func() {
	m.mu.Lock()
	e, ok := m.m[key]
	if !ok {
		e = &entry{}
		m.m[key] = e
	}
	// refs is bumped before waiting on e.mu so the entry cannot be dropped
	// out from under a waiter.
	e.refs++
	m.mu.Unlock()

	e.mu.Lock()

	return func() {
		e.mu.Unlock()

		m.mu.Lock()
		e.refs--
		if e.refs == 0 {
			delete(m.m, key)
		}
		m.mu.Unlock()
	}
}

// Len returns the number of keys currently held or waited on. Intended for tests
// and diagnostics.
func (m *Map[K]) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.m)
}
