package svclife_test

import (
	"reflect"
	"sync"
	"testing"
	"time"
)

type eventRecorder struct {
	mu     sync.Mutex
	events []string
}

func (r *eventRecorder) record(event string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event)
}

func (r *eventRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

func (r *eventRecorder) require(t *testing.T, want []string) {
	t.Helper()
	got := r.snapshot()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("events mismatch:\n got: %v\nwant: %v", got, want)
	}
}

func waitClosed(t *testing.T, ch <-chan struct{}, timeout time.Duration, name string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatalf("timeout waiting for %s", name)
	}
}

func waitValue[T any](t *testing.T, ch <-chan T, timeout time.Duration, name string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(timeout):
		t.Fatalf("timeout waiting for %s", name)
		var zero T
		return zero
	}
}

func requireNotClosed(t *testing.T, ch <-chan struct{}, name string) {
	t.Helper()
	select {
	case <-ch:
		t.Fatalf("%s unexpectedly closed", name)
	default:
	}
}
