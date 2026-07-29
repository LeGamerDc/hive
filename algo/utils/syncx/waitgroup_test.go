package syncx

import (
	"context"
	"errors"
	stdsync "sync"
	"sync/atomic"
	"testing"
)

func TestScopedWaitGroupConcurrentIncWait(t *testing.T) {
	const workers = 128

	var wg ScopedWaitGroup
	wg.Begin()

	release := make(chan struct{})
	var submitted stdsync.WaitGroup
	submitted.Add(workers)

	var rejected atomic.Int64
	var ran atomic.Int64
	for range workers {
		go func() {
			if !wg.Inc() {
				rejected.Add(1)
				submitted.Done()
				return
			}

			submitted.Done()
			<-release
			ran.Add(1)
			wg.Done()
		}()
	}

	submitted.Wait()
	wg.End()

	if got := rejected.Load(); got != 0 {
		t.Fatalf("rejected work = %d, want 0", got)
	}

	close(release)
	if err := wg.Wait(context.Background()); err != nil {
		t.Fatalf("Wait() error = %v, want nil", err)
	}
	if got := ran.Load(); got != workers {
		t.Fatalf("ran work = %d, want %d", got, workers)
	}
}

func TestScopedWaitGroupDo(t *testing.T) {
	var wg ScopedWaitGroup

	var ran atomic.Int64
	if wg.Do(func() { ran.Add(1) }) {
		t.Fatal("Do() before Begin = true, want false")
	}

	wg.Begin()
	if !wg.Do(func() { ran.Add(1) }) {
		t.Fatal("Do() during scope = false, want true")
	}
	wg.End()

	if wg.Do(func() { ran.Add(1) }) {
		t.Fatal("Do() after End = true, want false")
	}
	if got := ran.Load(); got != 1 {
		t.Fatalf("ran count = %d, want 1", got)
	}
	if err := wg.Wait(context.Background()); err != nil {
		t.Fatalf("Wait() error = %v, want nil", err)
	}
}

func TestScopedWaitGroupRejectsWorkOutsideScopeAndDoesNotReuse(t *testing.T) {
	var wg ScopedWaitGroup

	if wg.Inc() {
		t.Fatal("Inc() before Begin = true, want false")
	}

	wg.Begin()
	if !wg.Inc() {
		t.Fatal("Inc() during scope = false, want true")
	}
	wg.Done()
	wg.End()

	if wg.Inc() {
		t.Fatal("Inc() after End = true, want false")
	}

	wg.Begin()
	if wg.Inc() {
		t.Fatal("Inc() after second Begin = true, want false")
	}

	if err := wg.Wait(context.Background()); err != nil {
		t.Fatalf("Wait() error = %v, want nil", err)
	}
}

func TestScopedWaitGroupWaitBeforeEnd(t *testing.T) {
	var wg ScopedWaitGroup

	if err := wg.Wait(context.Background()); !errors.Is(err, ErrWaitNotEnded) {
		t.Fatalf("Wait() before Begin error = %v, want %v", err, ErrWaitNotEnded)
	}

	wg.Begin()
	if err := wg.Wait(context.Background()); !errors.Is(err, ErrWaitNotEnded) {
		t.Fatalf("Wait() before End error = %v, want %v", err, ErrWaitNotEnded)
	}

	wg.End()
	if err := wg.Wait(context.Background()); err != nil {
		t.Fatalf("Wait() after End error = %v, want nil", err)
	}
}

func TestScopedWaitGroupWaitContextCanceled(t *testing.T) {
	var wg ScopedWaitGroup
	wg.Begin()
	if !wg.Inc() {
		t.Fatal("Inc() during scope = false, want true")
	}
	wg.End()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := wg.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait() error = %v, want %v", err, context.Canceled)
	}

	wg.Done()
	if err := wg.Wait(context.Background()); err != nil {
		t.Fatalf("Wait() after Done error = %v, want nil", err)
	}
}
