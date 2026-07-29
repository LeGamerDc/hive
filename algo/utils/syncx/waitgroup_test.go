package syncx

import (
	"context"
	"errors"
	"runtime"
	stdsync "sync"
	"sync/atomic"
	"testing"
	"time"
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

	// nil wins once the work has drained, even under a long-canceled ctx
	if err := wg.Wait(ctx); err != nil {
		t.Fatalf("Wait() drained with canceled ctx error = %v, want nil", err)
	}
}

// TestScopedWaitGroupWaitLeavesNoGoroutine: abandoning a Wait must not strand a
// goroutine.
//
// The old implementation spawned one goroutine per Wait to block on
// sync.WaitGroup.Wait. When ctx canceled, Wait returned but that goroutine
// lingered until the work actually finished — one stranded per abandoned call,
// and standards/worker holds one ScopedWaitGroup per managed object.
func TestScopedWaitGroupWaitLeavesNoGoroutine(t *testing.T) {
	var wg ScopedWaitGroup
	wg.Begin()
	if !wg.Inc() {
		t.Fatal("Inc() during scope = false, want true")
	}
	wg.End()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	before := runtime.NumGoroutine()
	for range 200 {
		if err := wg.Wait(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Wait() error = %v, want %v", err, context.Canceled)
		}
	}
	runtime.Gosched()
	if after := runtime.NumGoroutine(); after > before+2 {
		t.Fatalf("goroutines leaked by abandoned Wait: before=%d after=%d", before, after)
	}

	// The work is still in flight: abandoning Wait does not cancel it
	wg.Done()
	if err := wg.Wait(context.Background()); err != nil {
		t.Fatalf("Wait() after Done error = %v, want nil", err)
	}
}

// TestScopedWaitGroupConcurrentWait: Wait is callable from several goroutines at once
func TestScopedWaitGroupConcurrentWait(t *testing.T) {
	const waiters = 32

	var wg ScopedWaitGroup
	wg.Begin()
	if !wg.Inc() {
		t.Fatal("Inc() during scope = false, want true")
	}
	wg.End()

	var started stdsync.WaitGroup
	var finished stdsync.WaitGroup
	started.Add(waiters)
	finished.Add(waiters)

	errs := make(chan error, waiters)
	for range waiters {
		go func() {
			defer finished.Done()
			started.Done()
			errs <- wg.Wait(context.Background())
		}()
	}

	started.Wait()
	wg.Done()
	finished.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Wait() error = %v, want nil", err)
		}
	}
}

// TestScopedWaitGroupDoPanicReleasesCounter: a panic from f must still release the
// counter, or one panic hangs Wait forever.
func TestScopedWaitGroupDoPanicReleasesCounter(t *testing.T) {
	var wg ScopedWaitGroup
	wg.Begin()

	func() {
		defer func() {
			if r := recover(); r != "boom" {
				t.Errorf("recover() = %v, want boom", r)
			}
		}()
		wg.Do(func() { panic("boom") })
	}()

	wg.End()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := wg.Wait(ctx); err != nil {
		t.Fatalf("Wait() after panicking Do error = %v, want nil", err)
	}
}

// TestScopedWaitGroupUnpairedDonePanics: an extra Done must blow up immediately
// rather than drive the counter negative and let a later Wait return early.
func TestScopedWaitGroupUnpairedDonePanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("unpaired Done() did not panic")
		}
	}()

	var wg ScopedWaitGroup
	wg.Begin()
	wg.Done()
}

// TestScopedWaitGroupWaitBlocksUntilWorkDone: Wait really blocks until work finishes
func TestScopedWaitGroupWaitBlocksUntilWorkDone(t *testing.T) {
	var wg ScopedWaitGroup
	wg.Begin()
	if !wg.Inc() {
		t.Fatal("Inc() during scope = false, want true")
	}
	wg.End()

	var workDone atomic.Bool
	waitReturned := make(chan error, 1)
	go func() { waitReturned <- wg.Wait(context.Background()) }()

	select {
	case err := <-waitReturned:
		t.Fatalf("Wait() returned %v before work finished", err)
	case <-time.After(50 * time.Millisecond):
	}

	workDone.Store(true)
	wg.Done()

	select {
	case err := <-waitReturned:
		if err != nil {
			t.Fatalf("Wait() error = %v, want nil", err)
		}
		if !workDone.Load() {
			t.Fatal("Wait() returned without observing the completed work")
		}
	case <-time.After(time.Second):
		t.Fatal("Wait() did not return after Done")
	}
}

// =============================================================================
// Benchmarks: ScopedWaitGroup sits on standards/worker's per-request bypass path
// =============================================================================

func BenchmarkScopedWaitGroupDo(b *testing.B) {
	var wg ScopedWaitGroup
	wg.Begin()
	defer func() {
		wg.End()
		_ = wg.Wait(context.Background())
	}()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		wg.Do(func() {})
	}
}

func BenchmarkScopedWaitGroupDoParallel(b *testing.B) {
	var wg ScopedWaitGroup
	wg.Begin()
	defer func() {
		wg.End()
		_ = wg.Wait(context.Background())
	}()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			wg.Do(func() {})
		}
	})
}

func BenchmarkScopedWaitGroupIncDone(b *testing.B) {
	var wg ScopedWaitGroup
	wg.Begin()
	defer func() {
		wg.End()
		_ = wg.Wait(context.Background())
	}()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if wg.Inc() {
			wg.Done()
		}
	}
}
