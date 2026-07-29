// Package syncx holds synchronization primitives that the standard sync package
// does not provide.
//
// It currently contains ScopedWaitGroup, a single-use wait group whose lifetime
// is split by an explicit submission scope. It exists for the "bypass window"
// pattern used by standards/worker: methods marked as bypass run directly on the
// caller's goroutine instead of the object's worker goroutine, so the owner needs
// to (a) announce that the object is ready to be touched from the outside,
// (b) close that announcement, and (c) wait for callers already inside before
// tearing the object down. A plain sync.WaitGroup cannot express (a) and (b):
// its Add is racy against Wait once the counter has reached zero.
//
// # State machine
//
// The three states move forward only; Begin after End is a no-op, so a
// ScopedWaitGroup is single-use and must not be reset or copied after first use.
//
//	              Begin()                    End()
//	waitNone ---------------> waitRun ---------------> waitEnded
//
//	state       Inc / Do          Wait(ctx)
//	---------   ---------------   ----------------------------
//	waitNone    false, rejected   ErrWaitNotEnded (immediate)
//	waitRun     true, accepted    ErrWaitNotEnded (immediate)
//	waitEnded   false, rejected   blocks until accepted work is done
//
// Wait deliberately refuses to run before End: waiting on a scope that can still
// accept work would return at an arbitrary moment and defeat the purpose.
//
// # Ordering guarantees
//
// State transitions and Inc share one mutex — that is what makes End a real
// barrier rather than a hint — and Done publishes through an atomic counter.
// Together they yield the two guarantees the bypass pattern relies on:
//
//   - Everything the owner does before Begin happens-before any Inc or Do that
//     returns true. This is why standards/worker assigns the managed object
//     first and calls Begin second: a bypass caller that is accepted is
//     guaranteed to observe the fully initialized object.
//   - Everything accepted work does before Done (or before Do's f returns)
//     happens-before Wait returning nil. Once Wait returns nil, no accepted work
//     is still running and destruction is safe.
//
// End alone gives no such guarantee about in-flight work; only Wait does.
//
// # No background goroutine
//
// Waiting is built on a counter plus a lazily created channel, not on
// sync.WaitGroup, so Wait never spawns a helper goroutine. This matters because
// Wait may give up on ctx while the work runs on: a sync.WaitGroup-based
// implementation strands one goroutine in wg.Wait per abandoned call, and
// standards/worker holds one ScopedWaitGroup per managed object. It also makes
// "already drained" observable, so Wait returns nil immediately for a group with
// nothing outstanding, even under an already-canceled ctx.
//
// # Usage
//
//	var wg syncx.ScopedWaitGroup
//	wg.Begin()          // scope open: work is accepted
//	defer func() {
//		wg.End()        // scope closed: further Inc/Do are rejected
//		_ = wg.Wait(ctx)
//	}()
//
//	// inline work, counted for the duration of the call
//	if !wg.Do(run) {
//		return errClosed
//	}
//
//	// or detached work, released manually
//	if wg.Inc() {
//		go func() {
//			defer wg.Done()
//			run()
//		}()
//	}
//
// Call Done exactly once per Inc that returned true; an unpaired Done panics
// the same way sync.WaitGroup does. A canceled ctx makes Wait return ctx.Err()
// without abandoning or canceling the work it was waiting for.
package syncx

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

// ErrWaitNotEnded is returned when Wait is called before the submission scope
// has been closed with End.
var ErrWaitNotEnded = errors.New("syncx: Wait called before End")

type waitState uint8

const (
	waitNone waitState = iota
	waitRun
	waitEnded
)

// ScopedWaitGroup is a single-use wait group with an explicit submission scope.
//
// Use it when submission may come from arbitrary goroutines but waiting must only
// start after submission has been shut off. Inc and Do accept work only between
// Begin and End; after End no further work is accepted and Wait can safely block
// until the accepted work drains. See the package doc for the state table,
// ordering guarantees and usage.
//
// The zero value is ready to use (state waitNone: work is rejected until Begin).
// A ScopedWaitGroup must not be copied after first use and cannot be reused —
// calling Begin again after End is a no-op.
type ScopedWaitGroup struct {
	mu    sync.Mutex
	state waitState

	// pending counts accepted work that has not finished. Inc must increment
	// under mu or it races End; Done decrements outside it, since Done is on
	// every bypass call's path.
	pending atomic.Int64

	// drained is created by the first Wait that actually has to block, and
	// closed by the Done that brings pending to zero.
	drained chan struct{}
}

// Begin opens the submission scope. It is a no-op unless this is the first call.
func (w *ScopedWaitGroup) Begin() {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.state == waitNone {
		w.state = waitRun
	}
}

// Do runs f as accepted work if the submission scope is open.
//
// f runs synchronously on the calling goroutine and is counted for the whole
// duration of the call, so a concurrent Wait cannot return while f is running.
// Use Do for work that finishes within the call; use Inc/Done for work that
// outlives it (a spawned goroutine, for example).
//
// It returns false without running f when called before Begin or after End.
// A panic from f propagates to the caller, and the internal counter is still
// released by a deferred Done.
func (w *ScopedWaitGroup) Do(f func()) bool {
	if !w.Inc() {
		return false
	}

	defer w.Done()
	f()
	return true
}

// Inc adds one accepted unit of work if the submission scope is open.
//
// Call Done exactly once for every Inc call that returns true.
func (w *ScopedWaitGroup) Inc() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.state == waitRun {
		w.pending.Add(1)
		return true
	}
	return false
}

// Done marks one accepted unit of work as complete.
//
// It panics on an unpaired call, the same way sync.WaitGroup does.
func (w *ScopedWaitGroup) Done() {
	n := w.pending.Add(-1)
	if n < 0 {
		panic("syncx: negative ScopedWaitGroup counter")
	}
	if n > 0 {
		return
	}

	// Hit zero: a Wait may be parked on drained. drained only exists after
	// waitEnded, and pending only decreases from there, so reaching zero — and
	// this close — happens at most once.
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.drained != nil {
		close(w.drained)
		w.drained = nil
	}
}

// End closes the submission scope. After End returns, Inc and Do return false
// and no new work is added.
func (w *ScopedWaitGroup) End() {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.state == waitRun {
		w.state = waitEnded
	}
}

// Wait blocks until all accepted work is done or ctx is canceled.
//
// Wait must be called after End; otherwise it returns ErrWaitNotEnded
// immediately without blocking. Returning ctx.Err() means the wait gave up, not
// that the work stopped: nothing is canceled on the accepted work's behalf. When
// the work and ctx finish at the same time, nil wins — Wait re-checks completion
// before reporting ctx.Err().
//
// Wait does not consume the group: it may be called more than once and from
// several goroutines. Giving up on ctx leaves nothing behind — no helper
// goroutine keeps running on an abandoned Wait's behalf.
func (w *ScopedWaitGroup) Wait(ctx context.Context) error {
	w.mu.Lock()
	if w.state != waitEnded {
		w.mu.Unlock()
		return ErrWaitNotEnded
	}
	if w.pending.Load() == 0 {
		// Nothing outstanding: no channel to allocate, and ctx cannot lose
		w.mu.Unlock()
		return nil
	}
	if w.drained == nil {
		w.drained = make(chan struct{})
	}
	drained := w.drained
	w.mu.Unlock()

	select {
	case <-drained:
		return nil
	case <-ctx.Done():
		select {
		case <-drained:
			return nil
		default:
		}
		return ctx.Err()
	}
}
