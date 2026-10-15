package last

import (
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type lifecycleLast struct {
	do, vip func(func())
	idle    func() bool
}

func newLifecycleLast(vip bool) lifecycleLast {
	if vip {
		l := NewVip()
		return lifecycleLast{l.Do, l.DoVip, func() bool {
			l.mu.Lock()
			defer l.mu.Unlock()
			return !l.worker && l.vip == nil && l.normal == nil
		}}
	}
	l := New()
	return lifecycleLast{l.Do, l.Do, func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		return !l.worker && l.job == nil
	}}
}

func waitLifecycleIdle(t *testing.T, idle func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for !idle() {
		if time.Now().After(deadline) {
			t.Fatal("worker did not retire or left pending work")
		}
		runtime.Gosched()
	}
}

func TestLastGoexitQueuedBeforeAndAfter(t *testing.T) {
	for _, vip := range []bool{false, true} {
		name := "last"
		if vip {
			name = "vip"
		}
		t.Run(name, func(t *testing.T) {
			l := newLifecycleLast(vip)
			started, release, exiting := make(chan struct{}), make(chan struct{}), make(chan struct{})
			l.do(func() {
				defer close(exiting)
				close(started)
				<-release
				runtime.Goexit()
			})
			waitClosed(t, started, "Goexit task start")
			var overwritten atomic.Bool
			l.do(func() { overwritten.Store(true) })
			before := make(chan struct{})
			l.vip(func() { close(before) })
			close(release)
			waitClosed(t, exiting, "Goexit defers")
			waitClosed(t, before, "work queued before Goexit")
			waitLifecycleIdle(t, l.idle)
			if overwritten.Load() {
				t.Fatal("superseded task executed")
			}
			after := make(chan struct{})
			l.do(func() { close(after) })
			waitClosed(t, after, "work submitted after worker retirement")
			waitLifecycleIdle(t, l.idle)
		})
	}
}

func TestVipLastGoexitPreservesSlotPriority(t *testing.T) {
	l := newLifecycleLast(true)
	started, release := make(chan struct{}), make(chan struct{})
	l.do(func() { close(started); <-release; runtime.Goexit() })
	waitClosed(t, started, "blocking task")
	order := make(chan string, 4)
	l.do(func() { order <- "discarded-normal" })
	l.vip(func() { order <- "discarded-vip" })
	l.vip(func() { order <- "vip" })
	finished := make(chan struct{})
	l.do(func() { order <- "normal"; close(finished) })
	close(release)
	waitClosed(t, finished, "replacement worker's normal task")
	waitLifecycleIdle(t, l.idle)
	close(order)
	var got []string
	for item := range order {
		got = append(got, item)
	}
	if !slices.Equal(got, []string{"vip", "normal"}) {
		t.Fatalf("Goexit changed VIP override/priority rules: %v", got)
	}
}

func TestLastPanicHandlerGoexitDoesNotStrandWork(t *testing.T) {
	for _, vip := range []bool{false, true} {
		var do func(func())
		var idle func() bool
		handler := WithPanicHandler(func(any) { runtime.Goexit() })
		if vip {
			l := NewVip(handler)
			do = l.DoVip
			idle = func() bool { l.mu.Lock(); defer l.mu.Unlock(); return !l.worker }
		} else {
			l := New(handler)
			do = l.Do
			idle = func() bool { l.mu.Lock(); defer l.mu.Unlock(); return !l.worker }
		}
		started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		do(func() { close(started); <-release; panic("handled") })
		waitClosed(t, started, "panicking task")
		do(func() { close(done) })
		close(release)
		waitClosed(t, done, "work queued before panic-handler Goexit")
		waitLifecycleIdle(t, idle)
	}
}

func TestLastSubmissionRacesWorkerExit(t *testing.T) {
	for _, vip := range []bool{false, true} {
		l := newLifecycleLast(vip)
		var inFlight atomic.Int32
		var overlap atomic.Bool
		enter := func() {
			if inFlight.Add(1) != 1 {
				overlap.Store(true)
			}
		}
		for round := range 128 {
			start, race := make(chan struct{}), make(chan struct{})
			l.do(func() {
				enter()
				defer inFlight.Add(-1)
				close(start)
				<-race
				if round%2 == 0 {
					runtime.Goexit()
				}
			})
			waitClosed(t, start, "round start")
			var submitters sync.WaitGroup
			for worker := range 4 {
				submitters.Go(func() {
					<-race
					for i := range 8 {
						submit := l.do
						if vip && (worker+i)%2 == 0 {
							submit = l.vip
						}
						submit(func() {
							enter()
							defer inFlight.Add(-1)
							runtime.Gosched()
						})
					}
				})
			}
			close(race)
			submitters.Wait()
			final := make(chan struct{})
			l.vip(func() { enter(); defer inFlight.Add(-1); close(final) })
			waitClosed(t, final, "last accepted submission")
			waitLifecycleIdle(t, l.idle)
		}
		if overlap.Load() || inFlight.Load() != 0 {
			t.Fatal("worker replacement overlapped execution")
		}
	}
}

func TestLastRepeatedGoexitRetiresWorkers(t *testing.T) {
	before := runtime.NumGoroutine()
	for range 64 {
		for _, vip := range []bool{false, true} {
			l := newLifecycleLast(vip)
			exiting := make(chan struct{})
			l.do(func() { defer close(exiting); runtime.Goexit() })
			waitClosed(t, exiting, "Goexit")
			waitLifecycleIdle(t, l.idle)
		}
	}
	deadline := time.Now().Add(waitTimeout)
	for runtime.NumGoroutine() > before+1 && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if got := runtime.NumGoroutine(); got > before+1 {
		t.Fatalf("goroutines did not retire: before=%d after=%d", before, got)
	}
}
