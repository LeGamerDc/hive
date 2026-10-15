package syncx

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"
)

// Observing Done lets the test know Wait reached its blocking select, without
// relying on sleeps or inspecting pending/drained implementation fields.
type observeWaitContext struct {
	context.Context
	entered chan struct{}
	once    sync.Once
}

func (c *observeWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Done()
}

func waitLifecycleSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func TestScopedWaitGroupDoneRacingNewAcceptedWork(t *testing.T) {
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	for iteration := range 100 {
		var w ScopedWaitGroup
		w.Begin()
		if !w.Inc() {
			t.Fatal("initial work rejected")
		}
		// The mutex is only a scheduling gate. State changes all use public API.
		w.mu.Lock()
		started, firstDone := make(chan struct{}), make(chan struct{})
		go func() {
			close(started)
			w.Done()
			close(firstDone)
		}()
		waitLifecycleSignal(t, started, "first completion to start")
		runtime.Gosched()
		w.mu.Unlock()
		if !w.Inc() {
			t.Fatal("second work rejected while scope open")
		}
		w.End()
		ctx, cancel := context.WithCancel(context.Background())
		observed := &observeWaitContext{Context: ctx, entered: make(chan struct{})}
		result := make(chan error, 1)
		go func() { result <- w.Wait(observed) }()
		waitLifecycleSignal(t, observed.entered, "Wait to attach")
		waitLifecycleSignal(t, firstDone, "first completion")
		// Exactly one accepted task is unfinished. Canceling is deterministic:
		// completion must not win until that second task actually calls Done.
		cancel()
		err := <-result
		w.Done()
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("iteration %d: Wait returned %v with second task unfinished", iteration, err)
		}
		if err := w.Wait(context.Background()); err != nil {
			t.Fatalf("drained Wait: %v", err)
		}
	}
}

func TestScopedWaitGroupEndBeforeBeginIsTerminal(t *testing.T) {
	var w ScopedWaitGroup
	w.End()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := w.Wait(ctx); err != nil {
		t.Fatalf("End before Begin must produce a closed empty group: %v", err)
	}
	w.Begin()
	if w.Inc() {
		w.Done()
		t.Fatal("Begin reopened a terminated group")
	}
	if w.Do(func() { t.Error("closed group executed work") }) {
		t.Fatal("Do accepted work after terminal End")
	}
	w.End()
	if err := w.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestScopedWaitGroupPublishesAllAcceptedWrites(t *testing.T) {
	const workers = 32
	var w ScopedWaitGroup
	w.Begin()
	written := make([]int, workers)
	var submitted sync.WaitGroup
	release := make(chan struct{})
	for i := range workers {
		submitted.Add(1)
		go func() {
			if !w.Inc() {
				t.Error("unexpected rejected work")
				submitted.Done()
				return
			}
			submitted.Done()
			<-release
			written[i] = i + 1
			w.Done()
		}()
	}
	submitted.Wait()
	w.End()
	close(release)
	if err := w.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	for i, value := range written {
		if value != i+1 {
			t.Fatalf("Wait did not publish accepted write %d: %d", i, value)
		}
	}
}
