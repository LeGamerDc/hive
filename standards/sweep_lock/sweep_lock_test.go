package sweeplock

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/legamerdc/hive/provider"
	"github.com/stretchr/testify/require"
)

const (
	testNS     = "ns"
	testKey    = "obj-1"
	testHolder = "node-a_100"
	testTTL    = time.Hour
)

var errBackend = errors.New("backend unavailable")

// fakeLock is a CAS-correct in-memory DistributedLockI with injectable faults.
// A live Redis cannot deterministically produce a connection error or a specific
// competing holder, so fault injection uses this instead.
type fakeLock struct {
	mu    sync.Mutex
	store map[string]string
	ops   []string // backend call order, for ordering assertions

	failAcquire atomic.Bool
	failRelease atomic.Bool

	releaseCalls atomic.Int32

	// beforeRelease runs before Release touches the store. Set it before any
	// concurrent use.
	beforeRelease func()
}

var _ provider.DistributedLockI = (*fakeLock)(nil)

func newFake() *fakeLock {
	return &fakeLock{store: make(map[string]string)}
}

func mapKey(ns, objectKey string) string { return ns + "/" + objectKey }

func (f *fakeLock) Acquire(ns, objectKey, oldHolder, newHolder string, _ time.Duration) (bool, error) {
	if f.failAcquire.Load() {
		return false, errBackend
	}
	f.record("acquire")

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.store[mapKey(ns, objectKey)] != oldHolder {
		return false, nil
	}
	f.store[mapKey(ns, objectKey)] = newHolder
	return true, nil
}

func (f *fakeLock) Release(ns, objectKey, holder string) (bool, error) {
	f.releaseCalls.Add(1)
	f.record("release:enter")
	if f.beforeRelease != nil {
		f.beforeRelease()
	}
	if f.failRelease.Load() {
		f.record("release:exit")
		return false, errBackend
	}

	f.mu.Lock()
	cur, ok := f.store[mapKey(ns, objectKey)]
	pass := !ok || cur == holder
	if ok && pass {
		delete(f.store, mapKey(ns, objectKey))
	}
	f.mu.Unlock()

	f.record("release:exit")
	return pass, nil
}

func (f *fakeLock) record(op string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.ops = append(f.ops, op)
}

func (f *fakeLock) opLog() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return slices.Clone(f.ops)
}

func (f *fakeLock) resetOps() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.ops = nil
}

func (f *fakeLock) Refresh(ns, objectKey, holder string, _ time.Duration) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.store[mapKey(ns, objectKey)] == holder, nil
}

func (f *fakeLock) GetHolder(ns, objectKey string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.store[mapKey(ns, objectKey)], nil
}

func (f *fakeLock) held(ns, objectKey string) string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.store[mapKey(ns, objectKey)]
}

func (f *fakeLock) plant(ns, objectKey, holder string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.store[mapKey(ns, objectKey)] = holder
}

// newIdle builds a Lock whose background sweeper never fires, so tests drive
// sweep() explicitly and stay deterministic.
func newIdle(t *testing.T, f *fakeLock) *Lock {
	t.Helper()

	l := New(context.Background(), f, WithInterval(time.Hour))
	t.Cleanup(l.Close)
	return l
}

// deferClaim plants a held lock and forces its release to fail, leaving a claim.
func deferClaim(t *testing.T, f *fakeLock, l *Lock, objectKey string) {
	t.Helper()

	f.plant(testNS, objectKey, testHolder)
	f.failRelease.Store(true)

	_, err := l.Release(testNS, objectKey, testHolder)
	require.ErrorIs(t, err, errBackend)

	f.failRelease.Store(false)
}

func TestReleaseSuccessLeavesNoClaim(t *testing.T) {
	f := newFake()
	l := newIdle(t, f)
	f.plant(testNS, testKey, testHolder)

	pass, err := l.Release(testNS, testKey, testHolder)
	require.NoError(t, err)
	require.True(t, pass)
	require.Equal(t, 0, l.Pending())
	require.Empty(t, f.held(testNS, testKey))
}

func TestReleaseFailureDefersClaim(t *testing.T) {
	f := newFake()
	l := newIdle(t, f)
	deferClaim(t, f, l, testKey)

	require.Equal(t, 1, l.Pending())
	require.Equal(t, testHolder, f.held(testNS, testKey), "the ghost claim is still in the backend")
}

func TestSweepDischargesAfterRecovery(t *testing.T) {
	f := newFake()
	l := newIdle(t, f)
	deferClaim(t, f, l, testKey)

	require.True(t, l.sweep(context.Background()))
	require.Equal(t, 0, l.Pending())
	require.Empty(t, f.held(testNS, testKey), "peer nodes can now take the object over")
}

// The safety case: the object came back on this node, so the claim it left is
// void and the sweeper must not touch the lock backing the live object.
func TestAcquireDischargesClaimAndSweepSkipsIt(t *testing.T) {
	f := newFake()
	l := newIdle(t, f)
	deferClaim(t, f, l, testKey)

	pass, err := l.Acquire(testNS, testKey, testHolder, testHolder, testTTL)
	require.NoError(t, err)
	require.True(t, pass)
	require.Equal(t, 0, l.Pending())

	before := f.releaseCalls.Load()
	require.True(t, l.sweep(context.Background()))
	require.Equal(t, before, f.releaseCalls.Load(), "sweeper must not release a re-acquired key")
	require.Equal(t, testHolder, f.held(testNS, testKey))
}

// A failed Acquire keeps the obligation: nothing else would ever release it.
func TestFailedAcquireKeepsClaim(t *testing.T) {
	f := newFake()
	l := newIdle(t, f)
	deferClaim(t, f, l, testKey)

	f.failAcquire.Store(true)
	_, err := l.Acquire(testNS, testKey, testHolder, testHolder, testTTL)
	require.ErrorIs(t, err, errBackend)
	require.Equal(t, 1, l.Pending())

	f.failAcquire.Store(false)
	require.True(t, l.sweep(context.Background()))
	require.Equal(t, 0, l.Pending())
}

// The ordering case (I1): a release already in flight must complete before an
// Acquire for the same key reaches the backend, so the lock ends up held rather
// than deleted by the late release.
func TestSweepInFlightSerializesWithAcquire(t *testing.T) {
	f := newFake()
	l := newIdle(t, f)
	deferClaim(t, f, l, testKey)

	entered := make(chan struct{})
	gate := make(chan struct{})
	f.beforeRelease = func() {
		select {
		case <-entered:
		default:
			close(entered)
			<-gate
		}
	}
	f.resetOps()

	swept := make(chan bool, 1)
	go func() { swept <- l.sweep(context.Background()) }()
	<-entered

	type acquireResult struct {
		pass bool
		err  error
	}
	acquired := make(chan acquireResult, 1)
	go func() {
		pass, err := l.Acquire(testNS, testKey, "", testHolder, testTTL)
		acquired <- acquireResult{pass: pass, err: err}
	}()

	select {
	case <-acquired:
		t.Fatal("Acquire ran while a release for the same key was in flight")
	case <-time.After(100 * time.Millisecond):
	}

	close(gate)
	require.True(t, <-swept)

	got := <-acquired
	require.NoError(t, got.err)
	require.True(t, got.pass)
	require.Equal(t, []string{"release:enter", "release:exit", "acquire"}, f.opLog(),
		"the acquire must reach the backend only after the release finished")
	require.Equal(t, testHolder, f.held(testNS, testKey), "the live lock survived the late release")
	require.Equal(t, 0, l.Pending())
}

// A release of some other holder settles nothing about this claim, so dropping
// it would lose the obligation for good. Unreachable while dispatcher uses a
// process-stable holder, but reachable the moment holders carry a generation.
func TestReleaseOfOtherHolderKeepsClaim(t *testing.T) {
	f := newFake()
	l := newIdle(t, f)
	deferClaim(t, f, l, testKey)

	pass, err := l.Release(testNS, testKey, "node-b_200")
	require.NoError(t, err)
	require.False(t, pass, "the key still holds someone else's value")
	require.Equal(t, 1, l.Pending(), "our own claim is still owed")

	require.True(t, l.sweep(context.Background()))
	require.Equal(t, 0, l.Pending())
	require.Empty(t, f.held(testNS, testKey))
}

// One key carries one claim. A release of a holder we never acquired breaks the
// caller contract; the older obligation must survive it, since nothing else
// would retry it.
func TestFailedReleaseOfOtherHolderKeepsOlderClaim(t *testing.T) {
	f := newFake()
	l := newIdle(t, f)
	deferClaim(t, f, l, testKey)

	f.failRelease.Store(true)
	_, err := l.Release(testNS, testKey, "node-b_200")
	require.ErrorIs(t, err, errBackend)
	f.failRelease.Store(false)

	require.Equal(t, 1, l.Pending())
	require.True(t, l.sweep(context.Background()))
	require.Empty(t, f.held(testNS, testKey), "the original claim was the one discharged")
}

// The wildcard used by Acquire must not be reachable through a holder value.
func TestEmptyHolderIsNotAWildcard(t *testing.T) {
	f := newFake()
	l := newIdle(t, f)
	deferClaim(t, f, l, testKey)

	pass, err := l.Release(testNS, testKey, "")
	require.NoError(t, err)
	require.False(t, pass)
	require.Equal(t, 1, l.Pending(), "an empty holder settles nothing")
}

func TestMaxIntervalNeverBelowInterval(t *testing.T) {
	f := newFake()
	l := New(context.Background(), f,
		WithInterval(5*time.Second),
		WithMaxInterval(10*time.Millisecond),
	)
	t.Cleanup(l.Close)

	require.Equal(t, 5*time.Second, l.opts.maxInterval, "backoff must never speed up on failure")
}

// Another node took the lock over: the CAS fails cleanly and the obligation is
// gone, so the claim must not be retried forever.
func TestSweepDischargesStolenClaim(t *testing.T) {
	f := newFake()
	l := newIdle(t, f)
	deferClaim(t, f, l, testKey)

	f.plant(testNS, testKey, "node-b_200")

	require.True(t, l.sweep(context.Background()))
	require.Equal(t, 0, l.Pending())
	require.Equal(t, "node-b_200", f.held(testNS, testKey), "another node's lock is untouched")
}

func TestSweepStopsOnFirstBackendError(t *testing.T) {
	f := newFake()
	l := newIdle(t, f)
	for _, k := range []string{"a", "b", "c"} {
		deferClaim(t, f, l, k)
	}
	require.Equal(t, 3, l.Pending())

	f.failRelease.Store(true)
	before := f.releaseCalls.Load()
	require.False(t, l.sweep(context.Background()))
	require.Equal(t, before+1, f.releaseCalls.Load(), "a dead backend is probed once per sweep")
	require.Equal(t, 3, l.Pending())
}

func TestSweepHonoursBatch(t *testing.T) {
	f := newFake()
	l := New(context.Background(), f, WithInterval(time.Hour), WithBatch(2))
	t.Cleanup(l.Close)

	for _, k := range []string{"a", "b", "c"} {
		deferClaim(t, f, l, k)
	}

	require.True(t, l.sweep(context.Background()))
	require.Equal(t, 1, l.Pending())
}

func TestBackgroundSweepDischarges(t *testing.T) {
	f := newFake()
	l := New(context.Background(), f, WithInterval(10*time.Millisecond))
	t.Cleanup(l.Close)
	deferClaim(t, f, l, testKey)

	require.Eventually(t, func() bool { return l.Pending() == 0 }, 2*time.Second, 10*time.Millisecond)
	require.Empty(t, f.held(testNS, testKey))
}

func TestFlushDrains(t *testing.T) {
	f := newFake()
	l := newIdle(t, f)
	for _, k := range []string{"a", "b", "c"} {
		deferClaim(t, f, l, k)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.Equal(t, 0, l.Flush(ctx))
	require.Equal(t, 0, l.Pending())
}

func TestFlushReportsRemainingWhenBackendStaysDown(t *testing.T) {
	f := newFake()
	l := New(context.Background(), f, WithInterval(10*time.Millisecond))
	t.Cleanup(l.Close)
	deferClaim(t, f, l, testKey)
	f.failRelease.Store(true)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	require.Equal(t, 1, l.Flush(ctx))
}

func TestCloseStopsSweeper(t *testing.T) {
	f := newFake()
	l := New(context.Background(), f, WithInterval(10*time.Millisecond))
	l.Close()

	deferClaim(t, f, l, testKey)
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, 1, l.Pending(), "a closed sweeper must not run")
}

func TestPassThrough(t *testing.T) {
	f := newFake()
	l := newIdle(t, f)

	pass, err := l.Acquire(testNS, testKey, "", testHolder, testTTL)
	require.NoError(t, err)
	require.True(t, pass)

	holder, err := l.GetHolder(testNS, testKey)
	require.NoError(t, err)
	require.Equal(t, testHolder, holder)

	pass, err = l.Refresh(testNS, testKey, testHolder, testTTL)
	require.NoError(t, err)
	require.True(t, pass)

	pass, err = l.Refresh(testNS, testKey, "someone-else", testTTL)
	require.NoError(t, err)
	require.False(t, pass)
}
