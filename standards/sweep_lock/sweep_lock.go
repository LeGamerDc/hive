// Package sweeplock decorates a provider.DistributedLockI so that a Release
// which fails on an infrastructure error is retried in the background until the
// claim is discharged.
//
// The lock records "node X is running object K". A Release that fails while the
// process keeps running leaves a claim for an object nobody runs, and peers
// cannot tell it apart from a live claim — so the object stays uncreatable
// cluster-wide until the lock TTL expires, which is hours.
//
// Two rules keep the retry safe:
//
//	I1  all writes to one key (Acquire/Release/Refresh) are serialized in-process
//	I2  a successful Acquire discharges that key's pending claim
//
// They order calls, not the moment a timed-out command finally lands on the
// backend; README.md carries the safety argument and states that limit.
package sweeplock

import (
	"context"
	"sync"
	"time"

	"github.com/legamerdc/hive/internal/keylock"
	"github.com/legamerdc/hive/logger"
	"github.com/legamerdc/hive/provider"
	"go.uber.org/zap"
)

// closeTimeout bounds how long Close waits for a sweeper that is stuck.
const closeTimeout = 5 * time.Second

type objKey struct {
	ns  string
	key string
}

// claim is a release this node still owes the cluster.
type claim struct {
	holder string
	since  time.Time
}

// Lock wraps any DistributedLockI with background retry of failed releases.
// It is a drop-in replacement: pass it to dispatcher.WithStateful in place of
// the underlying lock.
type Lock struct {
	inner provider.DistributedLockI
	keys  *keylock.Map[objKey] // I1
	opts  options

	mu      sync.Mutex
	pending map[objKey]claim

	cancel context.CancelFunc
	done   chan struct{}
}

var _ provider.DistributedLockI = (*Lock)(nil)

// New wraps inner and starts the sweeper, which stops when ctx is cancelled or
// Close is called. inner must be non-nil.
func New(ctx context.Context, inner provider.DistributedLockI, opts ...Option) *Lock {
	o := defaultOptions()
	for _, opt := range opts {
		opt(&o)
	}

	// Backoff may only slow down, never speed up: an inverted pair would turn a
	// backend outage into a tighter retry loop.
	o.maxInterval = max(o.maxInterval, o.interval)

	ctx, cancel := context.WithCancel(ctx)
	l := &Lock{
		inner:   inner,
		keys:    keylock.New[objKey](),
		opts:    o,
		pending: make(map[objKey]claim),
		cancel:  cancel,
		done:    make(chan struct{}),
	}

	go l.loop(ctx)
	return l
}

// Acquire implements provider.DistributedLockI.
// A successful CAS means this node owns the key again, which voids any claim
// left by an earlier failed release (I2).
func (l *Lock) Acquire(ns, objectKey, oldHolder, newHolder string, expire time.Duration) (bool, error) {
	k := objKey{ns: ns, key: objectKey}
	defer l.keys.Lock(k)()

	pass, err := l.inner.Acquire(ns, objectKey, oldHolder, newHolder, expire)
	if pass {
		l.dischargeAny(k)
	}
	return pass, err
}

// Release implements provider.DistributedLockI.
// The synchronous release is attempted first; only an infrastructure error
// leaves a claim behind. pass=false means the key belongs to someone else, so
// this holder owes nothing — but only this holder's claim is settled, a release
// of some other holder says nothing about ours.
func (l *Lock) Release(ns, objectKey, holder string) (bool, error) {
	k := objKey{ns: ns, key: objectKey}
	defer l.keys.Lock(k)()

	pass, err := l.inner.Release(ns, objectKey, holder)
	if err != nil {
		l.enqueue(k, holder)
		return pass, err
	}
	l.discharge(k, holder)
	return pass, err
}

// Refresh implements provider.DistributedLockI.
func (l *Lock) Refresh(ns, objectKey, holder string, expire time.Duration) (bool, error) {
	k := objKey{ns: ns, key: objectKey}
	defer l.keys.Lock(k)()

	return l.inner.Refresh(ns, objectKey, holder, expire)
}

// GetHolder implements provider.DistributedLockI. It is a read and needs no
// serialization.
func (l *Lock) GetHolder(ns, objectKey string) (string, error) {
	return l.inner.GetHolder(ns, objectKey)
}

// Pending returns the number of claims awaiting release.
func (l *Lock) Pending() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.pending)
}

// Flush drives pending claims to zero, or until ctx ends, and returns how many
// are still outstanding. Call it after Dispatcher.Close returns, when every
// Destroy has already been attempted.
//
// ctx is checked between sweep steps, not during one: it interrupts neither an
// in-flight backend call nor a wait on a key held by a concurrent Acquire.
// DistributedLockI takes no context, so the backend client must carry its own
// timeouts for those waits to be bounded at all.
func (l *Lock) Flush(ctx context.Context) int {
	for {
		if l.Pending() == 0 {
			return 0
		}
		if ctx.Err() != nil {
			return l.Pending()
		}
		if l.sweep(ctx) {
			continue
		}
		// Backend still unreachable: wait a beat instead of spinning on it.
		select {
		case <-ctx.Done():
			return l.Pending()
		case <-time.After(l.opts.interval):
		}
	}
}

// Close stops the sweeper and waits up to closeTimeout for it to exit. A sweep
// already waiting on the backend or on a key cannot be cancelled —
// DistributedLockI takes no context — so Close gives up rather than hanging the
// caller. It may therefore return while the sweeper is still running, and an
// in-flight release may still land after Close returns.
//
// The lock keeps working afterwards; only the background retry stops. Claims
// still pending are left to the lock TTL and to peer takeover once this node
// leaves the ring.
func (l *Lock) Close() {
	l.cancel()

	select {
	case <-l.done:
	case <-time.After(closeTimeout):
		logger.Warn("sweeplock: sweeper did not stop in time, abandoning it",
			zap.Duration("waited", closeTimeout),
			zap.Int("pending", l.Pending()),
		)
	}
}

func (l *Lock) loop(ctx context.Context) {
	defer close(l.done)

	interval := l.opts.interval
	t := time.NewTimer(interval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if l.sweep(ctx) {
				interval = l.opts.interval
			} else {
				interval = min(interval*2, l.opts.maxInterval)
			}
			t.Reset(interval)
		}
	}
}

// sweep discharges up to one batch of claims. It returns false when the backend
// is still unreachable, so the caller backs off instead of hammering it.
func (l *Lock) sweep(ctx context.Context) bool {
	for _, k := range l.snapshot(l.opts.batch) {
		if ctx.Err() != nil {
			return true
		}
		if !l.sweepOne(k) {
			return false
		}
	}
	return true
}

// sweepOne re-reads the claim inside the key's critical section: an Acquire that
// won the race has already discharged it, and its lock must not be released.
func (l *Lock) sweepOne(k objKey) bool {
	defer l.keys.Lock(k)()

	c, ok := l.peek(k)
	if !ok {
		return true
	}

	if _, err := l.inner.Release(k.ns, k.key, c.holder); err != nil {
		metricRetryTotal.WithLabelValues(k.ns, resultError).Inc()
		return false
	}

	metricRetryTotal.WithLabelValues(k.ns, resultDischarged).Inc()
	l.discharge(k, c.holder)
	return true
}

// enqueue records the release still owed for k. One key carries at most one
// claim, which holds because a caller only releases holders it acquired and
// never releases a holder a newer Acquire has superseded (see README.md). A
// second holder on the same key means the caller broke that contract; keep the
// older obligation rather than silently dropping it, since nothing else would
// ever retry it.
func (l *Lock) enqueue(k objKey, holder string) {
	l.mu.Lock()
	prev, dup := l.pending[k]
	if !dup {
		l.pending[k] = claim{holder: holder, since: time.Now()}
	}
	n := len(l.pending)
	l.mu.Unlock()

	if dup && prev.holder != holder {
		logger.Error("sweeplock: release of an unowned holder, keeping the older claim",
			zap.String("ns", k.ns),
			zap.String("objectKey", k.key),
			zap.String("kept", prev.holder),
			zap.String("dropped", holder),
		)
		return
	}
	if dup {
		return
	}

	metricPending.Inc()
	metricDeferredTotal.WithLabelValues(k.ns).Inc()
	logger.Warn("sweeplock: release deferred",
		zap.String("ns", k.ns),
		zap.String("objectKey", k.key),
		zap.String("holder", holder),
		zap.Int("pending", n),
	)
}

// dischargeAny drops whatever claim k carries: the caller owns the key now, so
// no earlier claim can still stand.
func (l *Lock) dischargeAny(k objKey) {
	l.dischargeMatch(k, "", true)
}

// discharge drops k's claim only when it is the one just settled. A release of
// some other holder says nothing about ours.
func (l *Lock) discharge(k objKey, holder string) {
	l.dischargeMatch(k, holder, false)
}

func (l *Lock) dischargeMatch(k objKey, holder string, any bool) {
	l.mu.Lock()
	c, ok := l.pending[k]
	if ok && (any || c.holder == holder) {
		delete(l.pending, k)
	} else {
		ok = false
	}
	n := len(l.pending)
	l.mu.Unlock()

	if !ok {
		return
	}

	metricPending.Dec()
	metricPendingSeconds.WithLabelValues(k.ns).Observe(time.Since(c.since).Seconds())
	logger.Info("sweeplock: claim discharged",
		zap.String("ns", k.ns),
		zap.String("objectKey", k.key),
		zap.Duration("pendingFor", time.Since(c.since)),
		zap.Int("pending", n),
	)
}

func (l *Lock) peek(k objKey) (claim, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	c, ok := l.pending[k]
	return c, ok
}

func (l *Lock) snapshot(limit int) []objKey {
	l.mu.Lock()
	defer l.mu.Unlock()

	if len(l.pending) == 0 {
		return nil
	}
	out := make([]objKey, 0, min(limit, len(l.pending)))
	for k := range l.pending {
		if len(out) == limit {
			break
		}
		out = append(out, k)
	}
	return out
}
