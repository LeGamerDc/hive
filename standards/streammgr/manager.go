package streammgr

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/legamerdc/hive/algo/container/concurrenthashmap"
	"github.com/legamerdc/hive/algo/utils/ch"
	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/internal/evictor"
	"github.com/legamerdc/hive/logger"

	"go.uber.org/zap"
)

const defaultHashMapBuckets = 64

// Errors returned by Manager methods.
var (
	// ErrQueueFull indicates the send queue is full.
	ErrQueueFull = errors.New("send queue full")

	// ErrManagerClosed indicates the Manager has been stopped.
	ErrManagerClosed = errors.New("stream manager closed")

	// ErrStreamClosed indicates the stream has been closed (evicted, removed, or Manager stopped).
	// Only passed through SendErrorHandler, never returned by Send.
	ErrStreamClosed = errors.New("stream closed")

	// ErrMessageExpired indicates the message exceeded its TTL while queued.
	// Only passed through SendErrorHandler, never returned by Send.
	ErrMessageExpired = errors.New("message expired")
)

// Connector abstracts stream connection establishment.
// *stream.Client satisfies this interface.
type Connector interface {
	Connect(ctx context.Context) (core.ClientStream, error)
}

// Manager manages multiple ClientStream connections with auto-reconnection
// and idle eviction. It provides a simplified Send interface where users
// only need to specify a (ns, objectKey) pair.
type Manager struct {
	connector Connector
	opts      *options

	streams *concurrenthashmap.ConcurrentHashMap[concurrenthashmap.StrKey, *managedStream]

	evictor     *evictor.Evictor
	evictorDone chan struct{} // closed when the eviction goroutine exits; nil if eviction is disabled

	ctx    context.Context
	cancel context.CancelFunc
	closed atomic.Bool
}

// NewManager creates a new stream Manager.
//
// The connector is used to establish stream connections. *stream.Client satisfies
// the Connector interface and can be passed directly.
//
// Key option: WithOnConnect — sets the connection lifecycle handler that returns
// a ClientHandler for recv/disconnect events. If not set, received messages are
// silently discarded.
// Other options: WithContextBuilder, WithConnectErrorHandler, WithSendErrorHandler, etc.
func NewManager(connector Connector, opts ...Option) *Manager {
	o := &options{
		evictInterval:    defaultEvictInterval,
		reconnectInitial: defaultReconnectInitial,
		reconnectMax:     defaultReconnectMax,
		sendQueueSize:    defaultSendQueueSize,
	}
	for _, opt := range opts {
		opt(o)
	}

	if o.sendErrHandler == nil {
		o.sendErrHandler = defaultSendErrorHandler
	}
	if o.sendQueueSize <= 0 {
		o.sendQueueSize = defaultSendQueueSize
	}

	ctx, cancel := context.WithCancel(context.Background())

	m := &Manager{
		connector: connector,
		opts:      o,
		streams:   concurrenthashmap.New[concurrenthashmap.StrKey, *managedStream](defaultHashMapBuckets),
		ctx:       ctx,
		cancel:    cancel,
	}

	m.evictor = evictor.New(&evictor.Config{
		MaxIdleTime: o.maxIdleTime,
		EvictBatch:  64,
	})

	if o.maxIdleTime > 0 {
		m.startEvictScheduler()
		logger.Info("streammgr eviction enabled",
			zap.Duration("maxIdle", o.maxIdleTime),
			zap.Duration("evictInterval", o.evictInterval))
	}

	return m
}

// streamKey returns the HashMap/evictor key for a (ns, objectKey) pair.
// Format: "ns:objectKey", consistent with core.ObjectKey.WorkerKey().
func streamKey(ns, objectKey string) concurrenthashmap.StrKey {
	return concurrenthashmap.StrKey(ns + ":" + objectKey)
}

// Send sends a message to the specified object (async).
//
// If no stream exists for the (ns, objectKey) pair, one is automatically created
// and connection begins in the background. The message is enqueued and Send
// returns nil immediately. If the queue is full, returns ErrQueueFull.
// If the Manager is closed, returns ErrManagerClosed.
//
// opts may include WithRouteKey to specify a custom routeKey. This only takes
// effect when a new stream is created; it is ignored for existing streams.
//
// Each Send call refreshes the evictor timestamp, preventing active streams
// from being evicted.
//
// Note: data []byte is NOT copied on enqueue. Callers must not modify data
// after Send returns.
func (m *Manager) Send(ctx context.Context, ns, objectKey string, api int32, data []byte, opts ...SendOption) error {
	if m.closed.Load() {
		return ErrManagerClosed
	}

	so := &sendOpts{}
	for _, opt := range opts {
		opt(so)
	}

	if m.opts.defaultTTL > 0 && sctx.GetStreamDeadline(ctx) == 0 {
		ctx = sctx.WithStreamDeadline(ctx, time.Now().Add(m.opts.defaultTTL).Unix())
	}

	var enqueueErr error
	m.streams.GetOrSetAndDo(
		streamKey(ns, objectKey),
		func() (*managedStream, bool) {
			ms := newManagedStream(ns, objectKey, so.routeKey, m)
			recordStreamAdd(ns)
			return ms, true
		},
		func(ms *managedStream) {
			m.touch(ns, objectKey)
			enqueueErr = ms.enqueue(ctx, api, data)
		},
	)
	return enqueueErr
}

// Remove explicitly removes and closes the stream for the given (ns, objectKey).
// Blocks until the stream's loop goroutine exits.
// No-op if the (ns, objectKey) has no stream.
func (m *Manager) Remove(ns, objectKey string) {
	ms, ok := m.streams.LoadAndDelete(streamKey(ns, objectKey))
	if !ok {
		return
	}

	ms.close()
	m.evictor.Remove(string(streamKey(ns, objectKey)))
	recordStreamRemove(ns)
	<-ms.done
}

// Stop closes all streams and stops the Manager.
// Blocks until all loop goroutines and background goroutines exit.
// After Stop, Send returns ErrManagerClosed.
func (m *Manager) Stop() {
	m.closed.Store(true)
	m.cancel()

	// Wait for eviction goroutine to exit before closing streams,
	// so no concurrent eviction runs during the shutdown iteration.
	if m.evictorDone != nil {
		<-m.evictorDone
	}

	// Close all streams and remove them from the map atomically (per bucket).
	var all []*managedStream
	m.streams.Filter(func(_ concurrenthashmap.StrKey, ms *managedStream) (remove, stop bool) {
		ms.close()
		all = append(all, ms)
		return true, false
	})

	waitCtx, cf := context.WithTimeout(context.Background(), time.Second*10)
	defer cf()
	waitChs := make([]chan struct{}, len(all))
	for i, ms := range all {
		waitChs[i] = ms.done
	}
	if succeed := ch.WaitChanClose(waitCtx, waitChs...); succeed != len(waitChs) {
		logger.Warn("streammgr: wait stream close timeout",
			zap.Int("fails", len(waitChs)-succeed),
			zap.Int("succeed", succeed))
	}
	logger.Info("streammgr stopped")
}
