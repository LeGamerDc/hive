package hostmgr

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/legamerdc/hive/algo/container/concurrenthashmap"
	"github.com/legamerdc/hive/algo/utils/ch"
	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/logger"

	"go.uber.org/zap"
)

const defaultHashMapBuckets = 17

// Errors returned by Manager methods.
var (
	// ErrQueueFull indicates the send queue is full.
	ErrQueueFull = errors.New("send queue full")

	// ErrManagerClosed indicates the Manager has been stopped.
	ErrManagerClosed = errors.New("host manager closed")

	// ErrStreamClosed indicates the stream has been closed (removed or Manager stopped).
	// Only passed through SendErrorHandler, never returned by Send.
	ErrStreamClosed = errors.New("stream closed")

	// ErrMessageExpired indicates the message exceeded its deadline while queued.
	// Only passed through SendErrorHandler, never returned by Send.
	ErrMessageExpired = errors.New("message expired")
)

// Connector abstracts stream connection establishment.
// *stream.Client satisfies this interface.
type Connector interface {
	Connect(ctx context.Context) (core.ClientStream, error)
}

// Manager manages multiple host-level ClientStream connections with
// auto-reconnection. It provides a simplified Send interface where users
// only need to specify a hostID.
type Manager struct {
	connector Connector
	opts      *options

	streams *concurrenthashmap.ConcurrentHashMap[concurrenthashmap.StrKey, *managedStream]

	ctx    context.Context
	cancel context.CancelFunc
	closed atomic.Bool
}

// NewManager creates a new host stream Manager.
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

	return m
}

// Send sends a message to the specified host (async).
//
// If no stream exists for the hostID, one is automatically created
// and connection begins in the background. The message is enqueued and Send
// returns nil immediately. If the queue is full, returns ErrQueueFull.
// If the Manager is closed, returns ErrManagerClosed.
//
// Note: data []byte is NOT copied on enqueue. Callers must not modify data
// after Send returns.
func (m *Manager) Send(ctx context.Context, hostID string, api int32, data []byte) error {
	if m.closed.Load() {
		return ErrManagerClosed
	}

	if m.opts.defaultTTL > 0 && sctx.GetStreamDeadline(ctx) == 0 {
		ctx = sctx.WithStreamDeadline(ctx, time.Now().Add(m.opts.defaultTTL).Unix())
	}

	var enqueueErr error
	m.streams.GetOrSetAndDo(
		concurrenthashmap.StrKey(hostID),
		func() (*managedStream, bool) {
			ms := newManagedStream(hostID, m)
			recordStreamAdd()
			return ms, true
		},
		func(ms *managedStream) {
			enqueueErr = ms.enqueue(ctx, api, data)
		},
	)
	return enqueueErr
}

// Remove explicitly removes and closes the stream for the given hostID.
// Blocks until the stream's loop goroutine exits.
// No-op if the hostID has no stream.
func (m *Manager) Remove(hostID string) {
	ms, ok := m.streams.LoadAndDelete(concurrenthashmap.StrKey(hostID))
	if !ok {
		return
	}

	ms.close()
	recordStreamRemove()
	<-ms.done
}

// Iterate iterates over all managed host connections.
// For each host, fn receives the hostID and a send function bound to
// that stream's enqueue. fn returning false stops the iteration.
func (m *Manager) Iterate(fn func(hostID string, send func(ctx context.Context, api int32, data []byte) error) bool) {
	m.streams.Iterate(func(key concurrenthashmap.StrKey, ms *managedStream) (stop bool) {
		return !fn(string(key), ms.enqueue)
	})
}

// Stop closes all streams and stops the Manager.
// Blocks until all loop goroutines exit.
// After Stop, Send returns ErrManagerClosed.
func (m *Manager) Stop() {
	m.closed.Store(true)
	m.cancel()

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
		logger.Warn("hostmgr: wait stream close timeout",
			zap.Int("fails", len(waitChs)-succeed),
			zap.Int("succeed", succeed))
	}
	logger.Info("hostmgr stopped")
}
