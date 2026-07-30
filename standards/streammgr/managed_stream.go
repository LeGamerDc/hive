package streammgr

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/legamerdc/hive/algo/utils/ch"
	"github.com/legamerdc/hive/algo/utils/panicwrap"
	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/logger"
	"go.uber.org/zap"
)

type streamState int

const (
	stateConnecting   streamState = iota // initial connect in progress
	stateConnected                       // connected, delivering messages and receiving
	stateReconnecting                    // disconnected, reconnecting
	stateClosed                          // closed (evicted, removed, or manager stopped)
)

func isMsgExpired(ctx context.Context) bool {
	dl := sctx.GetStreamDeadline(ctx)
	return dl != 0 && time.Now().Unix() > dl
}

// sendItem represents a message queued for delivery.
type sendItem struct {
	ctx  context.Context
	api  int32
	data []byte
}

// managedStream manages the lifecycle of a single ClientStream.
// Two goroutines cooperate: the main loop (connect + send drain) and a
// temporary recv goroutine per connection.
type managedStream struct {
	ns        string
	objectKey string
	routeKey  string // if empty, defaults to objectKey at connect time
	manager   *Manager

	// Lifecycle
	ctx    context.Context
	cancel context.CancelFunc
	closed atomic.Bool // close idempotency via CAS, replaces mutex + state

	// State (written only by main loop goroutine, for logging/debug)
	state streamState

	// Send queue
	sendQ   chan *sendItem // bounded, survives reconnections
	pending *sendItem      // failed-send stash, retried after reconnect (main loop only)

	// Reconnection backoff (main loop goroutine only)
	currentBackoff time.Duration

	// done is closed when the main loop goroutine exits
	done chan struct{}
}

func newManagedStream(ns, objectKey, routeKey string, mgr *Manager) *managedStream {
	ctx, cancel := context.WithCancel(mgr.ctx)

	ms := &managedStream{
		ns:             ns,
		objectKey:      objectKey,
		routeKey:       routeKey,
		manager:        mgr,
		ctx:            ctx,
		cancel:         cancel,
		state:          stateConnecting,
		sendQ:          make(chan *sendItem, mgr.opts.sendQueueSize),
		currentBackoff: mgr.opts.reconnectInitial,
		done:           make(chan struct{}),
	}
	go ms.loop()
	return ms
}

// close stops the managedStream. Idempotent via atomic CAS.
func (ms *managedStream) close() bool {
	if !ms.closed.CompareAndSwap(false, true) {
		return false
	}
	ms.cancel()
	return true
}

// enqueue performs a non-blocking send into the sendQ channel.
func (ms *managedStream) enqueue(ctx context.Context, api int32, data []byte) error {
	select {
	case ms.sendQ <- &sendItem{ctx: ctx, api: api, data: data}:
		return nil
	default:
		recordQueueFull(ms.ns)
		return ErrQueueFull
	}
}

// setState updates state for logging/debug. Only called by main loop goroutine.
func (ms *managedStream) setState(s streamState) {
	ms.state = s
}

// buildConnectCtx constructs the context used for each Connect attempt.
// It automatically injects ns/routeKey/objectKey via sctx, then calls the
// optional ContextBuilder to add any extra business metadata.
func (ms *managedStream) buildConnectCtx() context.Context {
	var ctx context.Context
	if ms.routeKey == "" {
		ctx = sctx.WithNsAndObjectKey(ms.ctx, ms.ns, ms.objectKey)
	} else {
		ctx = sctx.WithNsRouteAndObjectKey(ms.ctx, ms.ns, ms.routeKey, ms.objectKey)
	}

	if ms.manager.opts.ctxBuilder != nil {
		ctx = ms.manager.opts.ctxBuilder(ctx, ms.ns, ms.objectKey)
	}
	return ctx
}

// loop is the main lifecycle goroutine: connect → runConnected → reconnect → ...
// On exit, drainQueue is called to notify undelivered messages.
func (ms *managedStream) loop() {
	defer close(ms.done)
	defer ms.drainQueue()

	for {
		s, err := ms.connectWithBackoff()
		if err != nil {
			return
		}

		ms.setState(stateConnected)
		ms.runConnected(s)
		ms.setState(stateReconnecting)

		if ms.isStopped() {
			return
		}
		recordReconnect(ms.ns)
	}
}

// connectWithBackoff attempts to connect with exponential backoff + jitter.
// Returns the connected ClientStream, or error if the managedStream is stopped.
func (ms *managedStream) connectWithBackoff() (core.ClientStream, error) {
	for {
		logger.Debug("streammgr: try connect",
			zap.String("ns", ms.ns),
			zap.String("key", ms.objectKey))
		connectCtx := ms.buildConnectCtx()
		s, err := ms.manager.connector.Connect(connectCtx)
		if err == nil {
			logger.Info("streammgr: connect success",
				zap.String("ns", ms.ns),
				zap.String("key", ms.objectKey))
			return s, nil
		}
		logger.Warn("streammgr: connect error",
			zap.String("ns", ms.ns),
			zap.String("key", ms.objectKey),
			zap.Error(err))
		if h := ms.manager.opts.connectErrHandler; h != nil {
			h(ms.ns, ms.objectKey, err)
		}
		if ms.isStopped() {
			return nil, ErrStreamClosed
		}
		ms.doBackoff()
	}
}

// runConnected runs after a successful connection. It first invokes OnConnect
// to obtain a per-connection ClientHandler, then starts the recv goroutine
// and drains the send queue. Either side detecting a broken stream causes return.
//
// On return, waits for the recv goroutine to exit, then calls
// handler.OnDisconnect to guarantee that all OnRecv calls complete before
// the disconnect notification.
func (ms *managedStream) runConnected(s core.ClientStream) {
	handler, err := ms.invokeOnConnect(s)
	if err != nil {
		logger.Warn("streammgr: onConnect failed",
			zap.String("ns", ms.ns),
			zap.String("key", ms.objectKey),
			zap.Error(err))
		_ = s.Close()
		return
	}

	ms.resetBackoff()
	recvDone := make(chan struct{})
	go func() {
		defer close(recvDone)
		ms.recvLoop(s, handler)
	}()
	defer func() {
		<-recvDone
		if handler != nil {
			_ = panicwrap.Do(handler.OnDisconnect)
		}
		logger.Debug("streammgr: runConnected exit",
			zap.String("ns", ms.ns),
			zap.String("key", ms.objectKey))
	}()

	// Retry pending message from a previous connection.
	if ms.pending != nil {
		if isMsgExpired(ms.pending.ctx) {
			ms.safeSendErrCb(ms.pending, ErrMessageExpired)
			ms.pending = nil
		} else if sendErr := s.Send(ms.pending.ctx, ms.pending.api, ms.pending.data); sendErr != nil {
			return
		} else {
			ms.pending = nil
		}
	}

	for {
		select {
		case <-recvDone: // stream closed
			return
		case <-ms.ctx.Done(): // canceled
			return
		case item := <-ms.sendQ:
			if isMsgExpired(item.ctx) {
				ms.safeSendErrCb(item, ErrMessageExpired)
			} else if sendErr := s.Send(item.ctx, item.api, item.data); sendErr != nil {
				ms.pending = item
				return
			}
		}
	}
}

// recvLoop runs in a dedicated goroutine per connection.
// handler may be nil, in which case received messages are discarded
// but evictor timestamps are still refreshed.
func (ms *managedStream) recvLoop(s core.ClientStream, handler ClientHandler) {
	for {
		ctx, api, data, err := s.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				logger.Debug("streammgr: stream EOF",
					zap.String("ns", ms.ns),
					zap.String("key", ms.objectKey))
			} else {
				logger.Warn("streammgr: stream recv error",
					zap.String("ns", ms.ns),
					zap.String("key", ms.objectKey),
					zap.Error(err))
			}
			return
		}
		ms.manager.touch(ms.ns, ms.objectKey)
		if handler != nil {
			_ = panicwrap.Do(func() {
				handler.OnRecv(ctx, api, data)
			})
		}
	}
}

// invokeOnConnect calls the OnConnect handler if configured.
// Returns (nil, nil) if no handler is set.
// Panics in the handler are recovered and returned as errors.
func (ms *managedStream) invokeOnConnect(s core.ClientStream) (ClientHandler, error) {
	h := ms.manager.opts.onConnect
	if h == nil {
		return nil, nil
	}
	header, err := s.Header()
	if err != nil {
		return nil, err
	}
	var handler ClientHandler
	err = panicwrap.DoE(func() error {
		var connectErr error
		handler, connectErr = h(ms.ns, ms.objectKey, header, s.Send)
		return connectErr
	})
	if err != nil {
		return nil, err
	}
	return handler, nil
}

// drainQueue clears pending + sendQ, calling SendErrorHandler for each item.
func (ms *managedStream) drainQueue() {
	errCb := func(item *sendItem) {
		ms.safeSendErrCb(item, ErrStreamClosed)
	}
	if ms.pending != nil {
		errCb(ms.pending)
		ms.pending = nil
	}
	ch.DrainChan(ms.sendQ, errCb)
}

// safeSendErrCb invokes the SendErrorHandler with panic protection.
func (ms *managedStream) safeSendErrCb(item *sendItem, err error) {
	_ = panicwrap.Do(func() {
		ms.manager.opts.sendErrHandler(ms.ns, ms.objectKey, item.ctx, item.api, item.data, err)
		recordSendError(ms.ns)
	})
}

// isStopped returns true if the managedStream's context has been cancelled.
func (ms *managedStream) isStopped() bool {
	return ms.ctx.Err() != nil
}

// doBackoff waits for the current backoff duration with jitter.
// Interruptible by context cancellation.
func (ms *managedStream) doBackoff() {
	delay := ms.currentBackoff
	maxBackoff := ms.manager.opts.reconnectMax
	if delay > maxBackoff {
		delay = maxBackoff
	}
	ms.currentBackoff = min(ms.currentBackoff*2, maxBackoff)

	// Jitter ±25%
	quarter := int64(delay) / 4
	if quarter > 0 {
		jitter := time.Duration(rand.Int64N(quarter*2)) - time.Duration(quarter) //nolint:gosec // 重连退避抖动，非加密用途
		delay += jitter
	}
	if delay <= 0 {
		delay = time.Millisecond
	}

	select {
	case <-time.After(delay):
	case <-ms.ctx.Done():
	}
}

// resetBackoff resets the backoff to the initial value.
func (ms *managedStream) resetBackoff() {
	ms.currentBackoff = ms.manager.opts.reconnectInitial
}
