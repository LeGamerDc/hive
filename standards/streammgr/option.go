// Package streammgr provides a centralized stream manager for managing
// multiple ClientStream connections with auto-reconnection and idle eviction.
package streammgr

import (
	"context"
	"time"

	"github.com/legamerdc/hive/logger"

	"go.uber.org/zap"
	"google.golang.org/grpc/metadata"
)

// ClientHandler handles events for a single stream connection.
// A new ClientHandler is created by OnConnectHandler for each connection
// (including reconnections). All methods are called serially — all OnRecv
// calls complete before OnDisconnect is invoked.
type ClientHandler interface {
	// OnRecv handles a message received from the stream.
	// Called serially in the managedStream's recv goroutine.
	OnRecv(ctx context.Context, api int32, data []byte)

	// OnDisconnect is called when the stream connection is lost.
	// After OnDisconnect, this handler will not receive any more events.
	// If the managedStream reconnects, OnConnectHandler will be called again
	// to create a new ClientHandler.
	OnDisconnect()
}

// ContextBuilder builds a connection context for the given ns and objectKey.
// ctx is a parent context with ns/routeKey/objectKey already injected by the
// framework; the builder may add extra business metadata on top of it.
//
// Called each time a managedStream needs to (re-)establish a connection.
// Optional: if nil, only the automatically injected routing info is used.
type ContextBuilder func(ctx context.Context, ns, objectKey string) context.Context

// OnConnectHandler is called each time a ClientStream connection is successfully
// established (including reconnections), before queued messages are delivered.
//
// header contains the server metadata sent via ConfirmConnected.
// send can be used to send initialization messages to help the object build context.
//
// Returns:
//   - ClientHandler for this connection's subsequent events; nil means no recv handling.
//   - error: non-nil triggers reconnection (returned handler is ignored).
//
// The handler is called in the managedStream's main loop goroutine.
type OnConnectHandler func(
	ns, objectKey string,
	header metadata.MD,
	send func(ctx context.Context, api int32, data []byte) error,
) (ClientHandler, error)

// ConnectErrorHandler is an optional callback for connection errors.
// Called when a Connect attempt fails, useful for observability.
// Called in the managedStream's main loop goroutine.
type ConnectErrorHandler func(ns, objectKey string, err error)

// SendErrorHandler is called when a message fails to be delivered.
// Called when: message ctx expired, stream closed causing queue drain.
// Called in the managedStream's main loop goroutine.
//
// Default: log a warning via logger.
type SendErrorHandler func(ns, objectKey string, ctx context.Context, api int32, data []byte, err error)

// SendOption configures a single Send call.
type SendOption func(*sendOpts)

type sendOpts struct {
	routeKey string // if empty, defaults to objectKey
}

// WithRouteKey sets a custom routeKey for the stream connection.
// Only takes effect when a new managedStream is created for the given (ns, objectKey).
// Subsequent Send calls for an already-existing stream ignore this option.
func WithRouteKey(routeKey string) SendOption {
	return func(o *sendOpts) { o.routeKey = routeKey }
}

// Option configures the Manager.
type Option func(*options)

type options struct {
	ctxBuilder        ContextBuilder
	onConnect         OnConnectHandler
	connectErrHandler ConnectErrorHandler
	sendErrHandler    SendErrorHandler

	sendQueueSize int
	defaultTTL    time.Duration

	maxIdleTime   time.Duration
	evictInterval time.Duration

	reconnectInitial time.Duration
	reconnectMax     time.Duration
}

const (
	defaultEvictInterval    = time.Minute
	defaultReconnectInitial = 200 * time.Millisecond
	defaultReconnectMax     = 5 * time.Second
	defaultSendQueueSize    = 128
)

func defaultSendErrorHandler(ns, objectKey string, _ context.Context, api int32, _ []byte, err error) {
	logger.Warn("streammgr: send error",
		zap.String("ns", ns),
		zap.String("objectKey", objectKey),
		zap.Int32("api", api),
		zap.Error(err))
}

// WithContextBuilder sets an optional context builder for enriching connection contexts.
// The framework automatically injects ns/routeKey/objectKey into the context; this
// builder is called afterwards to add any extra business metadata.
func WithContextBuilder(b ContextBuilder) Option {
	return func(o *options) { o.ctxBuilder = b }
}

// WithOnConnect sets the connection lifecycle handler.
// Called each time a ClientStream is (re-)established, before queued messages
// are delivered. The returned ClientHandler handles subsequent OnRecv and
// OnDisconnect events for that connection.
//
// If not set, received messages are silently discarded and disconnections
// are not reported to the caller.
func WithOnConnect(h OnConnectHandler) Option {
	return func(o *options) { o.onConnect = h }
}

// WithConnectErrorHandler sets the optional connection error callback.
func WithConnectErrorHandler(h ConnectErrorHandler) Option {
	return func(o *options) { o.connectErrHandler = h }
}

// WithSendErrorHandler sets the message delivery failure callback (optional).
// Default: log a warning via logger.
func WithSendErrorHandler(h SendErrorHandler) Option {
	return func(o *options) { o.sendErrHandler = h }
}

// WithSendQueueSize sets the per-stream send queue size (optional, default 128).
// When the queue is full, Send returns ErrQueueFull.
func WithSendQueueSize(n int) Option {
	return func(o *options) { o.sendQueueSize = n }
}

// WithMaxIdleTime sets the maximum idle time before a stream is evicted (optional).
// Streams without Send calls or Recv messages within this duration are evicted.
// If not set, idle eviction is disabled.
func WithMaxIdleTime(d time.Duration) Option {
	return func(o *options) { o.maxIdleTime = d }
}

// WithEvictInterval sets the eviction check interval (default: 1min).
func WithEvictInterval(d time.Duration) Option {
	return func(o *options) { o.evictInterval = d }
}

// WithReconnectBackoff sets reconnection backoff parameters (default: 200ms initial, 5s max).
// Uses exponential backoff with ±25% jitter.
func WithReconnectBackoff(initial, max time.Duration) Option {
	return func(o *options) {
		o.reconnectInitial = initial
		o.reconnectMax = max
	}
}

// WithDefaultTTL sets the default time-to-live for queued messages.
//
// When set, Manager.Send automatically stamps each message with a deadline
// (time.Now() + ttl). If the message is still in the queue when the deadline
// passes, it is dropped and reported via SendErrorHandler with ErrMessageExpired.
//
// This decouples message validity from the caller's context cancellation,
// which is important because Send is asynchronous — the caller has no natural
// point to defer cancel() since there is no completion signal.
//
// If not set (zero value), messages never expire based on time.
func WithDefaultTTL(d time.Duration) Option {
	return func(o *options) { o.defaultTTL = d }
}
