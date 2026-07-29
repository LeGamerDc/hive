// Package hostmgr provides a centralized stream manager for managing
// multiple host-level ClientStream connections with auto-reconnection.
//
// One managed stream is kept per hostID. Callers only ever name a host; connecting,
// reconnecting with backoff and draining the send queue are handled internally.
// Use standards/streammgr instead when connections are keyed by (ns, objectKey).
//
// Usage:
//
//	m := hostmgr.NewManager(streamClient,
//	    hostmgr.WithOnConnect(func(hostID string, header metadata.MD,
//	        send func(context.Context, int32, []byte) error) (hostmgr.ClientHandler, error) {
//	        return &myHandler{hostID: hostID}, nil
//	    }),
//	    hostmgr.WithReconnectBackoff(100*time.Millisecond, 5*time.Second),
//	)
//	defer m.Stop()
//
//	err := m.Send(ctx, "node-a", apiPing, payload) // creates the stream on first use
//
// Constraints:
//
//   - Send is asynchronous: nil only means the message was enqueued. Delivery failures
//     surface through SendErrorHandler (ErrStreamClosed, ErrMessageExpired), never as a
//     Send return value. Send itself returns ErrQueueFull or ErrManagerClosed.
//   - data is not copied on enqueue; do not modify it after Send returns.
//   - ClientHandler methods are called serially per connection, and every OnRecv
//     completes before OnDisconnect. A reconnection creates a new ClientHandler via
//     OnConnectHandler, so per-connection state must not be reused across handlers.
//   - Without WithOnConnect, received messages are silently discarded.
//   - Stop blocks until all stream goroutines exit; Send afterwards returns
//     ErrManagerClosed.
package hostmgr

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

// ContextBuilder builds a connection context for the given hostID.
// ctx is a parent context with hostID already injected by the framework;
// the builder may add extra business metadata on top of it.
//
// Called each time a managedStream needs to (re-)establish a connection.
// Optional: if nil, only the automatically injected hostID is used.
type ContextBuilder func(ctx context.Context, hostID string) context.Context

// OnConnectHandler is called each time a ClientStream connection is successfully
// established (including reconnections), before queued messages are delivered.
//
// header contains the server metadata sent via ConfirmConnected.
// send can be used to send initialization messages to help the server build context.
//
// Returns:
//   - ClientHandler for this connection's subsequent events; nil means no recv handling.
//   - error: non-nil triggers reconnection (returned handler is ignored).
//
// The handler is called in the managedStream's main loop goroutine.
type OnConnectHandler func(
	hostID string,
	header metadata.MD,
	send func(ctx context.Context, api int32, data []byte) error,
) (ClientHandler, error)

// ConnectErrorHandler is an optional callback for connection errors.
// Called when a Connect attempt fails, useful for observability.
// Called in the managedStream's main loop goroutine.
type ConnectErrorHandler func(hostID string, err error)

// SendErrorHandler is called when a message fails to be delivered.
// Called when: message deadline expired, stream closed causing queue drain.
// Called in the managedStream's main loop goroutine.
//
// Default: log a warning via logger.
type SendErrorHandler func(hostID string, ctx context.Context, api int32, data []byte, err error)

// Option configures the Manager.
type Option func(*options)

type options struct {
	ctxBuilder        ContextBuilder
	onConnect         OnConnectHandler
	connectErrHandler ConnectErrorHandler
	sendErrHandler    SendErrorHandler

	sendQueueSize int
	defaultTTL    time.Duration

	reconnectInitial time.Duration
	reconnectMax     time.Duration
}

const (
	defaultReconnectInitial = 200 * time.Millisecond
	defaultReconnectMax     = 5 * time.Second
	defaultSendQueueSize    = 2000
)

func defaultSendErrorHandler(hostID string, _ context.Context, api int32, _ []byte, err error) {
	logger.Warn("hostmgr: send error",
		zap.String("hostID", hostID),
		zap.Int32("api", api),
		zap.Error(err))
}

// WithContextBuilder sets an optional context builder for enriching connection contexts.
// The framework automatically injects hostID into the context; this builder is called
// afterwards to add any extra business metadata.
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

// WithSendQueueSize sets the per-stream send queue size (optional, default 2000).
// When the queue is full, Send returns ErrQueueFull.
func WithSendQueueSize(n int) Option {
	return func(o *options) { o.sendQueueSize = n }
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
// (time.Now() + ttl) as a unix-seconds timestamp. If the message is still
// in the queue when the deadline passes, it is dropped and reported via
// SendErrorHandler with ErrMessageExpired.
//
// If the caller already set a deadline via sctx.WithStreamDeadline, the
// per-message deadline takes precedence and the default TTL is not applied.
//
// If not set (zero value), messages never expire based on time.
func WithDefaultTTL(d time.Duration) Option {
	return func(o *options) { o.defaultTTL = d }
}
