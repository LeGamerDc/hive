package dispatcher

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/legamerdc/hive/algo/utils/panicwrap"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/internal/metrics"
	"github.com/legamerdc/hive/logger"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Ensure ManagedObject implements the interfaces
var _ core.ManagedObjectI = (*ManagedObject)(nil)
var _ core.WrapObject = (*ManagedObject)(nil)

type recvDoneStream interface {
	RecvDone() <-chan struct{}
}

// ManagedObject encapsulates user object and lifecycle management
// It implements core.ManagedObjectI and core.WrapObject.
// object→client 的回传不由此处提供，由用户在 OnConnect 拿到的 ServerStream 上自管。
type ManagedObject struct {
	key        core.ObjectKey
	object     core.ObjectI
	dispatcher *Dispatcher

	// streams stores all stream connections to this object using a slice
	// This avoids map allocation overhead for small numbers of connections
	// mu protects only stream metadata against concurrent Kill. Never call user
	// code, stream methods or network operations while holding it.
	mu        sync.Mutex
	streams   []core.ServerStream
	destroyed bool

	closeReason atomic.Int64 // zero means no request; otherwise reason + 1

	activityKind atomic.Uint32
	activityName atomic.Pointer[string]
	activityArg  atomic.Int32

	// halting indicates the object is being destroyed (BeginDestroy has been called)
	// When halting is true, new RPC requests and stream connections should be rejected
	// with ErrHalting to prompt client retry
	// Note: no lock needed because all operations are serialized in worker goroutine
	halting bool
}

// NewManagedObject creates a new ManagedObject
func NewManagedObject(key core.ObjectKey, dispatcher *Dispatcher) *ManagedObject {
	return &ManagedObject{
		key:        key,
		dispatcher: dispatcher,
	}
}

// Key returns the object key
func (m *ManagedObject) Key() core.ObjectKey {
	return m.key
}

// Object returns the user object
// Returns nil if the object has not been initialized
// The reference is immutable after Init, including after Destroy.
func (m *ManagedObject) Object() core.ObjectI {
	return m.object
}

// Init initializes the object by calling ObjectManager.Occupy
// This is called by the worker when the object is first accessed
func (m *ManagedObject) Init() error {
	obj, err := m.dispatcher.om.Occupy(m.key)
	if result, ok := core.DecodeCloseObject(err); ok {
		err = result
		if err == nil {
			err = status.Error(codes.FailedPrecondition, "InitObject cannot request close")
		}
	}
	if err != nil {
		return err
	}
	m.object = obj
	return nil
}

func (m *ManagedObject) Tick(tickCount int64, nowMilli int64) {
	if m.object != nil {
		err := m.object.Tick(tickCount, nowMilli)
		if result, ok := core.DecodeCloseObject(err); ok {
			m.RequestClose(core.Requested)
			err = result
		}
		if err != nil {
			logger.Warn("object tick failed", zap.String("key", m.key.String()), zap.Error(err))
		}
	}
}

// RequestClose records the first close request. It is safe from any goroutine,
// including a bypass caller or a task returning after Destroy.
func (m *ManagedObject) RequestClose(reason core.CloseReason) {
	m.closeReason.CompareAndSwap(0, int64(reason)+1)
}

// CloseRequested is a nonblocking, lock-free read, including after Destroy.
func (m *ManagedObject) CloseRequested() (core.CloseReason, bool) {
	v := m.closeReason.Load()
	if v == 0 {
		return 0, false
	}
	return core.CloseReason(v - 1), true
}

// SetActivity records a diagnostic label without allocating. name may be nil;
// otherwise it must point to an existing string that remains immutable (for RPCs,
// use &info.FullMethod). Call only after handling the task's err != nil path,
// and immediately defer ClearActivity. Bypass tasks must not register a label.
func (m *ManagedObject) SetActivity(kind core.ActivityKind, name *string, arg int32) {
	m.activityName.Store(name)
	m.activityArg.Store(arg)
	m.activityKind.Store(uint32(kind))
}

// ClearActivity clears the diagnostic label without allocating. It remains safe
// after Destroy; a late task only clears its own ManagedObject's label.
func (m *ManagedObject) ClearActivity() {
	m.activityKind.Store(uint32(core.ActivityNone))
	m.activityName.Store(nil)
}

// Activity is a nonblocking, lock-free diagnostic read from any goroutine,
// including after Destroy. Concurrent reads may observe an imprecise combination.
func (m *ManagedObject) Activity() core.Activity {
	kind := core.ActivityKind(m.activityKind.Load())
	if kind == core.ActivityNone {
		return core.Activity{}
	}
	var name string
	if p := m.activityName.Load(); p != nil {
		name = *p
	}
	return core.Activity{Kind: kind, Name: name, Arg: m.activityArg.Load()}
}

// Destroy destroys the object
// Calls the user object's Destroy method, closes all streams, and releases the distributed lock
func (m *ManagedObject) Destroy(reason core.CloseReason) error {
	m.mu.Lock()
	if m.destroyed {
		m.mu.Unlock()
		return nil
	}
	m.destroyed = true
	streams := m.streams
	m.streams = nil
	m.mu.Unlock()

	// Close all stream connections first
	for _, ss := range streams {
		if err := panicwrap.Do(ss.Close); err != nil {
			logger.Error("object close stream failed", zap.String("key", m.key.String()),
				zap.String("reason", reason.String()), zap.Error(err))
		}
	}

	// Then destroy the user object
	if m.object != nil {
		if err := panicwrap.DoE(func() error {
			return m.object.Destroy(m.key.Namespace, m.key.ObjectKey, reason)
		}); err != nil {
			logger.Error("object destroy failed", zap.String("key", m.key.String()),
				zap.String("reason", reason.String()), zap.Error(err))
		}
	}
	if err := panicwrap.Do(func() { m.dispatcher.om.Destroy(m.key.Namespace, m.key.ObjectKey) }); err != nil {
		logger.Error("object release lock failed", zap.String("key", m.key.String()),
			zap.String("reason", reason.String()), zap.Error(err))
	}
	return nil
}

// Refresh refreshes the distributed lock
// Called periodically to maintain lock ownership
func (m *ManagedObject) Refresh() {
	m.dispatcher.om.Refresh(m.key.Namespace, m.key.ObjectKey)
}

// RegisterStream registers a stream connection
// Called when a new stream connection is established
// A late registration after Destroy closes the stream without retaining it.
func (m *ManagedObject) RegisterStream(ss core.ServerStream) {
	m.mu.Lock()
	if m.destroyed {
		m.mu.Unlock()
		ss.Close()
		return
	}
	m.streams = append(m.streams, ss)
	count := len(m.streams)
	m.mu.Unlock()
	logger.Debug("register stream", zap.String("key", m.key.String()), zap.Int("count", count))
}

// UnregisterStream unregisters a stream connection
// Called when a stream connection is closed
// It is a no-op after Destroy.
func (m *ManagedObject) UnregisterStream(ss core.ServerStream) {
	m.mu.Lock()
	if m.destroyed {
		m.mu.Unlock()
		return
	}
	if idx := slices.Index(m.streams, ss); idx != -1 {
		m.streams = slices.Delete(m.streams, idx, idx+1)
	}
	count := len(m.streams)
	m.mu.Unlock()
	logger.Debug("unregister stream", zap.String("key", m.key.String()), zap.Int("count", count))
}

// BeginDestroy returns immediately. HALTING sends run independently of the wait
// for RecvDone or ctx cancellation, so a blocked send cannot delay done.
func (m *ManagedObject) BeginDestroy(ctx context.Context) <-chan struct{} {
	// Set halting flag to reject new RPC requests and stream connections
	m.halting = true
	m.mu.Lock()
	streams := slices.Clone(m.streams)
	m.mu.Unlock()

	done := make(chan struct{})
	if len(streams) == 0 {
		close(done)
		return done
	}
	// Collect the receive-done channels here, on the caller's goroutine: if a
	// custom stream's accessor panics, the panic surfaces through the worker's own
	// recovery of BeginDestroy instead of killing the process from a background
	// goroutine. Nothing has been started yet at this point.
	waits := make([]<-chan struct{}, 0, len(streams))
	for _, ss := range streams {
		waits = append(waits, streamRecvDone(ss))
	}
	for _, ss := range streams {
		// One sender per stream: a send held up by one peer's flow control must
		// not delay HALTING for the other streams. Each send recovers on its own
		// because it runs outside the worker's lifecycle recovery.
		go func() { _ = panicwrap.DoE(ss.Halting) }()
	}
	go func() {
		// Only the deadline is a halting timeout. A canceled ctx means the
		// caller gave up waiting on purpose (Kill), which is not worth an alert.
		if e := waitAllDone(ctx, waits...); errors.Is(e, context.DeadlineExceeded) {
			logger.Error("object close stream timeout", zap.String("objectKey", m.key.String()))
			metrics.RecordHaltingTimeout(m.key.Namespace)
		}
		close(done)
	}()

	return done
}

// IsHalting returns true if the object is being destroyed (BeginDestroy has been called)
// When halting, new RPC requests and stream connections should be rejected
func (m *ManagedObject) IsHalting() bool {
	return m.halting
}

// WrapTaskWithHaltingCheck wraps a task with halting check
// If the object is halting, the task will be called with ErrHalting instead of executing the business logic
// This centralizes the halting check logic and avoids scattering it across multiple call sites
// Only use this wrapper for queued tasks running on the worker goroutine, never for bypass.
func WrapTaskWithHaltingCheck(task core.Task) core.Task {
	return func(obj core.WrapObject, err error) {
		if err == nil {
			if mo, ok := obj.(*ManagedObject); ok && mo.IsHalting() {
				err = core.ErrHalting
			}
		}
		task(obj, err)
	}
}

func streamRecvDone(ss core.ServerStream) <-chan struct{} {
	if s, ok := ss.(recvDoneStream); ok {
		return s.RecvDone()
	}
	return ss.Context().Done()
}

func waitAllDone(ctx context.Context, dones ...<-chan struct{}) error {
	for _, done := range dones {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
			continue
		}
	}
	return nil
}
