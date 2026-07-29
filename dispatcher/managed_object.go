package dispatcher

import (
	"context"
	"slices"

	"github.com/legamerdc/hive/algo/utils/panicwrap"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/internal/metrics"
	"github.com/legamerdc/hive/logger"
	"go.uber.org/zap"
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
	// Note: no lock needed because all operations are serialized in worker goroutine
	streams []core.ServerStream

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
func (m *ManagedObject) Object() core.ObjectI {
	return m.object
}

// Init initializes the object by calling ObjectManager.Occupy
// This is called by the worker when the object is first accessed
func (m *ManagedObject) Init() error {
	obj, err := m.dispatcher.om.Occupy(m.key)
	if err != nil {
		return err
	}
	m.object = obj
	return nil
}

func (m *ManagedObject) Tick(tickCount int64, nowMilli int64) {
	if m.object != nil {
		m.object.Tick(tickCount, nowMilli)
	}
}

// Destroy destroys the object
// Calls the user object's Destroy method, closes all streams, and releases the distributed lock
func (m *ManagedObject) Destroy(reason core.CloseReason) error {
	// Close all stream connections first
	for _, ss := range m.streams {
		ss.Close()
	}
	m.streams = nil

	// Then destroy the user object
	if m.object != nil {
		_ = panicwrap.DoE(func() error {
			return m.object.Destroy(m.key.Namespace, m.key.ObjectKey, reason)
		})
	}
	m.dispatcher.om.Destroy(m.key.Namespace, m.key.ObjectKey)
	return nil
}

// Refresh refreshes the distributed lock
// Called periodically to maintain lock ownership
func (m *ManagedObject) Refresh() {
	m.dispatcher.om.Refresh(m.key.Namespace, m.key.ObjectKey)
}

// RegisterStream registers a stream connection
// Called when a new stream connection is established
// Note: Must be called within the worker goroutine (e.g., during OnConnect)
func (m *ManagedObject) RegisterStream(ss core.ServerStream) {
	m.streams = append(m.streams, ss)
	logger.Debug("register stream", zap.String("key", m.key.String()), zap.Int("count", len(m.streams)))
}

// UnregisterStream unregisters a stream connection
// Called when a stream connection is closed
// Note: Must be called within the worker goroutine (e.g., during Disconnect)
func (m *ManagedObject) UnregisterStream(ss core.ServerStream) {
	if idx := slices.Index(m.streams, ss); idx != -1 {
		m.streams = slices.Delete(m.streams, idx, idx+1)
	}
	logger.Debug("unregister stream", zap.String("key", m.key.String()), zap.Int("count", len(m.streams)))
}

func (m *ManagedObject) BeginDestroy(ctx context.Context) <-chan struct{} {
	// Set halting flag to reject new RPC requests and stream connections
	m.halting = true

	done := make(chan struct{})
	if len(m.streams) == 0 {
		close(done)
		return done
	}
	waits := make([]<-chan struct{}, 0, len(m.streams))
	for _, ss := range m.streams {
		waits = append(waits, streamRecvDone(ss))
		_ = ss.Halting()
	}
	go func() {
		if e := waitAllDone(ctx, waits...); e != nil {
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
