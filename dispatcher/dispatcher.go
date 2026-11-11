// Package dispatcher is the entry point of the Hive framework.
//
// A Dispatcher turns an incoming RPC/Stream request into a task executed serially
// in the owning object's worker goroutine. It owns the hash ring, the ObjectManager
// (uniqueness negotiation and distributed locking) and a pluggable WorkerManager,
// and it implements core.ManagedObjectFactory and core.StreamConnector.
//
// # Modes
//
// Stateful mode is enabled by WithStateful(discovery, me, lock): objects are routed
// by consistent hashing and guarded by a distributed lock, so at most one instance of
// a given (ns, objectKey) exists cluster-wide.
//
// Stateless mode is what you get without WithStateful: no ring, no lock, no migration.
// Serial execution per object is still guaranteed; uniqueness is not.
//
// # Usage
//
// WorkerManagerCreator breaks the circular dependency between Dispatcher and
// WorkerManager: the Dispatcher calls it after its own initialization and passes
// itself in as the ManagedObjectFactory.
//
//	d, err := dispatcher.NewDispatcher(ctx,
//	    dispatcher.WithStateful(discovery, me, lock),
//	    dispatcher.WithObjectInit(&myCreator{}),
//	    dispatcher.WithWorkerManagerCreator(func(f core.ManagedObjectFactory) provider.WorkerManagerI {
//	        return worker.New(&worker.Config{
//	            ObjectFactory: f,
//	            TickDuration:  time.Minute,
//	        })
//	    }),
//	)
//
// Requests normally reach the Dispatcher through the interceptors in
// middleware/server rather than by calling Dispatch directly.
//
// # Constraints
//
//   - WithWorkerManagerCreator is required; the creator must not call back into the
//     Dispatcher before NewDispatcher returns.
//   - WithObjectInit is required and must return a non-nil object on success.
//   - Task callbacks run in the object's worker goroutine: never block for long and
//     never call back into the same object synchronously.
//   - TryExecute bypasses the queue and runs in the caller's goroutine; such handlers
//     must be concurrency-safe on their own.
//   - Cancel only signals shutdown, Close signals and waits. Close MUST also be called
//     as soon as the node's registration keepalive fails, not only on graceful exit —
//     see the caller contract on Close.
package dispatcher

import (
	"context"
	"errors"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/hashring"
	"github.com/legamerdc/hive/provider"
)

// Ensure Dispatcher implements ManagedObjectFactory
var _ core.ManagedObjectFactory = (*Dispatcher)(nil)

// Dispatcher is the central coordinator for the Hive framework
// It manages request routing, object lifecycle, and coordinates between
// WorkerManager and ObjectManager
// It also implements core.ManagedObjectFactory to provide object creation capability
type Dispatcher struct {
	ctx     context.Context
	cancel  context.CancelFunc
	options *Options

	om             *ObjectManager
	wm             provider.WorkerManagerI
	hr             *hashring.Hashring
	DelegateMethod func(string) bool
	BypassMethod   func(string) bool
}

// NewDispatcher creates a new Dispatcher with the given options
func NewDispatcher(ctx context.Context, opts ...Option) (*Dispatcher, error) {
	options := DefaultOptions()
	if err := options.Apply(opts...); err != nil {
		return nil, err
	}

	// Validate required options
	if options.WorkerManagerCreator == nil {
		return nil, errors.New("WorkerManagerCreator is required")
	}
	if options.ObjectInit == nil {
		return nil, errors.New("ObjectInit is required")
	}

	ctx, cancel := context.WithCancel(ctx)

	d := &Dispatcher{
		ctx:            ctx,
		cancel:         cancel,
		options:        options,
		DelegateMethod: options.DelegateMethod,
		BypassMethod:   options.BypassMethod,
	}

	// Create hashring if in stateful mode
	if options.Stateful {
		hr, err := hashring.New(ctx, options.Discovery, options.Me)
		if err != nil {
			cancel()
			return nil, err
		}
		d.hr = hr

		// Create stateful ObjectManager
		om, err := NewObjectManager(ctx, hr, options.Lock, options.ObjectInit, options.Me, options)
		if err != nil {
			cancel()
			return nil, err
		}
		d.om = om
	} else {
		// Create stateless ObjectManager
		om, err := NewStatelessObjectManager(ctx, options.ObjectInit, options)
		if err != nil {
			cancel()
			return nil, err
		}
		d.om = om
	}

	// Create WorkerManager using the creator, passing Dispatcher as ManagedObjectFactory
	// This resolves the circular dependency: Dispatcher provides ManagedObjectFactory to WorkerManager
	d.wm = options.WorkerManagerCreator(d)

	// Start ObjectManager event loop
	go d.om.Start(d.wm)

	return d, nil
}

// NewManagedObject creates a new ManagedObject for the given key
// Implements core.ManagedObjectFactory interface
func (d *Dispatcher) NewManagedObject(key core.ObjectKey) core.ManagedObjectI {
	return NewManagedObject(key, d)
}

// Dispatch dispatches a task to the specified object
// The object will be created if it doesn't exist
func (d *Dispatcher) Dispatch(key core.ObjectKey, task core.Task) error {
	return d.wm.Dispatch(key, task)
}

// TryDispatch attempts to dispatch a task only if the object exists
func (d *Dispatcher) TryDispatch(key core.ObjectKey, task core.Task) error {
	return d.wm.TryDispatch(key, task)
}

// TryExecute attempts to execute a task immediately if the object exists
// WARNING: This bypasses the queue and may cause concurrency issues
func (d *Dispatcher) TryExecute(key core.ObjectKey, task core.Task) error {
	return d.wm.TryExecute(key, task)
}

// Process dispatches a task to the specified object and waits for completion or ctx timeout.
// This is the primary interface for executing code on objects.
func (d *Dispatcher) Process(ctx context.Context, key core.ObjectKey, task core.Task) error {
	closeCh := make(chan struct{})

	wrappedTask := func(obj core.WrapObject, err error) {
		defer close(closeCh)
		task(obj, err)
	}

	if err := d.wm.Dispatch(key, wrappedTask); err != nil {
		return err
	}

	select {
	case <-ctx.Done():
		return core.ErrRPCCallTimeout
	case <-closeCh:
		return nil
	}
}

// TryProcess dispatches a task to the specified object only if it already exists,
// then waits for completion or ctx timeout.
//
// Unlike Process, it never creates (or revives) an object: if the worker no longer
// exists, it returns core.ErrObjectNotExist immediately without waiting. This is the
// correct semantics for stream lifecycle events (e.g. Disconnect), where the object
// may already be under destruction — reviving it via Dispatch would leak a zombie
// object that has no stream attached.
func (d *Dispatcher) TryProcess(ctx context.Context, key core.ObjectKey, task core.Task) error {
	closeCh := make(chan struct{})

	wrappedTask := func(obj core.WrapObject, err error) {
		defer close(closeCh)
		task(obj, err)
	}

	// TryDispatch does not create a worker; a missing object returns
	// ErrObjectNotExist and the task is never enqueued, so there is nothing to wait for.
	if err := d.wm.TryDispatch(key, wrappedTask); err != nil {
		return err
	}

	select {
	case <-ctx.Done():
		return core.ErrRPCCallTimeout
	case <-closeCh:
		return nil
	}
}

// IsMe checks if the routeKey should be routed to this node
func (d *Dispatcher) IsMe(routeKey string) bool {
	return d.om.IsMe(routeKey)
}

func (d *Dispatcher) WhereIs(routeKey string) string {
	return d.om.WhereIs(routeKey)
}

// Cancel cancels the Dispatcher's root context, signalling all components to begin
// shutdown (hashring watcher, ObjectManager event loop, worker goroutines, etc.).
//
// Cancel does NOT block or wait for components to finish — it only fires the signal.
// Callers can perform custom cleanup between Cancel and Close, then call Close to
// wait for all components to drain and stop.
func (d *Dispatcher) Cancel() {
	d.cancel()
}

// Close initiates shutdown and drives every object through destruction to release
// the distributed locks this node holds. Shutdown is best-effort: it waits for a
// bounded verification window and logs any object that has not closed in time, and
// individual lock-release failures are logged rather than propagated.
//
// Caller contract: the service process MUST call Close as soon as its node
// registration keepalive to etcd fails (lease lost / partition), not only on
// graceful exit. The framework does not observe its own registration; without
// this call a partitioned-but-alive node keeps its objects while peers steal
// ownership after the sudden-death grace, yielding a double instance.
func (d *Dispatcher) Close() {
	d.cancel()
	d.om.WaitClose()
	d.wm.WaitStop()
}

// Kill forcefully terminates an object.
// Dangerous: this bypasses the normal worker lifecycle, removes the worker and
// calls Destroy(core.ForceKill). Use only as a last resort for stuck business
// processing, not for Init/Destroy lifecycle hangs.
func (d *Dispatcher) Kill(ns, objectKey string) {
	d.wm.Kill(core.ObjectKey{Namespace: ns, ObjectKey: objectKey})
}

// Destroy requests graceful closure of an existing object with core.Requested.
func (d *Dispatcher) Destroy(ns, objectKey string) bool {
	key := core.ObjectKey{Namespace: ns, ObjectKey: objectKey}
	if d.wm.Exist(key) {
		d.wm.Kick([]string{key.WorkerKey()}, core.Requested)
		return true
	}
	return false
}

// Exist checks if an object exists
func (d *Dispatcher) Exist(ns, objectKey string) bool {
	return d.wm.Exist(core.ObjectKey{Namespace: ns, ObjectKey: objectKey})
}

// GetWorkerManager returns the WorkerManager
func (d *Dispatcher) GetWorkerManager() provider.WorkerManagerI {
	return d.wm
}

// GetObjectManager returns the ObjectManager
func (d *Dispatcher) GetObjectManager() ObjectManagerI {
	return d.om
}
