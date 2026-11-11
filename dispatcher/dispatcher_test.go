package dispatcher

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/provider"
)

// ========== TestNewDispatcher ==========

func TestNewDispatcher_Stateful(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	me := newMockNodeEntry("node-1", "localhost:8080")
	discovery := newMockNodeDiscovery(me)
	lock := newRealLock(t) // lock is incidental here → real Redis
	wmCreator, _ := mockWorkerManagerCreator()
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithStateful(discovery, me, lock),
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)

	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	if d == nil {
		t.Fatal("Dispatcher is nil")
	}

	if d.hr == nil {
		t.Error("Hashring should be created in stateful mode")
	}

	if d.om == nil {
		t.Error("ObjectManager should be created")
	}

	// Cleanup
	discovery.Stop()
	cancel()
}

func TestNewDispatcher_Stateless(t *testing.T) {
	ctx := t.Context()

	wmCreator, _ := mockWorkerManagerCreator()
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)

	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	if d == nil {
		t.Fatal("Dispatcher is nil")
	}

	if d.hr != nil {
		t.Error("Hashring should not be created in stateless mode")
	}

	if d.om == nil {
		t.Error("ObjectManager should be created")
	}

	// Test IsMe should always return true in stateless mode
	if !d.IsMe("any-key") {
		t.Error("IsMe should return true in stateless mode")
	}
}

func TestNewDispatcher_NoWorkerManagerCreator(t *testing.T) {
	ctx := t.Context()

	objectInit := newMockObjectInit()

	_, err := NewDispatcher(ctx,
		WithObjectInit(objectInit),
	)

	if err == nil {
		t.Fatal("NewDispatcher should fail without WorkerManagerCreator")
	}
}

// ========== TestDispatch ==========

func TestDispatch(t *testing.T) {
	ctx := t.Context()

	var wm *mockWorkerManager
	wmCreator := func(factory core.ManagedObjectFactory) provider.WorkerManagerI {
		wm = newMockWorkerManager(factory)
		return wm
	}
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	taskExecuted := false
	task := func(obj core.WrapObject, err error) {
		taskExecuted = true
	}

	err = d.Dispatch(key, task)
	if err != nil {
		t.Fatalf("Dispatch failed: %v", err)
	}

	// Wait a bit for task execution
	time.Sleep(10 * time.Millisecond)

	if !taskExecuted {
		t.Error("Task should be executed")
	}

	dispatched := wm.getDispatched()
	if len(dispatched) == 0 {
		t.Error("Key should be recorded in dispatched list")
	}
}

func TestTryDispatch_ObjectExists(t *testing.T) {
	ctx := t.Context()

	var wm *mockWorkerManager
	wmCreator := func(factory core.ManagedObjectFactory) provider.WorkerManagerI {
		wm = newMockWorkerManager(factory)
		return wm
	}
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	// Add object to wm
	mo := NewManagedObject(key, d)
	mo.object = newMockObject("test-ns", "obj-1")
	wm.addObject(mo)

	taskExecuted := false
	task := func(obj core.WrapObject, err error) {
		taskExecuted = true
	}

	err = d.TryDispatch(key, task)
	if err != nil {
		t.Fatalf("TryDispatch failed: %v", err)
	}

	if !taskExecuted {
		t.Error("Task should be executed")
	}
}

func TestTryDispatch_ObjectNotExists(t *testing.T) {
	ctx := t.Context()

	wmCreator, _ := mockWorkerManagerCreator()
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	task := func(obj core.WrapObject, err error) {
		t.Error("Task should not be executed")
	}

	err = d.TryDispatch(key, task)
	if !errors.Is(err, core.ErrObjectNotExist) {
		t.Errorf("TryDispatch should return ErrObjectNotExist, got: %v", err)
	}
}

// ========== TestProcess ==========

func TestProcess_Success(t *testing.T) {
	ctx := t.Context()

	wmCreator, _ := mockWorkerManagerCreator()
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	processCtx, processCancel := context.WithTimeout(ctx, 5*time.Second)
	defer processCancel()

	taskExecuted := false
	err = d.Process(processCtx, key, func(obj core.WrapObject, e error) {
		taskExecuted = true
	})

	if err != nil {
		t.Fatalf("Process failed: %v", err)
	}

	if !taskExecuted {
		t.Error("Task should be executed")
	}
}

func TestProcess_Timeout(t *testing.T) {
	ctx := t.Context()

	wmCreator, _ := mockWorkerManagerBlockingCreator()
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	processCtx, processCancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer processCancel()

	err = d.Process(processCtx, key, func(obj core.WrapObject, e error) {
		// This should not be called because we time out first
	})

	if !errors.Is(err, core.ErrRPCCallTimeout) {
		t.Errorf("Process should return ErrRPCCallTimeout, got: %v", err)
	}
}

// ========== TestIsMe ==========

func TestIsMe_Stateful(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	discovery := newMockNodeDiscovery(me)
	lock := newRealLock(t) // lock is incidental here → real Redis
	wmCreator, _ := mockWorkerManagerCreator()
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithStateful(discovery, me, lock),
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	// Wait for hashring initialization
	time.Sleep(50 * time.Millisecond)

	// In a real scenario, the hashring would determine this
	// For now, we just verify the method doesn't panic
	_ = d.IsMe("any-key")

	discovery.Stop()
}

func TestIsMe_Stateless(t *testing.T) {
	ctx := t.Context()

	wmCreator, _ := mockWorkerManagerCreator()
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	// In stateless mode, IsMe should always return true
	if !d.IsMe("any-key") {
		t.Error("IsMe should return true in stateless mode")
	}
}

// ========== TestClose ==========

func TestClose(t *testing.T) {
	ctx := t.Context()

	wmCreator, _ := mockWorkerManagerCreator()
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	// Close should complete without blocking
	done := make(chan struct{})
	go func() {
		d.Close()
		close(done)
	}()

	select {
	case <-done:
		// Success
	case <-time.After(2 * time.Second):
		t.Fatal("Close blocked for too long")
	}
}

// ========== TestKill ==========

func TestKill(t *testing.T) {
	ctx := t.Context()

	var wm *mockWorkerManager
	wmCreator := func(factory core.ManagedObjectFactory) provider.WorkerManagerI {
		wm = newMockWorkerManager(factory)
		return wm
	}
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	// Add object to wm
	mo := NewManagedObject(key, d)
	mo.object = newMockObject("test-ns", "obj-1")
	wm.addObject(mo)

	if !wm.Exist(key) {
		t.Fatal("Object should exist before kill")
	}

	d.Kill("test-ns", "obj-1")

	if wm.Exist(key) {
		t.Error("Object should not exist after kill")
	}
}

// ========== TestDestroy ==========

func TestDestroy_ObjectExists(t *testing.T) {
	ctx := t.Context()

	var wm *mockWorkerManager
	wmCreator := func(factory core.ManagedObjectFactory) provider.WorkerManagerI {
		wm = newMockWorkerManager(factory)
		return wm
	}
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	// Add object to wm
	mo := NewManagedObject(key, d)
	mo.object = newMockObject("test-ns", "obj-1")
	wm.addObject(mo)

	result := d.Destroy("test-ns", "obj-1")
	if !result {
		t.Error("Destroy should return true when object exists")
	}
	if reason := mo.Object().(*mockObject).destroyReason; reason != core.Requested {
		t.Errorf("Destroy reason = %v, want Requested", reason)
	}
}

func TestDestroy_ObjectNotExists(t *testing.T) {
	ctx := t.Context()

	wmCreator, _ := mockWorkerManagerCreator()
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	result := d.Destroy("test-ns", "non-existent")
	if result {
		t.Error("Destroy should return false when object doesn't exist")
	}
}

// ========== TestExist ==========

func TestExist(t *testing.T) {
	ctx := t.Context()

	var wm *mockWorkerManager
	wmCreator := func(factory core.ManagedObjectFactory) provider.WorkerManagerI {
		wm = newMockWorkerManager(factory)
		return wm
	}
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	// Initially should not exist
	if d.Exist("test-ns", "obj-1") {
		t.Error("Object should not exist initially")
	}

	// Add object
	mo := NewManagedObject(key, d)
	mo.object = newMockObject("test-ns", "obj-1")
	wm.addObject(mo)

	// Should exist now
	if !d.Exist("test-ns", "obj-1") {
		t.Error("Object should exist after adding")
	}
}

// ========== TestGetWorkerManager ==========

func TestGetWorkerManager(t *testing.T) {
	ctx := t.Context()

	var wm *mockWorkerManager
	wmCreator := func(factory core.ManagedObjectFactory) provider.WorkerManagerI {
		wm = newMockWorkerManager(factory)
		return wm
	}
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	if d.GetWorkerManager() != wm {
		t.Error("GetWorkerManager should return the same WorkerManager")
	}
}

// ========== TestGetObjectManager ==========

func TestGetObjectManager(t *testing.T) {
	ctx := t.Context()

	wmCreator, _ := mockWorkerManagerCreator()
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	if d.GetObjectManager() == nil {
		t.Error("GetObjectManager should not return nil")
	}
}

// ========== TestTryExecute ==========

func TestTryExecute_ObjectExists(t *testing.T) {
	ctx := t.Context()

	var wm *mockWorkerManager
	wmCreator := func(factory core.ManagedObjectFactory) provider.WorkerManagerI {
		wm = newMockWorkerManager(factory)
		return wm
	}
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	// Add object to wm
	mo := NewManagedObject(key, d)
	mo.object = newMockObject("test-ns", "obj-1")
	wm.addObject(mo)

	taskExecuted := false
	task := func(obj core.WrapObject, err error) {
		taskExecuted = true
	}

	err = d.TryExecute(key, task)
	if err != nil {
		t.Fatalf("TryExecute failed: %v", err)
	}

	if !taskExecuted {
		t.Error("Task should be executed")
	}
}

func TestTryExecute_ObjectNotExists(t *testing.T) {
	ctx := t.Context()

	wmCreator, _ := mockWorkerManagerCreator()
	objectInit := newMockObjectInit()

	d, err := NewDispatcher(ctx,
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	task := func(obj core.WrapObject, err error) {
		t.Error("Task should not be executed")
	}

	err = d.TryExecute(key, task)
	if !errors.Is(err, core.ErrObjectNotExist) {
		t.Errorf("TryExecute should return ErrObjectNotExist, got: %v", err)
	}
}

// ========== TestOptions ==========

func TestWithDelegateMethod(t *testing.T) {
	opt := DefaultOptions()
	delegateFunc := func(method string) bool { return method == "test" }
	err := opt.Apply(WithDelegateMethod(delegateFunc))
	if err != nil {
		t.Fatalf("Apply failed: %v", err)
	}
	if opt.DelegateMethod == nil {
		t.Error("DelegateMethod should not be nil")
	}
	if !opt.DelegateMethod("test") {
		t.Error("DelegateMethod should return true for 'test'")
	}
}

func TestWithBypassMethod(t *testing.T) {
	opt := DefaultOptions()
	bypassFunc := func(method string) bool { return method == "bypass" }
	err := opt.Apply(WithBypassMethod(bypassFunc))
	if err != nil {
		t.Fatalf("Apply failed: %v", err)
	}
	if opt.BypassMethod == nil {
		t.Error("BypassMethod should not be nil")
	}
	if !opt.BypassMethod("bypass") {
		t.Error("BypassMethod should return true for 'bypass'")
	}
}
