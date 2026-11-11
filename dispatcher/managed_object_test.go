package dispatcher

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
)

// ========== TestManagedObject_Key ==========

func TestManagedObject_Key(t *testing.T) {
	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	mo := NewManagedObject(key, nil)

	if mo.Key() != key {
		t.Error("Key() should return the correct key")
	}
}

// ========== TestManagedObject_Object ==========

func TestManagedObject_Object(t *testing.T) {
	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	mo := NewManagedObject(key, nil)

	// Initially nil
	if mo.Object() != nil {
		t.Error("Object() should be nil before init")
	}

	// After setting
	mockObj := newMockObject("test-ns", "obj-1")
	mo.object = mockObj

	if mo.Object() != core.ObjectI(mockObj) {
		t.Error("Object() should return the set object")
	}
}

// ========== TestManagedObject_Init ==========

func TestManagedObject_Init(t *testing.T) {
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

	mo := NewManagedObject(key, d)

	err = mo.Init()
	if err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	if mo.Object() == nil {
		t.Error("Object should not be nil after init")
	}
}

func TestManagedObject_Init_Fail(t *testing.T) {
	ctx := t.Context()

	wmCreator, _ := mockWorkerManagerCreator()
	objectInit := newMockObjectInit()
	objectInit.initErr = errors.New("init failed")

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

	mo := NewManagedObject(key, d)

	err = mo.Init()
	if err == nil {
		t.Fatal("Init should fail when ObjectInit fails")
	}

	if mo.Object() != nil {
		t.Error("Object should be nil after failed init")
	}
}

// ========== TestManagedObject_Destroy ==========

func TestManagedObject_Destroy(t *testing.T) {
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

	mo := NewManagedObject(key, d)
	mockObj := newMockObject("test-ns", "obj-1")
	mo.object = mockObj

	err = mo.Destroy(core.IdleKick)
	if err != nil {
		t.Fatalf("Destroy failed: %v", err)
	}

	if !mockObj.isDestroyed() {
		t.Error("Object should be destroyed")
	}
}

func TestManagedObject_Destroy_ClosesStreams(t *testing.T) {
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

	mo := NewManagedObject(key, d)
	mockObj := newMockObject("test-ns", "obj-1")
	mo.object = mockObj

	// Add streams
	stream1 := newMockServerStream("client-1")
	stream2 := newMockServerStream("client-2")
	mo.RegisterStream(stream1)
	mo.RegisterStream(stream2)

	err = mo.Destroy(core.IdleKick)
	if err != nil {
		t.Fatalf("Destroy failed: %v", err)
	}

	// Verify streams were closed
	if !stream1.isClosed() {
		t.Error("Stream 1 should be closed")
	}
	if !stream2.isClosed() {
		t.Error("Stream 2 should be closed")
	}

	// Verify streams list is cleared
	if len(mo.streams) != 0 {
		t.Error("Streams list should be cleared")
	}
}

// ========== TestManagedObject_Refresh ==========

func TestManagedObject_Refresh(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	discovery := newMockNodeDiscovery(me)
	lock := newRealLock(t) // happy path → real Redis
	if pass, err := lock.Acquire("test-ns", "obj-1", "", formatHolder(me), time.Hour); err != nil || !pass {
		t.Fatalf("setup Acquire failed: pass=%v err=%v", pass, err)
	}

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

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	mo := NewManagedObject(key, d)

	// Refresh should not error and holder value must remain stable
	mo.Refresh()

	// Holder value is the node's creation timestamp (stable, not updated by Refresh)
	rawHolder, _ := lock.GetHolder("test-ns", "obj-1")
	if rawHolder != formatHolder(me) {
		t.Errorf("Holder should remain %q after refresh, got %q", formatHolder(me), rawHolder)
	}

	discovery.Stop()
}

// ========== TestRegisterStream ==========

func TestRegisterStream(t *testing.T) {
	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	mo := NewManagedObject(key, nil)

	stream := newMockServerStream("client-1")
	mo.RegisterStream(stream)

	if len(mo.streams) != 1 {
		t.Errorf("Expected 1 stream, got %d", len(mo.streams))
	}
}

func TestRegisterStream_Multiple(t *testing.T) {
	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	mo := NewManagedObject(key, nil)

	stream1 := newMockServerStream("client-1")
	stream2 := newMockServerStream("client-2")
	stream3 := newMockServerStream("client-3")

	mo.RegisterStream(stream1)
	mo.RegisterStream(stream2)
	mo.RegisterStream(stream3)

	if len(mo.streams) != 3 {
		t.Errorf("Expected 3 streams, got %d", len(mo.streams))
	}
}

// ========== TestUnregisterStream ==========

func TestUnregisterStream(t *testing.T) {
	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	mo := NewManagedObject(key, nil)

	stream := newMockServerStream("client-1")
	mo.RegisterStream(stream)
	mo.UnregisterStream(stream)

	if len(mo.streams) != 0 {
		t.Errorf("Expected 0 streams, got %d", len(mo.streams))
	}
}

func TestUnregisterStream_Multiple(t *testing.T) {
	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	mo := NewManagedObject(key, nil)

	stream1 := newMockServerStream("client-1")
	stream2 := newMockServerStream("client-2")
	stream3 := newMockServerStream("client-3")

	mo.RegisterStream(stream1)
	mo.RegisterStream(stream2)
	mo.RegisterStream(stream3)

	mo.UnregisterStream(stream2)

	if len(mo.streams) != 2 {
		t.Errorf("Expected 2 streams, got %d", len(mo.streams))
	}
}

func TestUnregisterStream_NotFound(t *testing.T) {
	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	mo := NewManagedObject(key, nil)

	// Should not panic
	stream := newMockServerStream("client-1")
	mo.UnregisterStream(stream)

	if len(mo.streams) != 0 {
		t.Errorf("Expected 0 streams, got %d", len(mo.streams))
	}
}

// ========== TestBeginDestroy ==========

func TestBeginDestroy_NoStreams(t *testing.T) {
	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	mo := NewManagedObject(key, nil)

	if mo.IsHalting() {
		t.Error("Should not be halting before BeginDestroy")
	}

	ctx := context.Background()
	done := mo.BeginDestroy(ctx)

	if !mo.IsHalting() {
		t.Error("Should be halting after BeginDestroy")
	}

	// Should return closed channel immediately when no streams
	select {
	case <-done:
		// Success
	case <-time.After(100 * time.Millisecond):
		t.Error("Done channel should be closed immediately when no streams")
	}
}

func TestBeginDestroy_WithStreams(t *testing.T) {
	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	mo := NewManagedObject(key, nil)

	stream1 := newMockServerStream("client-1")
	stream2 := newMockServerStream("client-2")
	mo.RegisterStream(stream1)
	mo.RegisterStream(stream2)

	ctx := context.Background()
	done := mo.BeginDestroy(ctx)

	if !mo.IsHalting() {
		t.Error("Should be halting after BeginDestroy")
	}

	// Verify Halting was called on streams
	waitSignal(t, stream1.haltDone)
	waitSignal(t, stream2.haltDone)
	if !stream1.isHalted() {
		t.Error("Stream 1 should be halted")
	}
	if !stream2.isHalted() {
		t.Error("Stream 2 should be halted")
	}

	// Done should not be closed until streams are closed
	select {
	case <-done:
		t.Error("Done channel should not be closed until streams close")
	case <-time.After(50 * time.Millisecond):
		// Expected
	}

	// Finish receiving client messages
	stream1.finishRecv()
	stream2.finishRecv()

	// Now done should be closed
	select {
	case <-done:
		// Success
	case <-time.After(100 * time.Millisecond):
		t.Error("Done channel should be closed after streams close")
	}
}

func TestBeginDestroy_WaitsForRecvDoneInsteadOfServerContext(t *testing.T) {
	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	mo := NewManagedObject(key, nil)

	stream := newMockServerStream("client-1")
	mo.RegisterStream(stream)

	done := mo.BeginDestroy(context.Background())

	waitSignal(t, stream.haltDone)
	if !stream.isHalted() {
		t.Error("Stream should be halted")
	}

	stream.Close()
	select {
	case <-done:
		t.Error("Done channel should wait for recv end, not server context close")
	case <-time.After(50 * time.Millisecond):
		// Expected: server-side close alone is not the graceful recv-end signal.
	}

	stream.finishRecv()
	select {
	case <-done:
		// Success
	case <-time.After(100 * time.Millisecond):
		t.Error("Done channel should be closed after recv ends")
	}
}

func TestBeginDestroy_Timeout(t *testing.T) {
	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	mo := NewManagedObject(key, nil)

	stream := newMockServerStream("client-1")
	mo.RegisterStream(stream)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	done := mo.BeginDestroy(ctx)

	// Don't close stream - let context timeout

	// Done should be closed after timeout
	select {
	case <-done:
		// Success (context timed out)
	case <-time.After(200 * time.Millisecond):
		t.Error("Done channel should be closed after context timeout")
	}
}

// ========== TestIsHalting ==========

func TestIsHalting(t *testing.T) {
	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	mo := NewManagedObject(key, nil)

	if mo.IsHalting() {
		t.Error("Should not be halting initially")
	}

	mo.halting = true

	if !mo.IsHalting() {
		t.Error("Should be halting after setting flag")
	}
}

// ========== TestInterfaceImplementation ==========

func TestManagedObject_ImplementsInterfaces(t *testing.T) {
	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	mo := NewManagedObject(key, nil)

	// Check interface implementations
	var _ core.ManagedObjectI = mo
	var _ core.WrapObject = mo
}
