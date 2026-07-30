package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/provider"
)

// ========== TestOccupy ==========

func TestOccupy_Success(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	lock := newRealLock(t) // happy path → real Redis
	objectInit := newMockObjectInit()

	mockHR := newMockHashring(me)
	mockHR.addHost(me)

	om := &ObjectManager{
		ctx:        ctx,
		config:     DefaultOptions(),
		lock:       lock,
		me:         me,
		objectInit: objectInit,
		closeWait:  make(chan struct{}),
	}
	om.hash.Store(mockHR)

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	obj, err := om.Occupy(key)
	if err != nil {
		t.Fatalf("Occupy failed: %v", err)
	}
	if obj == nil {
		t.Fatal("Object should not be nil")
	}

	// Verify lock was acquired with the stable holder value
	rawHolder, _ := lock.GetHolder("test-ns", "obj-1")
	registerKey, _ := parseHolder(rawHolder)
	if registerKey != "node-1" {
		t.Errorf("Lock holder registerKey should be node-1, got: %s (raw: %s)", registerKey, rawHolder)
	}
	// Verify the holder value matches what formatHolder produces
	if rawHolder != formatHolder(me) {
		t.Errorf("Lock holder should be %q, got %q", formatHolder(me), rawHolder)
	}
}

func TestOccupy_WrongNode(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	other := newMockNodeEntry("node-2", "localhost:8081")
	lock := newRealLock(t) // happy path (rejected before Acquire) → real Redis
	objectInit := newMockObjectInit()

	mockHR := newMockHashring(me)
	mockHR.addHost(me)
	mockHR.addHost(other)
	mockHR.setKeyToHost("route-1", "node-2")

	om := &ObjectManager{
		ctx:        ctx,
		config:     DefaultOptions(),
		lock:       lock,
		me:         me,
		objectInit: objectInit,
		closeWait:  make(chan struct{}),
	}
	om.hash.Store(mockHR)

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	_, err := om.Occupy(key)
	if !errors.Is(err, core.ErrWrongNode) {
		t.Errorf("Occupy should return ErrWrongNode, got: %v", err)
	}
}

func TestOccupy_Migrating(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	me.SetMigrating()
	lock := newRealLock(t) // happy path (rejected before Acquire) → real Redis
	objectInit := newMockObjectInit()

	mockHR := newMockHashring(me)
	mockHR.addHost(me)

	om := &ObjectManager{
		ctx:        ctx,
		config:     DefaultOptions(),
		lock:       lock,
		me:         me,
		objectInit: objectInit,
		closeWait:  make(chan struct{}),
	}
	om.hash.Store(mockHR)

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	_, err := om.Occupy(key)
	if !errors.Is(err, core.ErrWrongNode) {
		t.Errorf("Occupy should return ErrWrongNode when migrating, got: %v", err)
	}
}

func TestOccupy_LockConflict(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	other := newMockNodeEntry("node-2", "localhost:8081")
	lock := newRealLock(t) // happy path (real contention) → real Redis
	objectInit := newMockObjectInit()

	// Lock genuinely held by node-2 via a real CAS Acquire.
	if pass, err := lock.Acquire("test-ns", "obj-1", "", formatHolder(other), time.Hour); err != nil || !pass {
		t.Fatalf("setup Acquire as other failed: pass=%v err=%v", pass, err)
	}

	mockHR := newMockHashring(me)
	mockHR.addHost(me)
	mockHR.addHost(other)
	// node-2 exists in the ring (not down)
	mockHR.hostExist["node-2"] = true

	om := &ObjectManager{
		ctx:        ctx,
		config:     DefaultOptions(),
		lock:       lock,
		me:         me,
		objectInit: objectInit,
		closeWait:  make(chan struct{}),
	}
	om.hash.Store(mockHR)

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	_, err := om.Occupy(key)
	if !errors.Is(err, core.ErrWrongFlag) {
		t.Errorf("Occupy should return ErrWrongFlag when lock conflict, got: %v", err)
	}
}

func TestOccupy_HolderDown(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	lock := newRealLock(t) // happy path (real CAS steal) → real Redis
	objectInit := newMockObjectInit()

	// node-2 created 100 seconds ago (old enough to be considered down); plant it
	// via a real Acquire so node-1's steal exercises the real CAS.
	oldTs := time.Now().Unix() - 100
	if pass, err := lock.Acquire("test-ns", "obj-1", "", fmt.Sprintf("node-2_%d", oldTs), time.Hour); err != nil || !pass {
		t.Fatalf("setup Acquire as node-2 failed: pass=%v err=%v", pass, err)
	}

	mockHR := newMockHashring(me)
	mockHR.addHost(me)
	// node-2 is NOT in the ring (down)

	om := &ObjectManager{
		ctx:        ctx,
		config:     DefaultOptions(),
		lock:       lock,
		me:         me,
		objectInit: objectInit,
		closeWait:  make(chan struct{}),
	}
	om.hash.Store(mockHR)

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	obj, err := om.Occupy(key)
	if err != nil {
		t.Fatalf("Occupy should succeed when holder is down, got: %v", err)
	}
	if obj == nil {
		t.Fatal("Object should not be nil")
	}

	// Lock should now be held by node-1
	rawHolder, _ := lock.GetHolder("test-ns", "obj-1")
	registerKey, _ := parseHolder(rawHolder)
	if registerKey != "node-1" {
		t.Errorf("Lock holder should be node-1, got: %s (raw: %s)", registerKey, rawHolder)
	}
}

func TestOccupy_SuddenDeath(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	lock := newRealLock(t) // happy path (rejection, no CAS) → real Redis
	objectInit := newMockObjectInit()

	// node-2 created 5 seconds ago (within sudden death window); plant via real Acquire.
	recentTs := time.Now().Unix() - 5
	if pass, err := lock.Acquire("test-ns", "obj-1", "", fmt.Sprintf("node-2_%d", recentTs), time.Hour); err != nil || !pass {
		t.Fatalf("setup Acquire as node-2 failed: pass=%v err=%v", pass, err)
	}

	mockHR := newMockHashring(me)
	mockHR.addHost(me)
	mockHR.setSuddenDeath("node-2", true)

	om := &ObjectManager{
		ctx:        ctx,
		config:     DefaultOptions(),
		lock:       lock,
		me:         me,
		objectInit: objectInit,
		closeWait:  make(chan struct{}),
	}
	om.hash.Store(mockHR)

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	_, err := om.Occupy(key)
	if !errors.Is(err, core.ErrWrongFlag) {
		t.Errorf("Occupy should return ErrWrongFlag during sudden death, got: %v", err)
	}
}

func TestOccupy_InitFail(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	lock := newRealLock(t) // happy path (verifies real lock rollback) → real Redis
	objectInit := newMockObjectInit()
	objectInit.initErr = errors.New("init failed")

	mockHR := newMockHashring(me)
	mockHR.addHost(me)

	om := &ObjectManager{
		ctx:        ctx,
		config:     DefaultOptions(),
		lock:       lock,
		me:         me,
		objectInit: objectInit,
		closeWait:  make(chan struct{}),
	}
	om.hash.Store(mockHR)

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	_, err := om.Occupy(key)
	if err == nil {
		t.Fatal("Occupy should fail when init fails")
	}

	// Verify lock was rolled back (released after init failure)
	rawHolder, _ := lock.GetHolder("test-ns", "obj-1")
	if rawHolder != "" {
		t.Errorf("Lock should be released after init failure, holder: %s", rawHolder)
	}
}

func TestOccupy_Stateless(t *testing.T) {
	ctx := t.Context()

	objectInit := newMockObjectInit()

	om := &ObjectManager{
		ctx:        ctx,
		config:     DefaultOptions(),
		objectInit: objectInit,
		closeWait:  make(chan struct{}),
	}

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	obj, err := om.Occupy(key)
	if err != nil {
		t.Fatalf("Occupy should succeed in stateless mode, got: %v", err)
	}
	if obj == nil {
		t.Fatal("Object should not be nil")
	}
}

func TestOccupy_NoHashring(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	lock := newRealLock(t) // happy path (rejected before Acquire) → real Redis
	objectInit := newMockObjectInit()

	om := &ObjectManager{
		ctx:        ctx,
		config:     DefaultOptions(),
		lock:       lock,
		me:         me,
		objectInit: objectInit,
		closeWait:  make(chan struct{}),
		// hash not set
	}

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	_, err := om.Occupy(key)
	if !errors.Is(err, core.ErrRetry) {
		t.Errorf("Occupy should return ErrRetry when hashring not ready, got: %v", err)
	}
}

func TestOccupy_GetHolderError(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	// Fault injection: a live Redis cannot deterministically fail GetHolder, so
	// this path keeps the mock.
	lock := newMockDistributedLock()
	lock.getHolderErr = errors.New("redis error")
	objectInit := newMockObjectInit()

	mockHR := newMockHashring(me)
	mockHR.addHost(me)

	om := &ObjectManager{
		ctx:        ctx,
		config:     DefaultOptions(),
		lock:       lock,
		me:         me,
		objectInit: objectInit,
		closeWait:  make(chan struct{}),
	}
	om.hash.Store(mockHR)

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	_, err := om.Occupy(key)
	if !errors.Is(err, core.ErrRetry) {
		t.Errorf("Occupy should return ErrRetry when GetHolder fails, got: %v", err)
	}
}

func TestOccupy_AcquireError(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	// Fault injection: a live Redis cannot deterministically fail Acquire, so
	// this path keeps the mock.
	lock := newMockDistributedLock()
	lock.acquireErr = errors.New("acquire failed")
	objectInit := newMockObjectInit()

	mockHR := newMockHashring(me)
	mockHR.addHost(me)

	om := &ObjectManager{
		ctx:        ctx,
		config:     DefaultOptions(),
		lock:       lock,
		me:         me,
		objectInit: objectInit,
		closeWait:  make(chan struct{}),
	}
	om.hash.Store(mockHR)

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	_, err := om.Occupy(key)
	if !errors.Is(err, core.ErrRetry) {
		t.Errorf("Occupy should return ErrRetry when Acquire fails, got: %v", err)
	}
}

// ========== TestRefresh ==========

func TestRefresh(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	lock := newRealLock(t) // happy path → real Redis
	// Acquire the lock as ourselves first (real CAS, not a planted holder).
	if pass, err := lock.Acquire("test-ns", "obj-1", "", formatHolder(me), time.Hour); err != nil || !pass {
		t.Fatalf("setup Acquire failed: pass=%v err=%v", pass, err)
	}

	om := &ObjectManager{
		ctx:       ctx,
		config:    DefaultOptions(),
		lock:      lock,
		me:        me,
		closeWait: make(chan struct{}),
	}

	// Refresh should CAS-match our own holder and leave the value unchanged.
	om.Refresh("test-ns", "obj-1")

	rawHolder, _ := lock.GetHolder("test-ns", "obj-1")
	if rawHolder != formatHolder(me) {
		t.Errorf("Holder should remain %q after refresh, got %q", formatHolder(me), rawHolder)
	}

	// A foreign holder must fail the CAS (real Redis Lua CAS).
	pass, err := lock.Refresh("test-ns", "obj-1", "someone_else_1", time.Hour)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if pass {
		t.Error("Refresh with foreign holder should fail the CAS")
	}
}

func TestRefresh_NoLock(t *testing.T) {
	ctx := t.Context()

	om := &ObjectManager{
		ctx:       ctx,
		config:    DefaultOptions(),
		closeWait: make(chan struct{}),
	}

	// Should not panic
	om.Refresh("test-ns", "obj-1")
}

func TestRefresh_Error(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	// Fault injection: a live Redis cannot deterministically fail Refresh, so
	// this path keeps the mock.
	lock := newMockDistributedLock()
	lock.refreshErr = errors.New("refresh error")
	lock.setHolder("test-ns", "obj-1", formatHolder(me))

	om := &ObjectManager{
		ctx:       ctx,
		config:    DefaultOptions(),
		lock:      lock,
		me:        me,
		closeWait: make(chan struct{}),
	}

	// Should not panic even if refresh fails
	om.Refresh("test-ns", "obj-1")
}

// ========== TestDestroy_ReleaseLock ==========

func TestDestroy_ReleaseLock(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	lock := newRealLock(t) // happy path → real Redis
	if pass, err := lock.Acquire("test-ns", "obj-1", "", formatHolder(me), time.Hour); err != nil || !pass {
		t.Fatalf("setup Acquire failed: pass=%v err=%v", pass, err)
	}

	om := &ObjectManager{
		ctx:       ctx,
		config:    DefaultOptions(),
		lock:      lock,
		me:        me,
		closeWait: make(chan struct{}),
	}

	om.Destroy("test-ns", "obj-1")

	// Verify lock was released
	rawHolder, _ := lock.GetHolder("test-ns", "obj-1")
	if rawHolder != "" {
		t.Errorf("Lock should be released, holder: %s", rawHolder)
	}
}

func TestDestroy_NoLock(t *testing.T) {
	ctx := t.Context()

	om := &ObjectManager{
		ctx:       ctx,
		config:    DefaultOptions(),
		closeWait: make(chan struct{}),
	}

	// Should not panic
	om.Destroy("test-ns", "obj-1")
}

// ========== TestIsMe ==========

func TestIsMe_Stateful_MyKey(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	mockHR := newMockHashring(me)
	mockHR.addHost(me)

	om := &ObjectManager{
		ctx:       ctx,
		config:    DefaultOptions(),
		closeWait: make(chan struct{}),
	}
	om.hash.Store(mockHR)

	if !om.IsMe("any-key") {
		t.Error("IsMe should return true for keys routed to this node")
	}
}

func TestIsMe_Stateful_OtherKey(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	mockHR := newMockHashring(me)
	mockHR.addHost(me)
	mockHR.setKeyToHost("other-key", "node-2")

	om := &ObjectManager{
		ctx:       ctx,
		config:    DefaultOptions(),
		closeWait: make(chan struct{}),
	}
	om.hash.Store(mockHR)

	if om.IsMe("other-key") {
		t.Error("IsMe should return false for keys routed to other nodes")
	}
}

func TestObjectManager_IsMe_Stateless(t *testing.T) {
	ctx := t.Context()

	om := &ObjectManager{
		ctx:       ctx,
		config:    DefaultOptions(),
		closeWait: make(chan struct{}),
	}

	if !om.IsMe("any-key") {
		t.Error("IsMe should return true in stateless mode")
	}
}

// ========== TestCheckHostDown ==========

func TestCheckHostDown_HostExists(t *testing.T) {
	me := newMockNodeEntry("node-1", "localhost:8080")
	other := newMockNodeEntry("node-2", "localhost:8081")

	mockHR := newMockHashring(me)
	mockHR.addHost(me)
	mockHR.addHost(other)

	if checkHostDown(mockHR, "node-2", other.CreateTimestamp()) {
		t.Error("Host should not be down when it exists with matching timestamp")
	}
}

func TestCheckHostDown_HostNotExists_RecentTimestamp(t *testing.T) {
	me := newMockNodeEntry("node-1", "localhost:8080")
	mockHR := newMockHashring(me)
	mockHR.addHost(me)

	recentTs := time.Now().Unix() - 5 // within sudden death window

	if checkHostDown(mockHR, "node-2", recentTs) {
		t.Error("Host should not be considered down within sudden death window")
	}
}

func TestCheckHostDown_HostNotExists_OldTimestamp(t *testing.T) {
	me := newMockNodeEntry("node-1", "localhost:8080")
	mockHR := newMockHashring(me)
	mockHR.addHost(me)

	oldTs := time.Now().Unix() - 100 // beyond sudden death window

	if !checkHostDown(mockHR, "node-2", oldTs) {
		t.Error("Host should be considered down after sudden death window")
	}
}

// ========== TestParseHolder / TestFormatHolder ==========

func TestFormatHolder(t *testing.T) {
	me := newMockNodeEntry("node-1", "localhost:8080")
	v := formatHolder(me)
	expected := fmt.Sprintf("node-1_%d", me.CreateTimestamp())
	if v != expected {
		t.Errorf("formatHolder = %q, want %q", v, expected)
	}
}

func TestFormatHolder_WithUnderscore(t *testing.T) {
	me := &mockNodeEntry{registerKey: "node_with_underscore", createTs: 1234567890}
	v := formatHolder(me)
	expected := "node_with_underscore_1234567890"
	if v != expected {
		t.Errorf("formatHolder = %q, want %q", v, expected)
	}
}

func TestParseHolder(t *testing.T) {
	tests := []struct {
		input   string
		wantKey string
		wantTs  int64
	}{
		{"node-1_1704067200", "node-1", 1704067200},
		{"node_with_underscore_1234567890", "node_with_underscore", 1234567890},
		{"", "", 0},
		{"nounderscore", "nounderscore", 0},
	}

	for _, tc := range tests {
		key, ts := parseHolder(tc.input)
		if key != tc.wantKey || ts != tc.wantTs {
			t.Errorf("parseHolder(%q) = (%q, %d), want (%q, %d)",
				tc.input, key, ts, tc.wantKey, tc.wantTs)
		}
	}
}

func TestFormatParseRoundTrip(t *testing.T) {
	entries := []provider.NodeEntryI{
		newMockNodeEntry("node-1", ""),
		&mockNodeEntry{registerKey: "node_with_underscore", createTs: 9999999999},
		&mockNodeEntry{registerKey: "a_b_c", createTs: 1},
	}

	for _, me := range entries {
		v := formatHolder(me)
		key, ts := parseHolder(v)
		if key != me.RegisterKey() || ts != me.CreateTimestamp() {
			t.Errorf("round-trip failed for %q: got (%q, %d)", me.RegisterKey(), key, ts)
		}
	}
}

// ========== TestStart ==========

func TestStart_RingUpdate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	me := newMockNodeEntry("node-1", "localhost:8080")
	other := newMockNodeEntry("node-2", "localhost:8081")
	// discovery stays mocked: the test drives a deterministic ring change via
	// UpdateHosts, which a live etcd cannot reproduce with controlled timing.
	discovery := newMockNodeDiscovery(me, other)
	lock := newRealLock(t) // lock is incidental here → real Redis
	objectInit := newMockObjectInit()

	var wm *mockWorkerManager
	wmCreator := func(factory core.ManagedObjectFactory) provider.WorkerManagerI {
		wm = newMockWorkerManager(factory)
		return wm
	}

	d, err := NewDispatcher(ctx,
		WithStateful(discovery, me, lock),
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	time.Sleep(100 * time.Millisecond)

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}
	mo := NewManagedObject(key, d)
	mo.object = newMockObject("test-ns", "obj-1")
	wm.addObject(mo)

	discovery.UpdateHosts([]provider.NodeEntryI{me})

	time.Sleep(100 * time.Millisecond)

	discovery.Stop()
	cancel()
}

func TestStart_Shutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	me := newMockNodeEntry("node-1", "localhost:8080")
	// discovery stays mocked to drive a deterministic shutdown sequence.
	discovery := newMockNodeDiscovery(me)
	lock := newRealLock(t) // lock is incidental here → real Redis
	objectInit := newMockObjectInit()
	wmCreator, _ := mockWorkerManagerCreator()

	d, err := NewDispatcher(ctx,
		WithStateful(discovery, me, lock),
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	time.Sleep(100 * time.Millisecond)

	cancel()

	done := make(chan struct{})
	go func() {
		d.om.WaitClose()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("WaitClose blocked for too long")
	}

	discovery.Stop()
}

// ========== TestWaitClose ==========

func TestWaitClose(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	objectInit := newMockObjectInit()
	wmCreator, _ := mockWorkerManagerCreator()

	d, err := NewDispatcher(ctx,
		WithWorkerManagerCreator(wmCreator),
		WithObjectInit(objectInit),
	)
	if err != nil {
		t.Fatalf("NewDispatcher failed: %v", err)
	}

	cancel()

	done := make(chan struct{})
	go func() {
		d.om.WaitClose()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("WaitClose blocked for too long")
	}
}

// ========== TestOccupy_SameHolder ==========

func TestOccupy_SameHolder(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	lock := newRealLock(t) // happy path → real Redis
	objectInit := newMockObjectInit()

	// Lock already held by this node with its stable holder value (self-repair path).
	if pass, err := lock.Acquire("test-ns", "obj-1", "", formatHolder(me), time.Hour); err != nil || !pass {
		t.Fatalf("setup Acquire failed: pass=%v err=%v", pass, err)
	}

	mockHR := newMockHashring(me)
	mockHR.addHost(me)

	om := &ObjectManager{
		ctx:        ctx,
		config:     DefaultOptions(),
		lock:       lock,
		me:         me,
		objectInit: objectInit,
		closeWait:  make(chan struct{}),
	}
	om.hash.Store(mockHR)

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	obj, err := om.Occupy(key)
	if err != nil {
		t.Fatalf("Occupy should succeed when we already hold the lock, got: %v", err)
	}
	if obj == nil {
		t.Fatal("Object should not be nil")
	}
}

func TestOccupy_NilObjectInit(t *testing.T) {
	ctx := t.Context()

	om := &ObjectManager{
		ctx:        ctx,
		config:     DefaultOptions(),
		objectInit: nil,
		closeWait:  make(chan struct{}),
	}

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	obj, err := om.Occupy(key)
	if err != nil {
		t.Fatalf("Occupy should succeed with nil objectInit, got: %v", err)
	}
	if obj != nil {
		t.Error("Object should be nil when objectInit is nil")
	}
}

func TestOccupy_WithCustomExpire(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	lock := newRealLock(t) // happy path → real Redis
	objectInit := newMockObjectInit()

	mockHR := newMockHashring(me)
	mockHR.addHost(me)

	opts := DefaultOptions()
	opts.HoldFlagExpire = 12 * time.Hour

	om := &ObjectManager{
		ctx:        ctx,
		config:     opts,
		lock:       lock,
		me:         me,
		objectInit: objectInit,
		closeWait:  make(chan struct{}),
	}
	om.hash.Store(mockHR)

	key := core.ObjectKey{
		Namespace: "test-ns",
		RouteKey:  "route-1",
		ObjectKey: "obj-1",
	}

	obj, err := om.Occupy(key)
	if err != nil {
		t.Fatalf("Occupy failed: %v", err)
	}
	if obj == nil {
		t.Fatal("Object should not be nil")
	}
}

func TestRefresh_WithCustomExpire(t *testing.T) {
	ctx := t.Context()

	me := newMockNodeEntry("node-1", "localhost:8080")
	lock := newRealLock(t) // happy path → real Redis
	if pass, err := lock.Acquire("test-ns", "obj-1", "", formatHolder(me), time.Hour); err != nil || !pass {
		t.Fatalf("setup Acquire failed: pass=%v err=%v", pass, err)
	}

	opts := DefaultOptions()
	opts.HoldFlagExpire = 12 * time.Hour

	om := &ObjectManager{
		ctx:       ctx,
		config:    opts,
		lock:      lock,
		me:        me,
		closeWait: make(chan struct{}),
	}

	om.Refresh("test-ns", "obj-1")

	// Holder value must remain unchanged after refresh
	rawHolder, _ := lock.GetHolder("test-ns", "obj-1")
	if rawHolder != formatHolder(me) {
		t.Errorf("Holder should be unchanged after refresh, got %q", rawHolder)
	}
}
