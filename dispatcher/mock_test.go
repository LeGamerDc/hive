package dispatcher

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/hashring"
	"github.com/legamerdc/hive/provider"

	"google.golang.org/grpc/metadata"
)

// ========== Mock DistributedLock ==========

// mockDistributedLock is a thread-safe in-memory implementation of DistributedLockI.
// It stores the holder value as-is (opaque string), matching the contract of the real
// Redis implementation—no timestamp parsing or formatting is done here.
//
// Happy-path tests use the real Redis lock (see reallock_test.go). This mock is
// retained ONLY for fault-injection paths (acquireErr/releaseErr/refreshErr/
// getHolderErr) that a live Redis cannot reproduce deterministically.
type mockDistributedLock struct {
	mu      sync.RWMutex
	holders map[string]string // key -> raw holder value

	acquireErr   error
	releaseErr   error
	refreshErr   error
	getHolderErr error
}

func newMockDistributedLock() *mockDistributedLock {
	return &mockDistributedLock{
		holders: make(map[string]string),
	}
}

func (m *mockDistributedLock) key(ns, objectKey string) string {
	return ns + ":" + objectKey
}

func (m *mockDistributedLock) Acquire(ns, objectKey, oldHolder, newHolder string, expire time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.acquireErr != nil {
		return false, m.acquireErr
	}

	key := m.key(ns, objectKey)
	current := m.holders[key]
	if current != oldHolder {
		return false, nil
	}
	m.holders[key] = newHolder
	return true, nil
}

func (m *mockDistributedLock) Release(ns, objectKey, holder string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.releaseErr != nil {
		return false, m.releaseErr
	}

	key := m.key(ns, objectKey)
	if h := m.holders[key]; h == holder {
		delete(m.holders, key)
		return true, nil
	}
	// Key absent also counts as success (idempotent)
	if _, ok := m.holders[key]; !ok {
		return true, nil
	}
	return false, nil
}

// Refresh extends the TTL only when the current holder matches (CAS semantics).
func (m *mockDistributedLock) Refresh(ns, objectKey, holder string, expire time.Duration) (bool, error) {
	if m.refreshErr != nil {
		return false, m.refreshErr
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	key := m.key(ns, objectKey)
	if h, ok := m.holders[key]; ok && h == holder {
		return true, nil
	}
	return false, nil
}

func (m *mockDistributedLock) GetHolder(ns, objectKey string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.getHolderErr != nil {
		return "", m.getHolderErr
	}

	key := m.key(ns, objectKey)
	return m.holders[key], nil
}

// setHolder directly sets the raw holder value for a key (test helper).
func (m *mockDistributedLock) setHolder(ns, objectKey, holder string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	key := m.key(ns, objectKey)
	m.holders[key] = holder
}

var _ provider.DistributedLockI = (*mockDistributedLock)(nil)

// ========== Mock NodeEntry ==========

type mockNodeEntry struct {
	registerKey string
	grpcAddr    string
	migrating   bool
	createTs    int64
}

func newMockNodeEntry(registerKey, grpcAddr string) *mockNodeEntry {
	return &mockNodeEntry{
		registerKey: registerKey,
		grpcAddr:    grpcAddr,
		createTs:    time.Now().Unix(),
	}
}

func (m *mockNodeEntry) RegisterKey() string    { return m.registerKey }
func (m *mockNodeEntry) RegisterValue() string  { return m.grpcAddr }
func (m *mockNodeEntry) GrpcAddr() string       { return m.grpcAddr }
func (m *mockNodeEntry) IsMigrating() bool      { return m.migrating }
func (m *mockNodeEntry) SetMigrating()          { m.migrating = true }
func (m *mockNodeEntry) CreateTimestamp() int64 { return m.createTs }
func (m *mockNodeEntry) Clone() provider.NodeEntryI {
	return &mockNodeEntry{
		registerKey: m.registerKey,
		grpcAddr:    m.grpcAddr,
		migrating:   m.migrating,
		createTs:    m.createTs,
	}
}

var _ provider.NodeEntryI = (*mockNodeEntry)(nil)

// ========== Mock NodeDiscovery ==========

type mockNodeDiscovery struct {
	hosts      []provider.NodeEntryI
	updateChan chan []provider.NodeEntryI
	stopped    bool
	mu         sync.Mutex
}

func newMockNodeDiscovery(hosts ...provider.NodeEntryI) *mockNodeDiscovery {
	return &mockNodeDiscovery{
		hosts:      hosts,
		updateChan: make(chan []provider.NodeEntryI, 10),
	}
}

func (m *mockNodeDiscovery) Watch(ctx context.Context) ([]provider.NodeEntryI, <-chan []provider.NodeEntryI, error) {
	return m.hosts, m.updateChan, nil
}

func (m *mockNodeDiscovery) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.stopped {
		m.stopped = true
		close(m.updateChan)
	}
}

func (m *mockNodeDiscovery) Copy() provider.NodeDiscoveryI {
	m.mu.Lock()
	defer m.mu.Unlock()
	return newMockNodeDiscovery(m.hosts...)
}

func (m *mockNodeDiscovery) UpdateHosts(hosts []provider.NodeEntryI) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.stopped {
		m.hosts = hosts
		select {
		case m.updateChan <- hosts:
		default:
		}
	}
}

var _ provider.NodeDiscoveryI = (*mockNodeDiscovery)(nil)

// ========== Mock WorkerManager ==========

type mockWorkerManager struct {
	mu         sync.RWMutex
	objects    map[string]core.WrapObject // workerKey -> object
	dispatched []core.ObjectKey
	factory    core.ManagedObjectFactory
	shards     int

	dispatchErr    error
	tryDispatchErr error
	tryExecuteErr  error

	stopCh   chan struct{}
	stopped  atomic.Bool
	waitStop chan struct{}
}

func newMockWorkerManager(factory core.ManagedObjectFactory) *mockWorkerManager {
	return &mockWorkerManager{
		objects:  make(map[string]core.WrapObject),
		factory:  factory,
		shards:   16,
		stopCh:   make(chan struct{}),
		waitStop: make(chan struct{}),
	}
}

func (m *mockWorkerManager) Dispatch(key core.ObjectKey, task core.Task) error {
	if m.dispatchErr != nil {
		return m.dispatchErr
	}

	m.mu.Lock()
	m.dispatched = append(m.dispatched, key)

	workerKey := key.WorkerKey()
	obj, exists := m.objects[workerKey]
	if !exists && m.factory != nil {
		// Create new object using factory interface
		mo := m.factory.NewManagedObject(key)
		if err := mo.Init(); err != nil {
			m.mu.Unlock()
			task(nil, err)
			return nil
		}
		m.objects[workerKey] = mo
		obj = mo
	}
	m.mu.Unlock()

	if obj != nil {
		task(obj, nil)
	} else {
		task(nil, core.ErrObjectNotExist)
	}
	return nil
}

func (m *mockWorkerManager) TryDispatch(key core.ObjectKey, task core.Task) error {
	if m.tryDispatchErr != nil {
		return m.tryDispatchErr
	}

	m.mu.RLock()
	obj, exists := m.objects[key.WorkerKey()]
	m.mu.RUnlock()

	if !exists {
		return core.ErrObjectNotExist
	}

	task(obj, nil)
	return nil
}

func (m *mockWorkerManager) TryExecute(key core.ObjectKey, task core.Task) error {
	if m.tryExecuteErr != nil {
		return m.tryExecuteErr
	}

	m.mu.RLock()
	obj, exists := m.objects[key.WorkerKey()]
	m.mu.RUnlock()

	if !exists {
		return core.ErrObjectNotExist
	}

	task(obj, nil)
	return nil
}

func (m *mockWorkerManager) Tick(shard int, round int64) {
	// no-op for mock
}

func (m *mockWorkerManager) Kick(keys []string, reason core.CloseReason) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, key := range keys {
		if obj, ok := m.objects[key]; ok {
			if mo, ok := obj.(core.ManagedObjectI); ok {
				_ = mo.Destroy(reason)
			}
			delete(m.objects, key)
		}
	}
}

func (m *mockWorkerManager) Kill(key core.ObjectKey) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key.WorkerKey())
}

func (m *mockWorkerManager) CheckAndKickObjects(isMe func(key core.ObjectKey) bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for key, obj := range m.objects {
		objKey := obj.Key()
		if !isMe(objKey) {
			if mo, ok := obj.(core.ManagedObjectI); ok {
				_ = mo.Destroy(core.Migrating)
			}
			delete(m.objects, key)
		}
	}
}

func (m *mockWorkerManager) Stop() {
	if m.stopped.CompareAndSwap(false, true) {
		close(m.stopCh)
	}
}

func (m *mockWorkerManager) WaitStop() {
	<-m.stopCh
	close(m.waitStop)
}

func (m *mockWorkerManager) Exist(key core.ObjectKey) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, exists := m.objects[key.WorkerKey()]
	return exists
}

func (m *mockWorkerManager) Shards() int {
	return m.shards
}

func (m *mockWorkerManager) Count() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return int64(len(m.objects))
}

func (m *mockWorkerManager) IterateShard(shard int, fn func(key core.ObjectKey, dispatch func(core.Task) error) bool) {
	m.mu.RLock()
	objs := make([]core.WrapObject, 0, len(m.objects))
	for _, obj := range m.objects {
		objs = append(objs, obj)
	}
	m.mu.RUnlock()

	for _, obj := range objs {
		dispatch := func(task core.Task) error {
			task(obj, nil)
			return nil
		}
		if fn(obj.Key(), dispatch) {
			break
		}
	}
}

func (m *mockWorkerManager) addObject(obj core.WrapObject) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[obj.Key().WorkerKey()] = obj
}

func (m *mockWorkerManager) getDispatched() []core.ObjectKey {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]core.ObjectKey, len(m.dispatched))
	copy(result, m.dispatched)
	return result
}

var _ provider.WorkerManagerI = (*mockWorkerManager)(nil)

// mockWorkerManagerCreator returns a WorkerManagerCreator that creates a mockWorkerManager
func mockWorkerManagerCreator() (provider.WorkerManagerCreator, *mockWorkerManager) {
	var wm *mockWorkerManager
	creator := func(factory core.ManagedObjectFactory) provider.WorkerManagerI {
		wm = newMockWorkerManager(factory)
		return wm
	}
	return creator, wm
}

// ========== Mock WorkerManager Blocking ==========

// mockWorkerManagerBlocking is a WorkerManager that blocks Dispatch (doesn't call tasks)
type mockWorkerManagerBlocking struct {
	*mockWorkerManager
}

func newMockWorkerManagerBlocking(factory core.ManagedObjectFactory) *mockWorkerManagerBlocking {
	return &mockWorkerManagerBlocking{
		mockWorkerManager: newMockWorkerManager(factory),
	}
}

func (m *mockWorkerManagerBlocking) Dispatch(key core.ObjectKey, task core.Task) error {
	// Don't call the task, simulate blocking
	return nil
}

// mockWorkerManagerBlockingCreator returns a WorkerManagerCreator that creates a mockWorkerManagerBlocking
func mockWorkerManagerBlockingCreator() (provider.WorkerManagerCreator, *mockWorkerManagerBlocking) {
	var wm *mockWorkerManagerBlocking
	creator := func(factory core.ManagedObjectFactory) provider.WorkerManagerI {
		wm = newMockWorkerManagerBlocking(factory)
		return wm
	}
	return creator, wm
}

// ========== Mock Object ==========

type mockObject struct {
	ns            string
	objectKey     string
	destroyed     bool
	destroyReason core.CloseReason
	tickCount     int64
	mu            sync.Mutex
}

func newMockObject(ns, objectKey string) *mockObject {
	return &mockObject{
		ns:        ns,
		objectKey: objectKey,
	}
}

func (m *mockObject) Destroy(ns, objectKey string, reason core.CloseReason) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.destroyed = true
	m.destroyReason = reason
	return nil
}

func (m *mockObject) Tick(tickCount int64, nowMilli int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tickCount = tickCount
	return nil
}

func (m *mockObject) OnConnect(ss core.ServerStream) core.ObjectStreamHandler {
	return nil
}

func (m *mockObject) isDestroyed() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.destroyed
}

var _ core.ObjectI = (*mockObject)(nil)

// ========== Mock ObjectInit ==========

type mockObjectInit struct {
	initErr error
	objects map[string]*mockObject
	mu      sync.Mutex
}

func newMockObjectInit() *mockObjectInit {
	return &mockObjectInit{
		objects: make(map[string]*mockObject),
	}
}

func (m *mockObjectInit) InitObject(ns, objectKey string) (core.ObjectI, error) {
	if m.initErr != nil {
		return nil, m.initErr
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	obj := newMockObject(ns, objectKey)
	m.objects[ns+":"+objectKey] = obj
	return obj, nil
}

var _ core.ObjectInitI = (*mockObjectInit)(nil)

// ========== Mock ServerStream ==========

type mockServerStream struct {
	clientName string
	sendErr    error
	haltingErr error
	messages   [][]byte
	closed     bool
	halted     bool
	ctx        context.Context
	cancelFn   context.CancelFunc
	recvDone   chan struct{}
	recvOnce   sync.Once
	haltDone   chan struct{}
	haltOnce   sync.Once
	mu         sync.Mutex
}

func newMockServerStream(clientName string) *mockServerStream {
	ctx, cancel := context.WithCancel(context.Background())
	return &mockServerStream{
		clientName: clientName,
		messages:   make([][]byte, 0),
		ctx:        ctx,
		cancelFn:   cancel,
		recvDone:   make(chan struct{}),
		haltDone:   make(chan struct{}),
	}
}

func (m *mockServerStream) ConfirmConnected(_ metadata.MD) error {
	return nil
}

func (m *mockServerStream) Context() context.Context {
	return m.ctx
}

func (m *mockServerStream) RecvDone() <-chan struct{} {
	return m.recvDone
}

func (m *mockServerStream) Send(ctx context.Context, api int32, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.sendErr != nil {
		return m.sendErr
	}

	m.messages = append(m.messages, data)
	return nil
}

func (m *mockServerStream) Halting() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.haltingErr != nil {
		return m.haltingErr
	}
	m.halted = true
	m.haltOnce.Do(func() { close(m.haltDone) })
	return nil
}

func (m *mockServerStream) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	m.cancelFn()
}

func (m *mockServerStream) finishRecv() {
	m.recvOnce.Do(func() {
		close(m.recvDone)
	})
}

func (m *mockServerStream) isClosed() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.closed
}

func (m *mockServerStream) isHalted() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.halted
}

var _ core.ServerStream = (*mockServerStream)(nil)

// ========== Mock HashringI ==========

type mockHashring struct {
	myHost      provider.NodeEntryI
	hostMap     map[string]provider.NodeEntryI // routeKey -> host
	keyToHost   map[string]string              // routeKey -> registerKey
	hostExist   map[string]bool
	suddenDeath map[string]bool
}

func newMockHashring(myHost provider.NodeEntryI) *mockHashring {
	return &mockHashring{
		myHost:      myHost,
		hostMap:     make(map[string]provider.NodeEntryI),
		keyToHost:   make(map[string]string),
		hostExist:   make(map[string]bool),
		suddenDeath: make(map[string]bool),
	}
}

func (m *mockHashring) GetMyHost() provider.NodeEntryI {
	return m.myHost
}

func (m *mockHashring) GetHostByKey(key string) string {
	if host, ok := m.keyToHost[key]; ok {
		return host
	}
	// Default to my host
	if m.myHost != nil {
		return m.myHost.RegisterKey()
	}
	return ""
}

func (m *mockHashring) HostExist(registerKey string, registerTs int64) bool {
	if exist, ok := m.hostExist[registerKey]; ok {
		return exist
	}
	// Check if host is in hostMap with matching timestamp
	if host, ok := m.hostMap[registerKey]; ok {
		return host.CreateTimestamp() == registerTs
	}
	return false
}

func (m *mockHashring) IsSuddenDeath(registerKey string) bool {
	return m.suddenDeath[registerKey]
}

func (m *mockHashring) String() string {
	return "mock hashring"
}

func (m *mockHashring) setKeyToHost(routeKey, registerKey string) {
	m.keyToHost[routeKey] = registerKey
}

func (m *mockHashring) addHost(host provider.NodeEntryI) {
	m.hostMap[host.RegisterKey()] = host
	m.hostExist[host.RegisterKey()] = true
}

func (m *mockHashring) setSuddenDeath(registerKey string, value bool) {
	m.suddenDeath[registerKey] = value
}

var _ hashring.HashringI = (*mockHashring)(nil)
