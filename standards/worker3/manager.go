package worker3

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/legamerdc/hive/algo/container/concurrenthashmap"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/provider"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type workerKey struct{ namespace, object string }

func keyOf(k core.ObjectKey) workerKey { return workerKey{k.Namespace, k.ObjectKey} }
func (k workerKey) Hash() uint32 {
	var d xxhash.Digest
	d.Reset()
	_, _ = d.WriteString(k.namespace)
	_, _ = d.WriteString(":")
	_, _ = d.WriteString(k.object)
	return uint32(d.Sum64()) //nolint:gosec // 只截取 hash 低位选择桶。
}

type eventKind uint8

const (
	migrateEvent eventKind = iota
	stopEvent
)

type managerEvent struct {
	kind  eventKind
	isMe  func(core.ObjectKey) bool
	reply chan struct{}
}

// testHooks 在启动前固定，生产环境全部为 nil。boundary 只用于冷路径交接门闩。
// inAdmit 是唯一在桶锁内执行的测试挂钩，不属于用户回调。
type testHooks struct {
	beforeCreate func()
	inAdmit      func()
	managerEvent func(string)
	beforeNotify func()
	boundary     func(string, *worker)
}

// Manager 实现 provider.WorkerManagerI；必须通过 New 构造。
type Manager struct {
	factory       core.ManagedObjectFactory
	config        Config
	workers       *concurrenthashmap.ConcurrentHashMap[workerKey, *worker]
	failures      failureTable
	metrics       *metrics
	closed        atomic.Bool
	live          atomic.Int64
	destroySem    chan struct{}
	inbox         chan managerEvent
	done, allDone chan struct{}
	allDoneOnce   sync.Once
	clock         func() time.Time
	hooks         testHooks
}

var _ provider.WorkerManagerI = (*Manager)(nil)

// New 创建并启动管理器。配置从 Defaults() 开始，按顺序应用 overrides（nil 跳过），用法见 Config。
// factory 为 nil 或配置取值非法时 panic。
func New(factory core.ManagedObjectFactory, overrides ...func(*Config)) *Manager {
	return newManager(factory, time.Now, testHooks{}, overrides...)
}
func newManager(factory core.ManagedObjectFactory, clock func() time.Time, hooks testHooks, overrides ...func(*Config)) *Manager {
	if factory == nil {
		panic("worker3: nil ManagedObjectFactory")
	}
	c := buildConfig(overrides)
	m := &Manager{factory: factory, config: c, workers: concurrenthashmap.New[workerKey, *worker](c.HashMax),
		metrics: initMetrics(), destroySem: make(chan struct{}, c.DestroyConcurrency), inbox: make(chan managerEvent, inboxSize),
		done: make(chan struct{}), allDone: make(chan struct{}), clock: clock, hooks: hooks}
	m.failures.clock, m.failures.window, m.failures.gauge = clock, c.InitFailureWindow, m.metrics.failures
	go m.loop()
	return m
}
func (m *Manager) boundary(name string, w *worker) {
	if m.hooks.boundary != nil {
		m.hooks.boundary(name, w)
	}
}

// Dispatch 向共享 FIFO 投递业务任务；不存在时单飞创建，关闭后拒绝新 RPC。
func (m *Manager) Dispatch(key core.ObjectKey, task core.Task) error {
	if m.closed.Load() {
		return m.dispatchResult(core.ErrClosing)
	}
	if task == nil {
		return status.Error(codes.InvalidArgument, "worker3: nil task")
	}
	k := keyOf(key)
	if w, ok := m.workers.Get(k); ok {
		return m.dispatchResult(w.enqueue(task, true, true))
	}
	if _, err := m.failures.lookup(k); err != nil {
		m.metrics.dispatchErrors.WithLabelValues("backoff").Inc()
		return err
	}
	if m.hooks.beforeCreate != nil {
		m.hooks.beforeCreate()
	}
	w, created, err := m.admit(key)
	if err != nil {
		return err
	}
	if created {
		go w.run()
	}
	return m.dispatchResult(w.enqueue(task, true, true))
}

// admit 只分配元数据；屏障、失败表复查、live++ 与发布同属桶写锁临界区。
func (m *Manager) admit(key core.ObjectKey) (w *worker, created bool, err error) {
	backoff := false
	m.workers.GetOrSetAndDo(keyOf(key), func() (*worker, bool) {
		if m.closed.Load() {
			err = core.ErrClosing
			return nil, false
		}
		if m.hooks.inAdmit != nil {
			m.hooks.inAdmit()
		}
		if strings.Contains(key.Namespace, ":") {
			err = status.Error(codes.InvalidArgument, "worker3: namespace contains colon")
			return nil, false
		}
		inherited, e := m.failures.lookup(keyOf(key))
		if e != nil {
			backoff = true
			err = e
			return nil, false
		}
		w = newWorker(m, key, inherited)
		m.live.Add(1)
		created = true
		return w, true
	}, func(found *worker) { w = found })
	// 已出桶锁；按准入结果分类，记录中的 ErrClosing 也只计 backoff。
	if backoff {
		m.metrics.dispatchErrors.WithLabelValues("backoff").Inc()
	} else if errors.Is(err, core.ErrClosing) {
		m.metrics.dispatchErrors.WithLabelValues("closing").Inc()
	}
	return
}

// TryDispatch 只投递到已有实例；halting 中仍接纳，封口后视为不存在。
func (m *Manager) TryDispatch(key core.ObjectKey, task core.Task) error {
	if w, ok := m.workers.Get(keyOf(key)); ok {
		return m.dispatchResult(w.enqueue(task, true, false))
	}
	return core.ErrObjectNotExist
}

// TryExecute 在调用方执行只读任务；准入后不读取 halting，正常关闭等待它返回。
// Kill 不等它；迟到的关闭请求始终绑定准入时的实例。
//
// 返回值只有 nil（任务已执行）与 ErrObjectNotExist（未执行，调用方可以回落到 Dispatch）。
// 任务的 panic 不在这里 recover，原样传播给调用方：它发生在调用方自己的 goroutine 上，
// 若转成返回值，调用方会把「执行中 panic」误当成「未执行」而再投递一次。
func (m *Manager) TryExecute(key core.ObjectKey, task core.Task) error {
	if task == nil {
		return status.Error(codes.InvalidArgument, "worker3: nil task")
	}
	w, ok := m.workers.Get(keyOf(key))
	if !ok || !w.bypass.Inc() {
		return core.ErrObjectNotExist
	}
	defer w.bypass.Done()
	w.markActive()
	// 仍在 bypass 计数之内，任务 panic 时同样执行。
	defer func() {
		w.markActive()
		if reason, requested := w.mo.CloseRequested(); requested {
			w.requestClose(reason)
		}
	}()
	task(w.mo, nil)
	return nil
}

// Kick 接收 namespace:objectKey，按第一个冒号切分；先到的关闭原因生效。
func (m *Manager) Kick(keys []string, reason core.CloseReason) {
	for _, s := range keys {
		ns, obj, ok := strings.Cut(s, ":")
		if !ok {
			continue
		}
		k := workerKey{ns, obj}
		if w, found := m.workers.Get(k); found {
			w.requestClose(reason)
		}
		m.failures.endBackoff(k)
	}
}

// Tick 合并指定分片的最新轮次；只给 running 实例置位。
func (m *Manager) Tick(shard int, round int64) {
	for _, w := range m.shard(shard) {
		w.requestTick(round)
	}
}

// Exist 包括初始化中与销毁中的 worker，不包括独立的失败记录。
func (m *Manager) Exist(key core.ObjectKey) bool { _, ok := m.workers.Get(keyOf(key)); return ok }

// Count 返回尚未结束的 worker 数量，包括 Init。
func (m *Manager) Count() int64 { return m.live.Load() }

// Shards 返回桶数。
func (m *Manager) Shards() int { return m.config.HashMax }

// shard 在桶锁内只复制指针；外部回调与通知都在出桶锁之后执行。
func (m *Manager) shard(shard int) []*worker {
	var ws []*worker
	m.workers.IterateBucket(shard, func(_ workerKey, w *worker) bool { ws = append(ws, w); return false })
	return ws
}

// IterateShard 投递低频维护任务，不受业务 QueueSize 限制；回调在锁外执行。
// fn 拿到当前实例的 ObjectKey，可以先筛选再决定是否投递。
// dispatch 绑定当前实例；实例封口后它返回 ErrObjectNotExist。
func (m *Manager) IterateShard(shard int, fn func(core.ObjectKey, func(core.Task) error) bool) {
	for _, w := range m.shard(shard) {
		stop := false
		_ = invoke(w.key, "iterate", func() error {
			stop = fn(w.key, func(task core.Task) error { return w.enqueue(task, false, false) })
			return nil
		})
		if stop {
			return
		}
	}
}
func (m *Manager) remove(w *worker) {
	_, removed := m.workers.LoadAndDeleteIf(keyOf(w.key), func(current *worker) bool { return current == w })
	if removed && m.live.Add(-1) == 0 {
		m.maybeAllDone()
	}
}
func (m *Manager) maybeAllDone() {
	// closed 不是屏障：admit 可能已读过它，却尚未加 live。
	if channelDone(m.done) && m.live.Load() == 0 {
		m.allDoneOnce.Do(func() { close(m.allDone) })
	}
}
func (m *Manager) post(e managerEvent) {
	select {
	case <-m.done:
		return
	case m.inbox <- e:
	}
	select {
	case <-m.done:
	case <-e.reply:
	}
}

// CheckAndKickObjects 给 isMe 返回 false 的对象登记 close(Migrating)，并删除它们的失败记录；
// 等待扫描完成，不等待 Destroy。isMe 拿到完整的 ObjectKey，在所有锁之外被调用。
func (m *Manager) CheckAndKickObjects(isMe func(core.ObjectKey) bool) {
	m.post(managerEvent{kind: migrateEvent, isMe: isMe, reply: make(chan struct{})})
}

// Stop 建立准入屏障并等待关闭登记，可并发、重复调用。
func (m *Manager) Stop() {
	m.closed.Store(true)
	m.post(managerEvent{kind: stopEvent, reply: make(chan struct{})})
}
