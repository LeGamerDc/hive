// Package worker provides a standard implementation of WorkerManagerI.
// Each object gets its own goroutine for serial task execution.
// It also provides LRU-based eviction and tick scheduling.
package worker

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/legamerdc/hive/algo/container/concurrenthashmap"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/internal/evictor"
	"github.com/legamerdc/hive/internal/ticker"
	"github.com/legamerdc/hive/logger"

	"go.uber.org/zap"
)

const (
	defaultQueueSize    = 1024
	defaultDestroyBatch = 64
	defaultHashMax      = 377
)

// Config is the configuration for the worker manager
type Config struct {
	// QueueSize is the task queue length per worker
	QueueSize int

	// DestroyBatch is the maximum concurrent destroy operations
	DestroyBatch int

	// HashMax is the number of hash buckets for worker distribution
	HashMax int

	// ObjectFactory is the factory for creating managed objects
	ObjectFactory core.ManagedObjectFactory

	// TickDuration is the interval for tick scheduling (0 = disabled)
	// Tick will be distributed across HashMax shards
	TickDuration time.Duration

	// EvictDuration is the interval for eviction checks (0 = disabled)
	EvictDuration time.Duration

	// EvictMaxObjects is the maximum number of objects (0 = unlimited)
	EvictMaxObjects int

	// EvictMaxIdleTime is the maximum idle time before eviction (0 = unlimited)
	EvictMaxIdleTime time.Duration

	// EvictBatch is the maximum objects to evict per cycle
	EvictBatch int

	// BeginDestroyTimeout is the maximum time to wait for streams to close
	// during BeginDestroy phase. After timeout, Destroy will be called regardless.
	// Default: 3s
	BeginDestroyTimeout time.Duration
}

const (
	defaultBeginDestroyTimeout = 3 * time.Second

	// verifyInterval is the poll interval used by verifyObjectsClosed.
	verifyInterval = 500 * time.Millisecond
	// verifyMargin is extra budget on top of BeginDestroyTimeout to let the
	// cleanup path (Destroy + distributed lock release) finish after a worker
	// leaves the halting phase.
	verifyMargin = 10 * time.Second
)

// DefaultConfig returns the default configuration
func DefaultConfig() *Config {
	return &Config{
		QueueSize:           defaultQueueSize,
		DestroyBatch:        defaultDestroyBatch,
		HashMax:             defaultHashMax,
		TickDuration:        0, // disabled by default
		EvictDuration:       0, // disabled by default
		EvictMaxObjects:     0, // unlimited
		EvictMaxIdleTime:    0, // unlimited
		EvictBatch:          64,
		BeginDestroyTimeout: defaultBeginDestroyTimeout,
	}
}

// Manager implements provider.WorkerManagerI
type Manager struct {
	config  *Config
	workers *concurrenthashmap.ConcurrentHashMap[concurrenthashmap.StrKey, *Worker]

	// Tick management
	tickRound int64

	// Eviction management
	evictor *evictor.Evictor

	// Lifecycle management
	ctx       context.Context
	cancel    context.CancelFunc
	closed    atomic.Bool
	closeWait sync.WaitGroup
}

// New creates a new Manager
func New(config *Config) *Manager {
	if config == nil {
		config = DefaultConfig()
	}
	if config.QueueSize <= 0 {
		config.QueueSize = defaultQueueSize
	}
	if config.DestroyBatch <= 0 {
		config.DestroyBatch = defaultDestroyBatch
	}
	if config.HashMax <= 0 {
		config.HashMax = defaultHashMax
	}
	if config.EvictBatch <= 0 {
		config.EvictBatch = 64
	}
	if config.BeginDestroyTimeout <= 0 {
		config.BeginDestroyTimeout = defaultBeginDestroyTimeout
	}

	ctx, cancel := context.WithCancel(context.Background())

	m := &Manager{
		config:  config,
		workers: concurrenthashmap.New[concurrenthashmap.StrKey, *Worker](config.HashMax),
		ctx:     ctx,
		cancel:  cancel,
	}

	// Initialize evictor if eviction is enabled
	if config.EvictMaxObjects > 0 || config.EvictMaxIdleTime > 0 {
		m.evictor = evictor.New(&evictor.Config{
			MaxObjects:  config.EvictMaxObjects,
			MaxIdleTime: config.EvictMaxIdleTime,
			EvictBatch:  config.EvictBatch,
		})
		logger.Info("worker manager evictor enabled",
			zap.Int("maxObj", config.EvictMaxObjects),
			zap.Duration("maxIdle", config.EvictMaxIdleTime),
			zap.Int("batch", config.EvictBatch))
	}

	// Start tick scheduler if enabled
	if config.TickDuration > 0 {
		m.startTickScheduler()
	}

	// Start eviction scheduler if enabled
	if config.EvictDuration > 0 && m.evictor != nil {
		m.startEvictScheduler()
	}

	return m
}

// startTickScheduler starts the tick scheduler goroutine
func (m *Manager) startTickScheduler() {
	t := ticker.New(m.config.TickDuration, m.config.HashMax)
	go t.Start(m.ctx)

	m.closeWait.Add(1)
	go func() {
		defer m.closeWait.Done()
		for {
			select {
			case <-m.ctx.Done():
				// Context cancelled, exit immediately
				// Note: ticker.Start will also exit, but it doesn't close the channel,
				// so we need to explicitly check ctx.Done() to avoid blocking on t.C()
				return
			case shard := <-t.C():
				if shard == 0 {
					m.tickRound++
				}
				m.Tick(shard, m.tickRound)
			}
		}
	}()

	logger.Info("worker manager tick scheduler started",
		zap.Duration("duration", m.config.TickDuration),
		zap.Int("shards", m.config.HashMax))
}

// startEvictScheduler starts the eviction scheduler goroutine
func (m *Manager) startEvictScheduler() {
	m.closeWait.Add(1)
	go func() {
		defer m.closeWait.Done()

		ticker := time.NewTicker(m.config.EvictDuration)
		defer ticker.Stop()

		for {
			select {
			case <-m.ctx.Done():
				return
			case <-ticker.C:
				m.runEviction()
			}
		}
	}()

	logger.Info("worker manager evict scheduler started",
		zap.Duration("duration", m.config.EvictDuration))
}

// runEviction executes one eviction cycle
func (m *Manager) runEviction() {
	if m.evictor == nil {
		return
	}

	keys := m.evictor.Eviction()
	if len(keys) > 0 {
		logger.Info("eviction triggered",
			zap.Int("count", len(keys)),
			zap.Int("remain", m.evictor.Len()))
		RecordEvictedObjects(len(keys))
		m.Kick(keys, core.IdleKick)
	}
}

// evAdd notifies the evictor that an object was accessed
func (m *Manager) evAdd(key string) {
	if m.evictor != nil {
		m.evictor.Add(key)
	}
}

// evRem notifies the evictor that an object was removed
func (m *Manager) evRem(key string) {
	if m.evictor != nil {
		m.evictor.Remove(key)
	}
}

// workerKey returns the key for a worker
func workerKey(key core.ObjectKey) concurrenthashmap.StrKey {
	return concurrenthashmap.StrKey(key.WorkerKey())
}

// Dispatch implements WorkerManagerI
func (m *Manager) Dispatch(key core.ObjectKey, task core.Task) error {
	if m.closed.Load() {
		RecordDispatchError(DispatchReasonClosing)
		return core.ErrClosing
	}

	wk := workerKey(key)
	var err error
	var isNew bool
	m.workers.GetOrSetAndDo(wk, func() (*Worker, bool) {
		isNew = true
		return m.newWorker(key), true
	}, func(w *Worker) {
		if !w.dispatch(task) {
			err = core.ErrObjectBusy
			RecordDispatchError(DispatchReasonBusy)
		}
	})

	// Update LRU (only for new objects, existing objects update in processOnce)
	if err == nil && isNew {
		m.evAdd(string(wk))
	}

	return err
}

// TryDispatch implements WorkerManagerI
func (m *Manager) TryDispatch(key core.ObjectKey, task core.Task) error {
	err := core.ErrObjectNotExist
	m.workers.GetAndDo(workerKey(key), func(w *Worker) {
		if !w.dispatch(task) {
			err = core.ErrObjectBusy
			RecordDispatchError(DispatchReasonBusy)
		} else {
			err = nil
		}
	})
	return err
}

// TryExecute implements WorkerManagerI
// 先在 bucket 锁内取出 worker 指针，出锁后再通过 w.bypass 进入 bypass 窗口并执行 task。
func (m *Manager) TryExecute(key core.ObjectKey, task core.Task) (e error) {
	var w *Worker
	if !m.workers.GetAndDo(workerKey(key), func(worker *Worker) {
		w = worker
	}) {
		return core.ErrObjectNotExist
	}

	if !w.bypass.Do(func() {
		managed := w.managed
		if managed == nil {
			e = core.ErrObjectNotExist
			return
		}
		task(managed, nil)
	}) {
		return core.ErrObjectNotExist
	}
	return
}

// Kick implements WorkerManagerI
func (m *Manager) Kick(keys []string, reason core.CloseReason) {
	for _, key := range keys {
		m.workers.GetAndDo(concurrenthashmap.StrKey(key), func(w *Worker) {
			w.kick(reason)
		})
	}
}

// Kill implements WorkerManagerI
func (m *Manager) Kill(key core.ObjectKey) {
	wk := workerKey(key)
	w, ok := m.workers.LoadAndDeleteIf(wk, func(w *Worker) bool {
		return w.claimDestroy()
	})
	if !ok {
		return
	}

	w.closeBypass()
	w.closeControl()
	w.destroyManaged(core.ForceKill)
	m.evRem(string(wk))
	w.drainTasks(core.ErrObjectMoved)
}

// CheckAndKickObjects implements WorkerManagerI
func (m *Manager) CheckAndKickObjects(isMe func(routeKey string) bool) {
	batch := m.config.DestroyBatch
	shouldClose := func(w *Worker) bool {
		return !isMe(w.key.RouteKey)
	}

	logger.Info("check and kick objects start", zap.Int("batch", batch))

	// Try up to 3 times to ensure all workers are closed
	for range 3 {
		if m.batchClose(batch, core.Migrating, shouldClose) {
			break
		}
	}

	// verify 预算取自 BeginDestroyTimeout，给离开 halting 的 worker 留出跑完 cleanup
	// （Destroy + 释放锁）的时间再放弃。
	m.verifyObjectsClosed(shouldClose, m.verifyAttempts(), verifyInterval)

	logger.Info("check and kick objects end")
}

// Stop implements WorkerManagerI
// Gracefully stops all workers with controlled shutdown rate
func (m *Manager) Stop() {
	m.closed.Store(true)

	// Cancel context to stop tick and evict schedulers
	m.cancel()

	batch := m.config.DestroyBatch
	logger.Info("worker manager stop start", zap.Int("batch", batch))

	// Try up to 3 times to ensure all workers are closed
	for range 3 {
		if m.batchClose(batch, core.Shutdown, nil) {
			break
		}
	}

	// verify 预算取自 BeginDestroyTimeout，使停机时"map 空"≈"所有锁已释放"。
	m.verifyObjectsClosed(nil, m.verifyAttempts(), verifyInterval)

	logger.Info("worker manager stop end")
}

// batchClose closes workers in batches with rate control
// shouldClose is optional: if nil, all workers will be closed; otherwise only workers matching the condition
// Returns true if all matching workers were successfully closed
func (m *Manager) batchClose(batch int, reason core.CloseReason, shouldClose func(*Worker) bool) bool {
	waitChans := make([]chan struct{}, 0, batch*2)
	var success, total int

	for i := 0; i < m.config.HashMax; i++ {
		m.workers.IterateBucket(i, func(key concurrenthashmap.StrKey, w *Worker) bool {
			// Skip workers that don't match the condition
			if shouldClose != nil && !shouldClose(w) {
				return false
			}

			wait, ok := w.kickWait(reason)
			if ok {
				waitChans = append(waitChans, wait)
			} else {
				// Worker control channel is full
				logger.Warn("batch close: worker block",
					zap.String("ns", w.key.Namespace),
					zap.String("key", w.key.ObjectKey))
				success-- // Will be compensated by not counting in total
			}
			return false
		})

		// Wait for batch completion or end of iteration
		if n := len(waitChans); n >= batch || i+1 == m.config.HashMax {
			completed := waitOnChans(waitChans, 5*time.Second)
			if completed < n {
				logger.Warn("batch close: timeout",
					zap.Int("need", n), zap.Int("get", completed))
			} else {
				logger.Info("batch close: step",
					zap.Int("need", n), zap.Int("get", completed))
			}
			total += n
			success += completed
			waitChans = waitChans[:0]
		}
	}

	finish := success == total
	if finish {
		logger.Info("batch close complete",
			zap.Int("success", success), zap.Int("total", total))
	} else {
		logger.Warn("batch close incomplete",
			zap.Int("success", success), zap.Int("total", total))
	}

	return finish
}

// waitOnChans waits for channels to close with timeout
// Returns the number of channels that were closed
func waitOnChans(waits []chan struct{}, timeout time.Duration) (n int) {
	if timeout == 0 {
		return CheckOnChan(waits)
	}
	t := time.NewTimer(timeout)
	var (
		i int
		w chan struct{}
	)
Loop:
	for i = 0; i < len(waits); i++ {
		w = waits[i]
		if w == nil {
			continue
		}
		select {
		case <-w:
			n++
		case <-t.C:
			break Loop
		}
	}

	if i < len(waits) { // timeout
		return n + CheckOnChan(waits[i:])
	}
	// all passes
	if !t.Stop() {
		<-t.C
	}
	return
}

func CheckOnChan(waits []chan struct{}) (n int) {
	for _, w := range waits {
		if w == nil {
			continue
		}
		select {
		case <-w:
			n++
		default:
		}
	}
	return
}

// verifyAttempts 计算 verifyObjectsClosed 的轮询次数，使总墙钟预算覆盖
// BeginDestroyTimeout + verifyMargin，避免 worker 仍在 halting（锁未释放）时提前返回。
func (m *Manager) verifyAttempts() int {
	return int((m.config.BeginDestroyTimeout+verifyMargin)/verifyInterval) + 2
}

// verifyObjectsClosed verifies that all matching objects have been closed
// shouldClose is optional: if nil, verifies all workers are gone; otherwise only checks matching workers
// attempts: number of verification attempts
// interval: time between attempts
func (m *Manager) verifyObjectsClosed(shouldClose func(*Worker) bool, attempts int, interval time.Duration) {
	for attempt := range attempts {
		remaining := 0
		m.workers.Iterate(func(key concurrenthashmap.StrKey, w *Worker) bool {
			// Count workers that should be closed but still exist
			if shouldClose == nil || shouldClose(w) {
				remaining++
			}
			return false
		})

		if remaining == 0 {
			logger.Info("verify objects closed: all objects closed",
				zap.Int("attempt", attempt+1))
			return
		}

		logger.Info("verify objects closed: objects still exist",
			zap.Int("remaining", remaining),
			zap.Int("attempt", attempt+1),
			zap.Int("maxAttempts", attempts))

		if attempt < attempts-1 {
			time.Sleep(interval)
		}
	}

	// Final count after all attempts
	remaining := 0
	m.workers.Iterate(func(key concurrenthashmap.StrKey, w *Worker) bool {
		if shouldClose == nil || shouldClose(w) {
			remaining++
		}
		return false
	})

	if remaining > 0 {
		logger.Warn("verify objects closed: some objects still exist after all attempts",
			zap.Int("remaining", remaining))
	}
}

// WaitStop implements WorkerManagerI
func (m *Manager) WaitStop() {
	m.closeWait.Wait()
}

// Exist implements WorkerManagerI
func (m *Manager) Exist(key core.ObjectKey) bool {
	_, ok := m.workers.Get(workerKey(key))
	return ok
}

// Shards implements WorkerManagerI
func (m *Manager) Shards() int {
	return m.config.HashMax
}

// Count implements WorkerManagerI
func (m *Manager) Count() int64 {
	return int64(m.workers.Len())
}

// IterateShard implements WorkerManagerI
// dispatch 仅向 worker 的 taskCh 发送任务（不读 managed）；对象的访问放在 task 内、
// 由 worker goroutine 串行执行。
func (m *Manager) IterateShard(shard int, fn func(dispatch func(core.Task) error) bool) {
	m.workers.IterateBucket(shard, func(key concurrenthashmap.StrKey, w *Worker) bool {
		dispatch := func(task core.Task) error {
			if !w.dispatch(task) {
				return core.ErrObjectBusy
			}
			return nil
		}
		return fn(dispatch)
	})
}

// newWorker creates a new worker
func (m *Manager) newWorker(key core.ObjectKey) *Worker {
	w := &Worker{
		key:     key,
		manager: m,
		taskCh:  make(chan core.Task, m.config.QueueSize),
		ctlCh:   make(chan control, 16),
	}
	go w.loop()

	return w
}

// removeWorker removes a worker from the manager
func (m *Manager) removeWorker(key core.ObjectKey) {
	wk := workerKey(key)
	m.workers.Delete(wk)
	m.evRem(string(wk))
}

// Tick implements WorkerManagerI
// Sends tick signal to all workers in the specified shard
func (m *Manager) Tick(shard int, round int64) {
	nowMilli := time.Now().UnixMilli()
	m.workers.IterateBucket(shard, func(key concurrenthashmap.StrKey, w *Worker) bool {
		w.tick(round, nowMilli)
		return false
	})
}
