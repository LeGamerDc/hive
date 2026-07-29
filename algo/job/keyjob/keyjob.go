// Package keyjob 提供基于键的串行任务队列。
//
// 同一个 key 的任务严格串行且 FIFO，不同 key 之间可以并发；同时在跑的任务数不超过
// MaxWorkers。不需要按键串行时用更轻的 [github.com/bytedance/gopkg/util/gopool]。
//
// 最小用法：
//
//	p := keyjob.New[string](
//		keyjob.WithMaxWorkers(16),
//		keyjob.WithQueueSize(4096),
//		keyjob.WithPanicHandler(func(key, r any) { log.Printf("%v panic: %v", key, r) }),
//	)
//	// 同一 uid 的两次操作按提交顺序先后执行，不会并发
//	_ = p.Dispatch(uid, func() { deductGold(uid) })
//	_ = p.Dispatch(uid, func() { writeLog(uid) })
//	_ = p.WaitClose(5 * time.Second)
//
// 调用约束：
//
//   - Dispatch 永不阻塞。主队列满立刻返回 [ErrQueueFull]，调用方必须处理。
//   - 串行性只在同一个 key 内成立，且以 Dispatch 的返回顺序为准：并发 Dispatch 同一个
//     key 时，谁先入队由调度决定，需要确定顺序就在同一个 goroutine 里依次提交。
//   - key 应当收敛：每个活跃 key 占一份 map 条目和一条链表。条目在该 key 跑空时删除，
//     但底层 map 不收缩，调度器内存看齐历史峰值活跃 key 数。
//   - 任务里的 panic 由 KeyJob 捕获后交给 WithPanicHandler，该 key 的后续任务照常执行。
//   - Close 后 Dispatch 返回 [ErrPoolClosed]，此前已入队的任务仍会跑完（drain）；
//     只有与 Close 真正交错的那次 Dispatch 可能既不报错、任务也不被执行，见 README 的「已知限制」。
//   - WorkerCount/TaskCount 是采样值，只适合做监控。
package keyjob

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrPoolClosed 表示 pool 已关闭，无法再派发任务
	ErrPoolClosed = errors.New("pool is closed")
	// ErrQueueFull 表示任务队列已满
	ErrQueueFull = errors.New("queue is full")
	// ErrTimeout 表示等待关闭超时
	ErrTimeout = errors.New("wait close timeout")
)

// task 表示一个待执行的任务
type task[K comparable] struct {
	key K
	fn  func()
}

// KeyJob 是基于键的串行任务队列
type KeyJob[K comparable] struct {
	config config

	// 主任务通道
	taskCh chan *task[K]
	// worker 完成通知通道
	doneCh chan K

	// 调度器状态：只被 run goroutine 读写，因此无锁
	activeKeys   map[K]*list.List // key -> 任务列表
	readyKeys    *list.List       // 持有令牌、可立即调度的 key，FIFO
	workerRemain int32            // 剩余并发额度

	// 统计
	workerCount int32
	taskCount   int32

	// worker 管理
	wg sync.WaitGroup

	// 关闭控制
	closed atomic.Bool
	ctx    context.Context
	cancel context.CancelFunc

	// 调度器退出信号
	runDone chan struct{}

	// allDone 在调度器退出且所有执行 goroutine 落地后关闭，由 waitOnce 惰性拉起唯一的等待者
	allDone  chan struct{}
	waitOnce sync.Once
}

// New 创建一个新的 KeyJob，并立即启动其调度器 goroutine。
//
// 因此 KeyJob 必须显式 Close 或 WaitClose，否则调度器 goroutine 会一直存在。
// maxWorkers <= 0 会被修正为 1，queueSize < 0 会被修正为 0。
func New[K comparable](opts ...Option) *KeyJob[K] {
	cfg := defaultConfig()
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.maxWorkers <= 0 {
		cfg.maxWorkers = 1
	}
	if cfg.queueSize < 0 {
		cfg.queueSize = 0
	}

	ctx, cancel := context.WithCancel(context.Background())
	p := &KeyJob[K]{
		config:       cfg,
		taskCh:       make(chan *task[K], cfg.queueSize),
		doneCh:       make(chan K, cfg.maxWorkers),
		activeKeys:   make(map[K]*list.List),
		readyKeys:    list.New(),
		workerRemain: cfg.maxWorkers,
		ctx:          ctx,
		cancel:       cancel,
		runDone:      make(chan struct{}),
		allDone:      make(chan struct{}),
	}

	go p.run()
	return p
}

// run 是调度器主循环
func (p *KeyJob[K]) run() {
	defer close(p.runDone)

	for {
		select {
		case <-p.ctx.Done():
			p.drain()
			return

		case t := <-p.taskCh:
			p.handleTask(t)

		case key := <-p.doneCh:
			p.handleWorkerDone(key)
		}

		p.schedule()
	}
}

// drain 处理剩余任务
func (p *KeyJob[K]) drain() {
	for {
		// 先收干 taskCh 再判定退出：缓冲区里的任务调度器还没见过，少了这一步，
		// 「所有 Dispatch 都先于 Close 返回」也会丢任务。理由见 README §4。
		p.absorbPending()
		p.schedule()

		// 退出条件：所有 worker 都已返回且没有待处理任务
		if p.workerRemain == p.config.maxWorkers && len(p.activeKeys) == 0 {
			return
		}

		select {
		case t := <-p.taskCh:
			p.handleTask(t)
		case key := <-p.doneCh:
			p.handleWorkerDone(key)
		}
	}
}

// absorbPending 非阻塞地把 taskCh 缓冲区中已排队的任务全部转入 per-key 队列
func (p *KeyJob[K]) absorbPending() {
	for {
		select {
		case t := <-p.taskCh:
			p.handleTask(t)
		default:
			return
		}
	}
}

// handleTask 处理新到达的任务
func (p *KeyJob[K]) handleTask(t *task[K]) {
	keyQueue, ok := p.activeKeys[t.key]
	if !ok {
		keyQueue = list.New()
		p.activeKeys[t.key] = keyQueue
		p.readyKeys.PushBack(t.key)
	}

	keyQueue.PushBack(t)
}

// handleWorkerDone 处理 worker 完成通知
func (p *KeyJob[K]) handleWorkerDone(key K) {
	atomic.AddInt32(&p.workerCount, -1)
	atomic.AddInt32(&p.taskCount, -1)
	p.workerRemain++

	// 归还令牌：还有任务就重回就绪队尾，否则抹掉该 key 的痕迹
	if keyQueue, ok := p.activeKeys[key]; ok {
		if keyQueue.Len() > 0 {
			p.readyKeys.PushBack(key)
		} else {
			delete(p.activeKeys, key)
		}
	}
}

// schedule 调度就绪任务
func (p *KeyJob[K]) schedule() {
	for p.readyKeys.Len() > 0 && p.workerRemain > 0 {
		elem := p.readyKeys.Front()
		key := p.readyKeys.Remove(elem).(K)

		keyQueue, ok := p.activeKeys[key]
		if !ok || keyQueue.Len() == 0 {
			continue
		}

		// 每次只取一个任务，令牌随之交给这个执行 goroutine
		t := keyQueue.Remove(keyQueue.Front()).(*task[K])
		p.workerRemain--
		atomic.AddInt32(&p.workerCount, 1)

		p.wg.Add(1)
		go p.executeTask(key, t)
	}
}

// executeTask 执行任务
func (p *KeyJob[K]) executeTask(key K, t *task[K]) {
	defer func() {
		if r := recover(); r != nil {
			if p.config.panicHandler != nil {
				p.config.panicHandler(key, r)
			}
		}
		p.doneCh <- key
		p.wg.Done()
	}()

	t.fn()
}

// Dispatch 把 fn 投入 key 对应的队列，非阻塞返回。
//
// 返回 nil 表示已进入主队列；同一 key 的任务按进入主队列的先后串行执行，
// 不同 key 可并发。返回 ErrPoolClosed 表示已 Close，返回 ErrQueueFull 表示
// 主队列（所有 key 共用，长度由 WithQueueSize 决定）已满。
//
// ErrQueueFull 反映的是全局入口压力，与该 key 自身的积压无关——单个 key 的积压无上限。
func (p *KeyJob[K]) Dispatch(key K, fn func()) error {
	if p.closed.Load() {
		return ErrPoolClosed
	}

	t := &task[K]{key: key, fn: fn}

	select {
	case p.taskCh <- t:
		atomic.AddInt32(&p.taskCount, 1)
		return nil
	default:
		return ErrQueueFull
	}
}

// Close 关闭 pool：之后 Dispatch 返回 ErrPoolClosed，调度器转入 drain，
// 把已入队的任务跑完后退出。
//
// 不阻塞，可重复调用。不想等 drain 完成时用它，想等就用 WaitClose。
func (p *KeyJob[K]) Close() {
	if p.closed.CompareAndSwap(false, true) {
		p.cancel()
	}
}

// WaitClose 先 Close，再等待调度器 drain 完成且所有 worker 退出，最多等 timeout。
//
// 返回 nil 表示已入队的任务都执行完了；返回 ErrTimeout 表示超时，调度器和任务仍在跑，
// WaitClose 不会中断它们。可重复调用，超时后再次调用会接着等同一次关闭。
//
// ⚠️ 与 Dispatch 并发时，正好处于中途的那次 Dispatch 可能不被 drain 覆盖，
// 见 README 的「已知限制」。
func (p *KeyJob[K]) WaitClose(timeout time.Duration) error {
	p.Close()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-p.settled():
		return nil
	case <-timer.C:
		return ErrTimeout
	}
}

// settled 返回一个在调度器退出且所有执行 goroutine 落地后关闭的 channel。
//
// 等待 goroutine 由 waitOnce 惰性拉起且全局只有一个，因此 WaitClose 超时返回
// 不会留下仍挂在 wg.Wait() 上的残余。
func (p *KeyJob[K]) settled() <-chan struct{} {
	p.waitOnce.Do(func() {
		go func() {
			<-p.runDone
			p.wg.Wait()
			close(p.allDone)
		}()
	})
	return p.allDone
}

// WorkerCount 返回当前正在执行任务的 worker 数量，仅用于观测。
//
// 采样值，取值范围 [0, MaxWorkers]，读取的瞬间就可能变化。
func (p *KeyJob[K]) WorkerCount() int32 {
	return atomic.LoadInt32(&p.workerCount)
}

// TaskCount 返回已接受但尚未完成的任务数量（含正在执行的），仅用于观测。
//
// 采样值：入队时加一、执行完成后减一，两次变更不在同一临界区内，
// 因此可能读到瞬时的偏差值，不要用它做同步判断。
func (p *KeyJob[K]) TaskCount() int32 {
	return atomic.LoadInt32(&p.taskCount)
}
