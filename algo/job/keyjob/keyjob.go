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
//     ⚠️ WithQueueSize(0) 会得到无缓冲主队列，Dispatch 几乎必然失败，不要这么配。
//   - 串行性只在同一个 key 内成立，且以 Dispatch 的返回顺序为准：并发 Dispatch 同一个
//     key 时，谁先入队由调度决定，需要确定顺序就在同一个 goroutine 里依次提交。
//   - key 的取值空间不必预先声明，但 key 应当收敛：每个活跃 key 会占一份 map 条目和一条
//     链表，key 用完即弃时条目会自动回收，key 无界增长则会持续占用调度器内存。
//   - 任务里的 panic 由 KeyJob 捕获后交给 WithPanicHandler，该 key 的后续任务照常执行。
//   - Close 后 Dispatch 返回 [ErrPoolClosed]；已入队的任务仍会跑完（drain），
//     但与 Close 并发的那次 Dispatch 可能既不报错、任务也不被执行，见 README 的「已知限制」。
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

	// 调度器状态（仅在 run goroutine 中访问，无需锁）
	activeKeys   map[K]*list.List // key -> 任务列表
	readyKeys    *list.List       // 就绪的 key 列表
	workerRemain int32            // 剩余可用 worker 数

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
}

// New 创建一个新的 KeyJob，并立即启动其调度器 goroutine。
//
// 因此 KeyJob 必须显式 Close 或 WaitClose，否则调度器 goroutine 会一直存在。
// maxWorkers <= 0 会被修正为 1。
func New[K comparable](opts ...Option) *KeyJob[K] {
	cfg := defaultConfig()
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.maxWorkers <= 0 {
		cfg.maxWorkers = 1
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
			// 进入 drain 模式
			p.drain()
			return

		case t := <-p.taskCh:
			p.handleTask(t)

		case key := <-p.doneCh:
			p.handleWorkerDone(key)
		}

		// 调度就绪任务
		p.schedule()
	}
}

// drain 处理剩余任务
func (p *KeyJob[K]) drain() {
	for {
		// 检查退出条件：所有 worker 都已返回且没有待处理任务
		if p.workerRemain == p.config.maxWorkers && len(p.activeKeys) == 0 {
			return
		}

		select {
		case t := <-p.taskCh:
			p.handleTask(t)
		case key := <-p.doneCh:
			p.handleWorkerDone(key)
		}

		p.schedule()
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

	if keyQueue, ok := p.activeKeys[key]; ok {
		if keyQueue.Len() > 0 {
			// 该 key 还有待处理任务，重新加入就绪队列
			p.readyKeys.PushBack(key)
		} else {
			// 该 key 没有任务了，移除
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

		// 取出一个任务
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
// 主队列（长度由 WithQueueSize 决定，所有 key 共用）已满。
//
// 注意 ErrQueueFull 反映的是全局主队列压力，与该 key 自身的积压无关：
// 单个 key 的积压长度没有上限，热点 key 会在调度器内无限堆积。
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
// WaitClose 不会中断它们。
//
// ⚠️ 与 Dispatch 并发时，正好处于中途的那次 Dispatch 可能不被 drain 覆盖，
// 见 README 的「已知限制」。
func (p *KeyJob[K]) WaitClose(timeout time.Duration) error {
	p.Close()

	done := make(chan struct{})
	go func() {
		// 等待调度器退出
		<-p.runDone
		// 等待所有 worker 完成
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-time.After(timeout):
		return ErrTimeout
	}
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
