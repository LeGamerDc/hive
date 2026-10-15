// Package last 提供任务去重能力：只保留最后一次提交的任务。
//
// 适用于「只关心最终状态」的场景——配置热更新、集群成员变化后的重算、UI 刷新合并等。
// 提交速度超过执行速度时，中间的任务会被直接丢弃，只有最后一次提交必定执行。
// 需要每个任务都执行请改用 [github.com/bytedance/gopkg/util/gopool]。
//
// [Last] 只有一个任务槽；[VipLast] 有 vip 与 normal 两个槽，vip 优先执行且会顶掉
// 待执行的 normal 任务。
//
// 最小用法：
//
//	var l last.Last            // 零值可用；需要 panic 回调时用 last.New(...)
//	for range fileChangeEvents {
//		l.Do(reloadConfig)     // 事件密集时只会触发若干次 reloadConfig
//	}
//
//	vl := last.NewVip()
//	vl.Do(refreshRoutingTable)  // 常规刷新
//	vl.DoVip(rebuildAll)        // 紧急全量重建，顶掉尚未执行的常规刷新
//
// 调用约束：
//
//   - Do/DoVip 非阻塞，可由任意 goroutine 并发调用；f 为 nil 时被忽略。
//   - 任务在内部 goroutine 上串行执行，绝不并发；worker 在无任务时自动退出，
//     空闲的 Last 不占 goroutine，因此没有也不需要 Close。
//   - 保证的是「最后一次 Do 提交的任务一定会被执行」，而不是「每次 Do 都会执行」，
//     也不是「立刻执行」。中间提交被丢弃时没有任何通知。
//   - 任务不可长期阻塞：worker 只有一个，阻塞会让后续提交一直排在后面。
//   - 任务里的 panic 由 [WithPanicHandler] 接管，之后 worker 继续处理下一个任务。
//   - 任务调用 runtime.Goexit 时不重试该任务，退出清理会恢复后续待执行任务的调度。
package last

import (
	"sync"
)

// Last 是单槽任务去重器：任意时刻最多保留一个待执行任务，新任务覆盖旧任务。
//
// 零值可用（等价于不带 Option 的 New），但不可复制。
type Last struct {
	mu   sync.Mutex
	opts options

	job    func()
	worker bool
}

// New 创建一个 Last。不启动 goroutine，worker 在首次 Do 时才创建。
func New(opts ...Option) *Last {
	l := &Last{}
	for _, opt := range opts {
		opt(&l.opts)
	}
	return l
}

// Do 提交任务 f，覆盖此前尚未开始执行的任务，立即返回。
//
// 被覆盖的任务不会执行，也不会有任何通知。已经开始执行的任务不受影响，
// f 会排在它之后。f 为 nil 时直接忽略（不会清空已有的待执行任务）。
//
// 可由任意 goroutine 并发调用；本次 Do 返回后，f 一定会被执行，
// 除非在它开始执行之前又有新的 Do 覆盖了它。
func (l *Last) Do(f func()) {
	if f == nil {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	l.job = f
	if !l.worker {
		l.worker = true
		go l.work()
	}
}

func (l *Last) work() {
	defer l.workerExited()

	for {
		l.mu.Lock()
		job := l.job
		l.job = nil
		l.mu.Unlock()
		if job == nil {
			return
		}

		runTask(job, l.opts.panicHandler)
	}
}

// worker 所有权只在这里交还，包含正常空闲退出和 Goexit。
// 检查 pending 与更新 worker 必须同锁，避免与并发 Do 丢唤醒或启动两个执行者。
func (l *Last) workerExited() {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.worker = false
	if l.job != nil {
		l.worker = true
		go l.work()
	}
}

// runTask 在锁外执行 f，并把 panic 交给 h（h 为 nil 时静默恢复）。
//
// 恢复普通 panic 后可继续复用当前 worker；Goexit 不会被 recover 捕获，
// 由 work 的退出清理安排后续任务。
func runTask(f func(), h func(any)) {
	defer func() {
		if r := recover(); r != nil && h != nil {
			h(r)
		}
	}()

	f()
}
