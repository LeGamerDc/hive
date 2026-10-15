package last

import (
	"sync"
)

// VipLast 是双槽任务去重器：vip 与 normal 各保留一个待执行任务。
//
// vip 槽优先执行，且 DoVip 会连带清空 normal 槽；Do 只覆盖 normal 槽。
// 语义上 vip 表示「这次动作已经涵盖了 normal 想做的事」，两者必须满足这个包含关系，
// 否则 normal 任务会被静默吞掉。
//
// 零值可用（等价于不带 Option 的 NewVip），但不可复制。
type VipLast struct {
	mu   sync.Mutex
	opts options

	vip    func()
	normal func()
	worker bool
}

// NewVip 创建一个 VipLast。不启动 goroutine，worker 在首次 Do/DoVip 时才创建。
func NewVip(opts ...Option) *VipLast {
	l := &VipLast{}
	for _, opt := range opts {
		opt(&l.opts)
	}
	return l
}

// Do 提交一个 normal 任务，覆盖 normal 槽中尚未执行的任务，立即返回。
//
// 不影响 vip 槽。若 vip 槽有待执行任务，vip 会先跑；也可能在此期间被新的 DoVip
// 连带清掉——normal 任务不保证执行。f 为 nil 时直接忽略。
func (l *VipLast) Do(f func()) {
	if f == nil {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	l.normal = f
	if !l.worker {
		l.worker = true
		go l.work()
	}
}

// DoVip 提交一个 vip 任务，覆盖 vip 槽并**清空 normal 槽**，立即返回。
//
// 被清掉的 normal 任务不会执行，也没有任何通知。f 为 nil 时直接忽略（不会清空 normal 槽）。
//
// 本次 DoVip 返回后，f 一定会被执行，除非在它开始执行之前又有新的 DoVip 覆盖了它。
func (l *VipLast) DoVip(f func()) {
	if f == nil {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	l.vip = f
	l.normal = nil // VIP 覆盖 normal
	if !l.worker {
		l.worker = true
		go l.work()
	}
}

func (l *VipLast) work() {
	defer l.workerExited()

	for {
		l.mu.Lock()
		var job func()
		switch {
		case l.vip != nil:
			job = l.vip
			l.vip = nil
		case l.normal != nil:
			job = l.normal
			l.normal = nil
		default:
			l.mu.Unlock()
			return
		}
		l.mu.Unlock()

		runTask(job, l.opts.panicHandler)
	}
}

// 与 Last 相同，正常退出和 Goexit 都通过同一临界区交还 worker 所有权。
func (l *VipLast) workerExited() {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.worker = false
	if l.vip != nil || l.normal != nil {
		l.worker = true
		go l.work()
	}
}
