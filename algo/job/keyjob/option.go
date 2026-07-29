package keyjob

// config 内部配置
type config struct {
	maxWorkers   int32
	queueSize    int32
	panicHandler func(key any, panicValue any)
}

func defaultConfig() config {
	return config{
		maxWorkers:   1,
		queueSize:    1024,
		panicHandler: nil,
	}
}

// Option 配置选项
type Option func(*config)

// WithMaxWorkers 设置同时执行的任务数上限，默认为 1（即全局串行）。
//
// n <= 0 会被修正为 1。它同时是完成通知 channel 的容量，所以必须在 New 时定死，
// 不支持运行期调整。不同 key 的并发度受此值封顶，与活跃 key 的数量无关。
func WithMaxWorkers(n int32) Option {
	return func(c *config) {
		c.maxWorkers = n
	}
}

// WithQueueSize 设置主任务队列的 channel 缓冲大小，默认为 1024。
//
// 所有 key 共用这一个入口队列，它只用于把任务交给调度器，缓冲满时 Dispatch 立即返回
// ErrQueueFull。⚠️ 传 0 得到无缓冲 channel，Dispatch 用的是非阻塞发送，
// 除非调度器恰好停在接收点，否则一律失败——不要配 0。
//
// 该值不限制单个 key 的积压：任务被调度器收下后转入 per-key 链表，链表无上限。
func WithQueueSize(n int32) Option {
	return func(c *config) {
		c.queueSize = n
	}
}

// WithPanicHandler 设置任务 panic 的处理函数，为 nil 时 panic 被静默恢复。
//
// h 在出事的任务 goroutine 上同步调用，收到出事任务的 key 和 recover 到的值；
// 必须自身并发安全且不能再 panic。无论是否设置，该 key 的后续任务都会照常执行。
func WithPanicHandler(h func(key any, panicValue any)) Option {
	return func(c *config) {
		c.panicHandler = h
	}
}
