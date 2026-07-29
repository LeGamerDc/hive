package last

// options 内部配置
type options struct {
	panicHandler func(any)
}

// Option 配置选项
type Option func(*options)

// WithPanicHandler 设置任务 panic 的处理函数，为 nil 时 panic 被静默恢复。
//
// h 在 worker goroutine 上同步调用，参数是 recover 到的值；不能再 panic。
// 无论是否设置，worker 都会继续处理下一个任务，不会因一次 panic 退出。
func WithPanicHandler(h func(any)) Option {
	return func(o *options) {
		o.panicHandler = h
	}
}
