// Package panicwrap 提供 panic 安全的函数执行包装器。所有包装器行为一致：
// defer + recover 捕获 panic，用 logger.Error 记下 panic 值和完整堆栈，
// 返回形如 "panic: <值>" 的 error，捕获后不重新抛出。
//
// 按「被包装函数的入参个数」和「它自己是否返回 error」选：
//
//	wrapped signature       0 args    1 arg     2 args    3 args
//	---------------------   -------   -------   -------   -------
//	func(...)               Do        Do1       Do2       Do3
//	func(...) error         DoE       Do1E      -         -
//	func() error, retried   Retry     -         -         -
//
// 表里没有的组合（比如 3 个入参且返回 error）自己包一层闭包再用 Do/DoE：
//
//	err := panicwrap.DoE(func() error { return save(ctx, a, b, c) })
//
//	// 保护一个后台 goroutine，panic 不会拖垮进程
//	go func() {
//		if err := panicwrap.Do(worker.Run); err != nil {
//			metrics.WorkerCrash.Inc()
//		}
//	}()
//
// 调用约束：
//
//   - 这是安全网，不是错误处理手段。可预期的失败仍应走 error 返回值。
//   - recover 会阻断内联；极热的内层循环里应把保护上提到循环之外。
//   - panic 被捕获后，被包装函数留下的中间状态（半改完的结构、未释放的锁）不会回滚，
//     调用方拿到 error 后要自行判断状态是否还可用。
//   - runtime.Goexit 和其他 goroutine 里的 panic 抓不到；后者需要在那个 goroutine
//     里再包一层。
package panicwrap

import (
	"fmt"
	"time"

	"github.com/legamerdc/hive/logger"
	"go.uber.org/zap"
)

// Do 执行 fn，捕获其中的 panic 并转成 error 返回；fn 正常返回时 err 为 nil。
func Do(fn func()) (err error) {
	defer func() {
		if r := recover(); r != nil {
			logger.Error("panic", zap.Any("panic", r), zap.Stack("stack"))
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	fn()
	return
}

// Do1 执行 fn(x)，捕获其中的 panic 并转成 error 返回；fn 正常返回时 err 为 nil。
func Do1[X any](fn func(X), x X) (err error) {
	defer func() {
		if r := recover(); r != nil {
			logger.Error("panic", zap.Any("panic", r), zap.Stack("stack"))
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	fn(x)
	return
}

// Do2 执行 fn(x, y)，捕获其中的 panic 并转成 error 返回；fn 正常返回时 err 为 nil。
func Do2[X any, Y any](fn func(X, Y), x X, y Y) (err error) {
	defer func() {
		if r := recover(); r != nil {
			logger.Error("panic", zap.Any("panic", r), zap.Stack("stack"))
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	fn(x, y)
	return
}

// Do3 执行 fn(x, y, z)，捕获其中的 panic 并转成 error 返回；fn 正常返回时 err 为 nil。
func Do3[X any, Y any, Z any](fn func(X, Y, Z), x X, y Y, z Z) (err error) {
	defer func() {
		if r := recover(); r != nil {
			logger.Error("panic", zap.Any("panic", r), zap.Stack("stack"))
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	fn(x, y, z)
	return
}

// DoE 执行 fn 并返回 fn 自身的 error；fn panic 时改为返回 panic 转成的 error。
func DoE(fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			logger.Error("panic", zap.Any("panic", r), zap.Stack("stack"))
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	err = fn()
	return
}

// Do1E 执行 fn(x) 并返回 fn 自身的 error；fn panic 时改为返回 panic 转成的 error。
func Do1E[X any](fn func(X) error, x X) (err error) {
	defer func() {
		if r := recover(); r != nil {
			logger.Error("panic", zap.Any("panic", r), zap.Stack("stack"))
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	err = fn(x)
	return
}

// Retry 最多执行 fn attempts 次，直到某次返回 nil；返回最后一次的 error，全部失败才非 nil。
// 每次执行都经 DoE 包装，因此 panic 只算作一次普通失败，不终止重试。
//
// fn 会被调用多次，必须幂等。delay 是两次尝试之间的等待，<= 0 表示不等待；
// 最后一次失败后不再等待直接返回。等待用 time.Sleep，既不可取消也不感知 context。
//
// ⚠️ attempts <= 0 时 fn 一次都不执行、直接返回 nil，看起来像成功；
// 次数来自配置或计算时务必先校验。
func Retry(fn func() error, attempts int, delay time.Duration) (err error) {
	for ; attempts > 0; attempts-- {
		if err = DoE(fn); err == nil {
			return nil
		}
		if attempts > 1 && delay > 0 {
			time.Sleep(delay)
		}
	}
	return
}
