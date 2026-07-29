// Package panicwrap 提供 panic 安全的函数执行包装器：把 panic 就地转成 error，
// 让一次意外不至于带走整个进程。
//
// 所有包装器的行为一致——defer + recover 捕获 panic，用 logger.Error 记下 panic 值
// 和完整堆栈，再返回形如 "panic: <值>" 的 error。捕获后不重新抛出。
//
// # 选哪个
//
// 按「被包装函数的入参个数」和「它自己是否返回 error」查表：
//
//	wrapped signature       0 args    1 arg     2 args    3 args
//	---------------------   -------   -------   -------   -------
//	func(...)               Do        Do1       Do2       Do3
//	func(...) error         DoE       Do1E      -         -
//	func() error, retried   Retry     -         -         -
//
// 表里没有的组合（比如 3 个入参且返回 error）自己包一层闭包再用 Do/DoE 即可：
//
//	err := panicwrap.DoE(func() error { return save(ctx, a, b, c) })
//
// 拆成 Do1/Do2/Do3 只是为了让调用点少写一层闭包，语义与 Do(func(){...}) 完全等价，
// 性能上也没有差别（闭包在这里不逃逸，两种写法都是 0 分配）。
//
// 最小用法：
//
//	// 保护一个后台 goroutine，panic 不会拖垮进程
//	go func() {
//		if err := panicwrap.Do(worker.Run); err != nil {
//			metrics.WorkerCrash.Inc()
//		}
//	}()
//
//	// 带参数调用，省去闭包
//	err := panicwrap.Do2(handleRequest, ctx, req)
//
//	// 最多试 3 次，每次间隔 100ms；任何一次 panic 都被当作失败继续重试
//	err := panicwrap.Retry(connectDB, 3, 100*time.Millisecond)
//
// 调用约束：
//
//   - 这是安全网，不是错误处理手段。可预期的失败仍应走 error 返回值。
//   - 单次包装的开销在纳秒级，但 recover 会阻断内联；极热的内层循环里应把保护上提一层。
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

// Do 执行无参数无返回值的函数，捕获 panic 并转换为 error。
//
// 如果函数执行过程中发生 panic，会：
//  1. 记录 panic 信息和堆栈到日志
//  2. 将 panic 转换为 error 返回
//
// 参数:
//   - fn: 要执行的函数
//
// 返回:
//   - err: 如果发生 panic，返回包含 panic 信息的 error；否则返回 nil
//
// 示例:
//
//	err := panicwrap.Do(func() {
//	    // 可能会 panic 的代码
//	    riskyOperation()
//	})
//	if err != nil {
//	    log.Printf("操作失败: %v", err)
//	}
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

// Do1 执行单参数无返回值的泛型函数，捕获 panic 并转换为 error。
//
// 类型参数:
//   - X: 函数参数类型
//
// 参数:
//   - fn: 要执行的函数
//   - x: 传递给函数的参数
//
// 返回:
//   - err: 如果发生 panic，返回包含 panic 信息的 error；否则返回 nil
//
// 示例:
//
//	err := panicwrap.Do1(processItem, item)
//	if err != nil {
//	    log.Printf("处理失败: %v", err)
//	}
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

// Do2 执行双参数无返回值的泛型函数，捕获 panic 并转换为 error。
//
// 类型参数:
//   - X: 第一个参数类型
//   - Y: 第二个参数类型
//
// 参数:
//   - fn: 要执行的函数
//   - x: 第一个参数
//   - y: 第二个参数
//
// 返回:
//   - err: 如果发生 panic，返回包含 panic 信息的 error；否则返回 nil
//
// 示例:
//
//	err := panicwrap.Do2(handleRequest, ctx, request)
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

// Do3 执行三参数无返回值的泛型函数，捕获 panic 并转换为 error。
//
// 类型参数:
//   - X: 第一个参数类型
//   - Y: 第二个参数类型
//   - Z: 第三个参数类型
//
// 参数:
//   - fn: 要执行的函数
//   - x: 第一个参数
//   - y: 第二个参数
//   - z: 第三个参数
//
// 返回:
//   - err: 如果发生 panic，返回包含 panic 信息的 error；否则返回 nil
//
// 示例:
//
//	err := panicwrap.Do3(processData, input, config, output)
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

// DoE 执行无参数返回 error 的函数，捕获 panic 并转换为 error。
//
// 如果函数正常返回 error，则返回该 error。
// 如果函数发生 panic，则返回包含 panic 信息的 error。
//
// 参数:
//   - fn: 要执行的函数
//
// 返回:
//   - err: 函数返回的 error 或 panic 转换的 error
//
// 示例:
//
//	err := panicwrap.DoE(func() error {
//	    return riskyOperation()
//	})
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

// Do1E 执行单参数返回 error 的泛型函数，捕获 panic 并转换为 error。
//
// 类型参数:
//   - X: 函数参数类型
//
// 参数:
//   - fn: 要执行的函数
//   - x: 传递给函数的参数
//
// 返回:
//   - err: 函数返回的 error 或 panic 转换的 error
//
// 示例:
//
//	err := panicwrap.Do1E(processWithError, data)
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

// Retry 带重试机制的函数执行，每次重试都有 panic 保护。
//
// 函数会尝试执行 fn 最多 attempts 次，直到成功（返回 nil）或用尽重试次数。
// 每次重试之间会等待 delay 时间。每次执行都通过 DoE 包装，确保 panic 安全。
//
// 参数:
//   - fn: 要执行的函数。会被调用多次，必须幂等
//   - attempts: 最大尝试次数。⚠️ attempts <= 0 时 fn 一次都不执行，直接返回 nil，
//     看起来像成功；由配置或计算得到的次数务必先做校验
//   - delay: 两次尝试之间的等待时间，<= 0 表示不等待
//
// 返回:
//   - err: 最后一次执行的 error（如果所有尝试都失败）；成功则为 nil
//
// 最后一次失败后不再等待 delay，直接返回。等待用的是 time.Sleep，
// 既不可取消也不感知 context —— 需要可中断的重试请自行实现。
//
// 示例:
//
//	// 最多重试 3 次，每次间隔 100ms
//	err := panicwrap.Retry(func() error {
//	    return connectToDatabase()
//	}, 3, 100*time.Millisecond)
//
//	if err != nil {
//	    log.Fatalf("连接数据库失败: %v", err)
//	}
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
