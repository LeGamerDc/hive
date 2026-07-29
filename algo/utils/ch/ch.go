// Package ch 提供 channel 相关的工具函数，覆盖优雅退出路径上的两类常见动作：
// 汇总多个「已完成」信号，以及排空缓冲队列里的残留数据。
//
//	函数              阻塞     用途
//	--------------    ------   ------------------------------------------
//	CheckChanClose    否       快照：此刻有几个信号 channel 已关闭
//	WaitChanClose     是       等待若干信号 channel 关闭，受 ctx 约束
//	DrainChan         否       取走 channel 里现有的全部元素并逐个处理
//
// [CheckChanClose] 与 [WaitChanClose] 面向「信号 channel」，即只用 close 表达事件、
// 从不发送数据的 chan struct{}；它们靠「关闭后可读」判定，若 channel 里发过数据会误判。
// 两者都返回已关闭的数量而非 bool，调用方据此判断是全部完成还是部分完成。
//
// 最小用法：
//
//	// 停机时通知所有 worker 退出，最多等 5 秒
//	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
//	defer cancel()
//	if n := ch.WaitChanClose(ctx, doneChs...); n != len(doneChs) {
//		logger.Warn("shutdown timeout", zap.Int("exited", n), zap.Int("total", len(doneChs)))
//	}
//
//	// 关闭前把发送队列里的残留消息回执给调用方
//	ch.DrainChan(sendQ, func(m *msg) { m.notify(ErrClosed) })
package ch

import "context"

// CheckChanClose 非阻塞检查多个信号 channel 是否已关闭。
//
// 该函数遍历传入的所有 channel，使用 select+default 模式进行非阻塞检查。
// 如果 channel 已关闭（可以读取），计数器加一；否则跳过。
// nil channel 会被自动跳过。
//
// 参数:
//   - chs: 可变数量的信号 channel (chan struct{})
//
// 返回:
//   - n: 已关闭的 channel 数量。nil channel 不计入，因此 chs 含 nil 时
//     n 永远小于 len(chs)，不要用 n == len(chs) 之外的等式做判断。
//
// 使用场景:
//   - 快速检查多个 goroutine 是否已经退出
//   - 非阻塞轮询多个信号状态
//
// 示例:
//
//	done1, done2 := make(chan struct{}), make(chan struct{})
//	close(done1)
//	n := CheckChanClose(done1, done2) // n = 1
func CheckChanClose(chs ...chan struct{}) (n int) {
	if len(chs) == 0 {
		return
	}
	for _, ch := range chs {
		if ch == nil {
			continue
		}
		select {
		case <-ch:
			n++
		default:
		}
	}
	return
}

// WaitChanClose 阻塞等待多个信号 channel 关闭，支持 context 取消。
//
// 该函数按顺序等待每个 channel 关闭。如果在等待过程中 context 被取消，
// 函数会立即返回，并对剩余未检查的 channel 执行非阻塞检查。
// nil channel 会被自动跳过。
//
// 参数:
//   - ctx: 用于取消等待的 context
//   - chs: 可变数量的信号 channel (chan struct{})
//
// 返回:
//   - n: 已关闭的 channel 数量（包括等待到的和 context 取消后非阻塞检查到的）。
//     nil channel 不计入。n == len(chs) 表示全部关闭，小于则说明 ctx 已到期。
//
// 等待是逐个进行的，这不影响结果：全部关闭时无论顺序如何都会等到，
// ctx 到期时剩余 channel 会被补一次非阻塞检查，因此 n 始终是退出瞬间的真实值。
// 唯一的差别是中途不可观测——阻塞在第 1 个 channel 上时，第 5 个已经关闭也不会被提前计数。
//
// 使用场景:
//   - 等待多个 goroutine 优雅退出
//   - 带超时的多任务完成等待
//
// 示例:
//
//	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
//	defer cancel()
//	done1, done2 := make(chan struct{}), make(chan struct{})
//	go func() { close(done1) }()
//	n := WaitChanClose(ctx, done1, done2) // 等待直到超时或全部关闭
func WaitChanClose(ctx context.Context, chs ...chan struct{}) (n int) {
	if len(chs) == 0 {
		return 0
	}
	for i, ch := range chs {
		if ch == nil {
			continue
		}
		select {
		case <-ch:
			n++
		case <-ctx.Done():
			return n + CheckChanClose(chs[i:]...)
		}
	}
	return
}

// DrainChan 非阻塞清空 channel 中的所有数据。
//
// 该函数持续从 channel 读取数据，直到 channel 为空或已关闭。
// 对于每个读取到的元素，会调用提供的回调函数进行处理。
//
// 只处理调用瞬间已在 channel 中的元素，不等待后续写入；因此仍有生产者在写时，
// DrainChan 返回不代表 channel 已空——排空语义要求调用方先停掉所有生产者。
// fn 在调用方 goroutine 上同步执行，其中 panic 会直接向上抛出，剩余元素不再处理。
//
// 类型参数:
//   - T: channel 中元素的类型
//
// 参数:
//   - ch: 只读 channel
//   - fn: 处理每个元素的回调函数
//
// 使用场景:
//   - 清空缓冲 channel 中的残留数据
//   - 非阻塞消费 channel 中的所有可用消息
//   - 优雅关闭时处理队列中的剩余任务
//
// 示例:
//
//	ch := make(chan int, 10)
//	ch <- 1
//	ch <- 2
//	ch <- 3
//	var sum int
//	DrainChan(ch, func(v int) { sum += v }) // sum = 6
func DrainChan[T any](ch <-chan T, fn func(T)) {
	for {
		select {
		case v, ok := <-ch:
			if !ok {
				return
			}
			fn(v)
		default:
			return
		}
	}
}
