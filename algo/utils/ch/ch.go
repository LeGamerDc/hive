// Package ch 提供优雅退出路径上的 channel 工具：汇总多个「已完成」信号
// （[CheckChanClose]、[WaitChanClose]），以及排空缓冲队列里的残留数据（[DrainChan]）。
//
// ⚠️ 前两者只适用于「信号 channel」，即只用 close 表达事件、从不发送数据的 chan struct{}：
// 它们靠「能读出来」判定关闭，channel 里若发过数据会被误判成已关闭。两者返回已关闭的数量
// 而非 bool，调用方据此区分全部完成与部分完成。
//
//	// 停机时等所有 worker 退出，最多等 5 秒
//	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
//	defer cancel()
//	if n := ch.WaitChanClose(ctx, doneChs...); n != len(doneChs) {
//		logger.Warn("shutdown timeout", zap.Int("exited", n), zap.Int("total", len(doneChs)))
//	}
package ch

import "context"

// CheckChanClose 非阻塞检查 chs 中有几个信号 channel 已关闭，返回该数量 n。时间 O(len(chs))。
//
// nil channel 被跳过且不计入 n，因此 chs 含 nil 时 n 恒小于 len(chs)。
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

// WaitChanClose 逐个阻塞等待 chs 中的信号 channel 关闭，返回已关闭的数量 n；
// ctx 取消或到期时立即返回，并对剩余 channel 补一次非阻塞检查，因此 n 始终是退出瞬间的真实值。
//
// nil channel 被跳过且不计入 n；chs 不含 nil 时，n == len(chs) 即表示全部关闭，
// 小于则说明 ctx 已到期。单个等待无法中途取消，只能靠 ctx 整体退出。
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

// DrainChan 非阻塞取走 ch 中当前已有的元素，逐个交给 fn 处理，channel 为空或已关闭时返回。
//
// 不等待后续写入：调用前必须先停掉所有生产者，否则返回不代表 channel 已空。
// fn 在调用方 goroutine 上同步执行，其中的 panic 会直接向上抛出，剩余元素不再处理。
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
