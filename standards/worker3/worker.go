package worker3

import (
	"context"
	"errors"
	"runtime/debug"
	"time"

	"github.com/legamerdc/hive/algo/utils/syncx"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/internal/fifo"
	"github.com/legamerdc/hive/logger"
	"go.uber.org/zap"
)

type worker struct {
	mailbox
	manager   *Manager       // 不可变
	key       core.ObjectKey // 不可变
	inherited int            // 准入时复制；不受后续清扫影响
	notify    chan struct{}
	bypass    syncx.ScopedWaitGroup
	cancel    context.CancelFunc // worker 私有；窃取后只归窃取者
}

// invoke 只包住单个外部调用；工厂、Init 的 panic 都成为 ErrServerPanic。
// 参数是局部快照，任务被窃取之后 recover 也不读取 worker 状态。
func invoke(key core.ObjectKey, kind string, fn func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			logger.Error("worker callback panic", zap.String("key", key.String()), zap.String("kind", kind), zap.Any("panic", p), zap.ByteString("stack", debug.Stack()))
			err = core.ErrServerPanic
		}
	}()
	return fn()
}

func failEntries(key core.ObjectKey, q fifo.Queue[entry], err error) {
	for e, ok := q.Pop(); ok; e, ok = q.Pop() {
		_ = invoke(key, "task_error", func() error { e.task(nil, err); return nil })
	}
}

func (w *worker) run() {
	// 没有清理共享状态的 defer：stolen 的返回必须完全静默。
	m, key, bypass := w.manager, w.key, &w.bypass
	var mo core.ManagedObjectI
	err := invoke(key, "factory", func() error { mo = m.factory.NewManagedObject(key); return nil })
	if err == nil {
		err = invoke(key, "init", func() error { return mo.Init() })
	}
	if err != nil {
		w.initFailed(err)
		return
	}
	m.metrics.objectsTotal.WithLabelValues(key.Namespace, "success").Inc()
	m.metrics.objects.WithLabelValues(key.Namespace).Inc()
	m.failures.delete(keyOf(key))
	if w.publish(mo) {
		bypass.Begin()
	}
	var previous step
	var done, deadline <-chan struct{}
	for {
		next := w.next(previous, done, deadline)
		previous = next
		switch next.action {
		case exitAction:
			m.boundary("stolen_exit", w) // 只读不可变字段；生产环境为空操作
			return
		case killAction:
			w.finishKill(next.queued)
			return
		case taskAction:
			_ = invoke(key, "task", func() error { next.entry.task(mo, nil); return nil })
		case tickAction:
			now := m.clock().UnixMilli()
			_ = invoke(key, "tick", func() error { mo.Tick(next.round, now); return nil })
		case beginAction:
			bypass.End()
			ctx, cancel := context.WithTimeout(context.Background(), m.config.BeginDestroyTimeout)
			w.cancel = cancel // pinned，Kill 只能登记标志。
			deadline = ctx.Done()
			err := invoke(key, "begin_destroy", func() error { done = mo.BeginDestroy(ctx); return nil })
			if err != nil || done == nil {
				done = completed
			}
		case sealAction:
			w.cancel()
			m.boundary("sealed", w)
		case bypassAction:
			_ = bypass.Wait(context.Background())
			// 直接回 next，先查 stolen 再访问任何状态。
		case permitAction:
			w.awaitDestroy()
			return
		case parkAction:
			if done == nil {
				// running：只有 notify 可等。单 channel 接收比多路 select 便宜，这是空闲对象被唤醒的热路径。
				<-w.notify
				continue
			}
			select {
			case <-w.notify:
			case <-done:
			case <-deadline:
			}
		}
	}
}

var completed = func() <-chan struct{} { c := make(chan struct{}); close(c); return c }()

func (w *worker) initFailed(err error) {
	m := w.manager
	result := "init_fail" // 与 "backoff"（写入了失败记录）互斥：三种 result 之和等于 Init 的次数。
	if m.config.InitBackoff != nil && !m.closed.Load() && !routingError(err) {
		n, ttl := w.inherited+1, time.Duration(0)
		_ = invoke(w.key, "init_backoff", func() error { ttl = m.config.InitBackoff(w.key, n, err); return nil })
		// 策略可能跨过 Stop；停机后表已关闭，record 不再写入。
		if m.failures.record(keyOf(w.key), failure{count: n, err: err, route: w.key.RouteKey}, ttl) {
			result = "backoff"
		}
	}
	m.metrics.objectsTotal.WithLabelValues(w.key.Namespace, result).Inc()
	q, revoke := w.failInit(err)
	if revoke {
		m.failures.delete(keyOf(w.key))
	}
	m.boundary("init_sealed", w)
	m.remove(w) // 先摘除，再执行可能阻塞的错误完成。
	failEntries(w.key, q, err)
}
func routingError(err error) bool {
	return errors.Is(err, core.ErrWrongNode) || errors.Is(err, core.ErrWrongFlag) || errors.Is(err, core.ErrRetry)
}

func (w *worker) awaitDestroy() {
	m := w.manager
	m.metrics.waiting.Inc()
	for {
		q, wait := w.parkForPermit()
		if !wait {
			m.metrics.waiting.Dec()
			w.finishKill(q)
			return
		}
		select {
		case m.destroySem <- struct{}{}:
			m.boundary("permit_received", w)
			q, normal := w.commitPermit() // 令牌就绪不能覆盖已登记的 kill。
			m.metrics.waiting.Dec()
			if !normal {
				<-m.destroySem
				w.finishKill(q)
				return
			}
			w.destroy(w.reason)
			<-m.destroySem
			w.finish()
			m.remove(w)
			return
		case <-w.notify:
			// 可能是陈旧通知；回锁内检查，不把它解释成 Kill。
		}
	}
}
func (w *worker) destroy(reason core.CloseReason) {
	m, key, mo := w.manager, w.key, w.mo
	m.metrics.destroying.Inc()
	err := invoke(key, "destroy", func() error { return mo.Destroy(reason) })
	if err != nil {
		logger.Error("worker destroy failed", zap.String("key", key.String()), zap.String("reason", reason.String()), zap.Error(err))
	}
	m.metrics.destroying.Dec()
	m.metrics.objects.WithLabelValues(key.Namespace).Dec()
	m.metrics.destroyTotal.WithLabelValues(key.Namespace, reason.String()).Inc()
}
