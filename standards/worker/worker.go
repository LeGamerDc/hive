package worker

import (
	"context"
	"errors"
	"runtime/debug"
	"sync/atomic"

	"github.com/legamerdc/hive/algo/utils/panicwrap"
	"github.com/legamerdc/hive/algo/utils/syncx"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/logger"
	"go.uber.org/zap"
)

// control is a control message for the worker
type control struct {
	cmd      controlCmd
	tick     int64
	nowMilli int64
	reason   core.CloseReason
	waitChan chan struct{}
}

type controlCmd int

const (
	ctlTick controlCmd = iota
	ctlRefresh
	ctlKick
)

// Worker represents a single object's worker goroutine
type Worker struct {
	key     core.ObjectKey
	manager *Manager

	// bypass 是 TryExecute（worker goroutine 之外的读者）的提交窗口，
	// 拦截 init 之前和 destroy 之后的 TryExecute。
	bypass  syncx.ScopedWaitGroup
	managed core.ManagedObjectI

	taskCh chan core.Task
	ctlCh  chan control

	// destroyClaimed 由 cleanup 与 Kill 通过 CAS 竞争唯一销毁权，保证只销毁一次
	destroyClaimed atomic.Bool
	closeReason    core.CloseReason

	// halting 表示对象处于 BeginDestroy 阶段，期间 worker 持续处理任务直到 haltingDone 关闭
	halting       bool
	haltingDone   <-chan struct{}
	haltingCancel context.CancelFunc
}

// loop is the main worker loop
func (w *Worker) loop() {
	defer w.cleanup()

	// Initialize object
	if !w.init() {
		return
	}

	// Main loop
	for !w.processOnce() {
	}
}

// init initializes the worker's object
func (w *Worker) init() (success bool) {
	if w.manager.config.ObjectFactory == nil {
		return false
	}

	defer func() {
		if r := recover(); r != nil {
			logger.Error("worker init panic",
				zap.String("key", w.key.String()), zap.Any("error", r), zap.Stack("stack"))
			success = false
		}
	}()

	managed := w.manager.config.ObjectFactory.NewManagedObject(w.key)
	if err := managed.Init(); err != nil {
		logger.Error("worker init failed", zap.String("key", w.key.String()), zap.Error(err))
		// Drain pending tasks with error
		w.drainTasks(err)
		RecordWorkerCreated(w.key.Namespace, false)
		return false
	}

	w.managed = managed
	// Begin 须在 managed 赋值后调用：它建立 happens-before，令后续 TryExecute 读到 managed
	w.bypass.Begin()
	RecordWorkerCreated(w.key.Namespace, true)
	success = true
	logger.Info("worker init success", zap.String("key", w.key.String()))
	return
}

// processOnce processes one task or control message
func (w *Worker) processOnce() (stop bool) {
	defer func() {
		if r := recover(); r != nil {
			logger.Error("worker panic", zap.String("key", w.key.String()), zap.Any("error", r), zap.Stack("stack"))
		}
	}()

	// 两段式关闭的 halting 阶段：BeginDestroy 已调用，worker 继续处理任务，
	// 直到 server Recv 结束（haltingDone）或超时。ready task 优先，避免与
	// haltingDone 同时就绪时随机丢弃已入队的尾部消息。
	if w.halting {
		select {
		case task := <-w.taskCh:
			w.runTask(task, nil)
			return false
		default:
		}

		select {
		case task := <-w.taskCh:
			w.runTask(task, nil)
		case <-w.haltingDone:
			// Recv 已结束，销毁前以 err=nil 执行已入队的尾部消息，而非按 moved 丢弃
			w.drainTasks(nil)
			return true
		}
		return false
	}

	select {
	case task := <-w.taskCh:
		w.runTask(task, nil)
	case ctl, ok := <-w.ctlCh:
		if !ok {
			return true
		}
		stop = w.handleControl(ctl)
		if ctl.waitChan != nil {
			close(ctl.waitChan)
		}
	}
	return
}

// handleControl handles a control message
func (w *Worker) handleControl(ctl control) bool {
	managed := w.managed
	switch ctl.cmd {
	case ctlTick:
		if managed != nil {
			_ = panicwrap.Do2(managed.Tick, ctl.tick, ctl.nowMilli)
		}
	case ctlRefresh:
		// 锁刷新由 ManagedObject 处理
	case ctlKick:
		w.closeReason = ctl.reason
		// 启动两段式关闭：调用 BeginDestroy 后继续处理任务
		if managed != nil {
			timeout := w.manager.config.BeginDestroyTimeout
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			w.haltingCancel = cancel
			w.haltingDone = managed.BeginDestroy(ctx)
			w.halting = true
			return false // Don't stop immediately, continue processing tasks
		}
		return true // No managed object, stop immediately
	}
	return false
}

// cleanup cleans up the worker
func (w *Worker) cleanup() {
	logger.Info("worker cleanup", zap.String("key", w.key.String()))
	// Cancel the BeginDestroy context if it was set
	if w.haltingCancel != nil {
		w.haltingCancel()
	}

	// 销毁权已被 Kill 抢走：由 Kill 负责 Destroy/remove，这里只排空剩余任务
	if !w.claimDestroy() {
		w.drainTasks(core.ErrObjectMoved)
		return
	}

	w.closeBypassAndWait()
	w.destroyManaged(w.closeReason)
	w.manager.removeWorker(w.key)
	w.drainTasks(core.ErrObjectMoved)
}

func (w *Worker) closeBypassAndWait() {
	w.bypass.End()
	if err := w.bypass.Wait(context.Background()); err != nil && !errors.Is(err, syncx.ErrWaitNotEnded) {
		logger.Warn("worker bypass wait failed", zap.String("key", w.key.String()), zap.Error(err))
	}
}

func (w *Worker) closeBypass() {
	w.bypass.End()
}

func (w *Worker) claimDestroy() bool {
	return w.destroyClaimed.CompareAndSwap(false, true)
}

func (w *Worker) destroyManaged(reason core.CloseReason) {
	// 经 ManagedObjectI.Destroy 销毁：关闭 stream、调用用户 Destroy、释放分布式锁
	if managed := w.managed; managed != nil {
		func() {
			defer func() {
				if r := recover(); r != nil {
					_ = debug.Stack()
				}
			}()
			_ = managed.Destroy(reason)
		}()
		RecordWorkerDestroyed(w.key.Namespace, closeReasonToLabel(reason))
	}
}

func (w *Worker) runTask(task core.Task, err error) {
	if err == nil {
		w.manager.evAdd(w.key.WorkerKey())
	}
	_ = panicwrap.Do2[core.WrapObject](task, w.managed, err)
}

// closeReasonToLabel converts CloseReason to metrics label
func closeReasonToLabel(reason core.CloseReason) string {
	switch reason {
	case core.Migrating:
		return ReasonMigrating
	case core.IdleKick:
		return ReasonIdleKick
	case core.ForceKill:
		return ReasonForceKill
	case core.Shutdown:
		return ReasonShutdown
	default:
		return ReasonForceKill
	}
}

// drainTasks drains all pending tasks with an error
func (w *Worker) drainTasks(err error) {
	for {
		select {
		case task := <-w.taskCh:
			w.runTask(task, err)
		default:
			return
		}
	}
}

// dispatch dispatches a task to the worker
func (w *Worker) dispatch(task core.Task) bool {
	select {
	case w.taskCh <- task:
		return true
	default:
		return false
	}
}

// tick sends a tick control message
func (w *Worker) tick(round, nowMilli int64) {
	select {
	case w.ctlCh <- control{cmd: ctlTick, tick: round, nowMilli: nowMilli}:
	default:
	}
}

// kick sends a kick control message
func (w *Worker) kick(reason core.CloseReason) {
	select {
	case w.ctlCh <- control{cmd: ctlKick, reason: reason}:
	default:
	}
}

// kickWait sends a kick control message and returns a channel to wait for completion
// Returns false if the worker is busy (control channel full) or ctlCh already closed (Kill)
func (w *Worker) kickWait(reason core.CloseReason) (wait chan struct{}, ok bool) {
	wait = make(chan struct{})

	// ctlCh 可能已被 Kill 关闭，向已关闭 channel 发送会 panic，此处兜底当作繁忙处理
	defer func() {
		if r := recover(); r != nil {
			wait = nil
			ok = false
		}
	}()

	select {
	case w.ctlCh <- control{cmd: ctlKick, reason: reason, waitChan: wait}:
		return wait, true
	default:
		return nil, false
	}
}

func (w *Worker) closeControl() {
	defer func() {
		_ = recover()
	}()
	close(w.ctlCh)
}
