package svclife

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/legamerdc/hive/logger"
	"go.uber.org/zap"
)

// QuitMode 表达业务发起的退出意图。数值顺序同时是合并优先级：
// unset < maintain < quit < fault。
type QuitMode uint8

const (
	// QuitModeUnset 表示尚未收到外部退出请求，只用于查询，不是合法的 Shutdown 入参。
	QuitModeUnset QuitMode = iota
	// QuitModeMaintain 允许进入 BeforeStop/Stop，但暂不允许进入 AfterStop 和退出。
	QuitModeMaintain
	// QuitModeQuit 表示正常终止，允许完整停止并退出。
	QuitModeQuit
	// QuitModeFault 表示故障终止，允许完整停止并以 ExitRuntimeError 退出。
	QuitModeFault
)

func (m QuitMode) String() string {
	switch m {
	case QuitModeUnset:
		return "unset"
	case QuitModeMaintain:
		return "maintain"
	case QuitModeQuit:
		return "quit"
	case QuitModeFault:
		return "fault"
	default:
		return "invalid"
	}
}

// shutdownController 串行化 Shutdown、signal 与生命周期完成动作。
// 请求只增加状态；stopCh/exitCh 只关闭一次，且总是先发布 stop、再发布 exit。
type shutdownController struct {
	mu sync.Mutex

	currentMode   QuitMode
	stopRequested bool
	exitRequested bool
	finished      bool

	stopCh chan struct{}
	exitCh chan struct{}
}

type shutdownSnapshot struct {
	mode          QuitMode
	stopRequested bool
	exitRequested bool
}

type shutdownResult struct {
	before   shutdownSnapshot
	after    shutdownSnapshot
	finished bool
}

func newShutdownController() *shutdownController {
	return &shutdownController{
		stopCh: make(chan struct{}),
		exitCh: make(chan struct{}),
	}
}

func mergeQuitMode(current, requested QuitMode) QuitMode {
	if requested > current {
		return requested
	}
	return current
}

// requestMode 合并业务 mode，并按 mode 打开对应闸门。
func (c *shutdownController) requestMode(mode QuitMode) shutdownResult {
	c.mu.Lock()
	defer c.mu.Unlock()

	before := c.snapshotLocked()
	if c.finished {
		return shutdownResult{before: before, after: before, finished: true}
	}

	c.currentMode = mergeQuitMode(c.currentMode, mode)
	switch mode {
	case QuitModeMaintain:
		c.requestStopLocked()
	case QuitModeQuit, QuitModeFault:
		c.requestStopLocked()
		c.requestExitLocked()
	}

	return shutdownResult{before: before, after: c.snapshotLocked()}
}

// requestSignal 打开 stop/exit；仅在尚无业务 mode 时把 mode 初始化为 quit。
func (c *shutdownController) requestSignal() shutdownResult {
	c.mu.Lock()
	defer c.mu.Unlock()

	before := c.snapshotLocked()
	if c.finished {
		return shutdownResult{before: before, after: before, finished: true}
	}

	if c.currentMode == QuitModeUnset {
		c.currentMode = QuitModeQuit
	}
	c.requestStopLocked()
	c.requestExitLocked()

	return shutdownResult{before: before, after: c.snapshotLocked()}
}

// forceExit 仅供框架内部使用：允许进入 AfterStop，但不修改 mode、不关闭 stopCh。
// 用于框架启动失败回滚，以及 maintain 等待超时后的兜底放行。
func (c *shutdownController) forceExit() {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.finished {
		return
	}
	c.requestExitLocked()
}

func (c *shutdownController) snapshotLocked() shutdownSnapshot {
	return shutdownSnapshot{
		mode:          c.currentMode,
		stopRequested: c.stopRequested,
		exitRequested: c.exitRequested,
	}
}

func (c *shutdownController) requestStopLocked() {
	if !c.stopRequested {
		c.stopRequested = true
		close(c.stopCh)
	}
}

func (c *shutdownController) requestExitLocked() {
	if !c.exitRequested {
		c.exitRequested = true
		close(c.exitCh)
	}
}

// shouldAbortStart 判断当前请求是否应让 Start 进入启动期回滚。
// maintain-only 请求会延迟到 Start 提交 running 后处理；任何已允许 exit 的请求仍中断 Start。
func (c *shutdownController) shouldAbortStart() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.exitRequested || c.currentMode >= QuitModeQuit
}

func (c *shutdownController) mode() QuitMode {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.currentMode
}

// finish 与并发 Shutdown 竞争同一把锁，并返回本次完成动作最终观察到的 mode。
func (c *shutdownController) finish() QuitMode {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.finished = true
	return c.currentMode
}

// Quit 返回允许 App 进入停止主流程的 close-only channel。maintain、quit、fault 与 OS signal 都会关闭它。
// Quit 不表示允许退出，也不表示 App 已经停止。
func (a *App) Quit() <-chan struct{} { return a.shutdown.stopCh }

// Stopped 在 App 完成 AfterStop（或启动失败回滚）并落定 ExitReason 后关闭。
func (a *App) Stopped() <-chan struct{} { return a.stopped }

// Shutdown 非阻塞、并发安全。请求只会升级 mode；App 进入 stopped 后的请求被忽略。
// 非法 mode 会记录错误并按 fault 处理，避免错误调用导致 App 永久等待。
func (a *App) Shutdown(mode QuitMode) {
	requested := mode
	if mode < QuitModeMaintain || mode > QuitModeFault {
		logger.Error(logPrefix+"invalid app shutdown mode; treating as fault",
			zap.String("app", a.cfg.name),
			zap.Int("shutdown_mode", int(mode)))
		mode = QuitModeFault
	}
	result := a.shutdown.requestMode(mode)
	a.logShutdownResult("shutdowner", requested.String(), "", result)
}

func (a *App) logShutdownResult(source, requested, sig string, result shutdownResult) {
	if result.finished || result.before == result.after {
		return
	}
	fields := []zap.Field{
		zap.String("app", a.cfg.name),
		zap.String("shutdown_source", source),
		zap.String("requested_mode", requested),
		zap.String("mode_before", result.before.mode.String()),
		zap.String("mode_after", result.after.mode.String()),
	}
	if sig != "" {
		fields = append(fields, zap.String("signal", sig))
	}
	logger.Info(logPrefix+"app shutdown requested", fields...)
}

// setStartErr 仅在 failStart 调用，写一次后不被覆盖。
func (a *App) setStartErr(se *StartError) {
	if a.startErr == nil {
		a.startErr = se
	}
}

func (a *App) setStopErr(se *StopError) {
	a.stopErr = se
}

// ExitReason 是完成时落定的结构化退出原因。应在 Run 返回后或 <-Stopped() 后读取。
func (a *App) ExitReason() ExitReason { return a.exitReason }

func (a *App) resolveExitReason(mode QuitMode) ExitReason {
	if a.startErr != nil {
		return ExitReason{Code: classifyStartExitCode(a.startErr.Cause), Err: a.startErr}
	}
	if mode == QuitModeFault {
		if a.stopErr != nil {
			return ExitReason{Code: ExitRuntimeError, Err: a.stopErr}
		}
		return ExitReason{Code: ExitRuntimeError}
	}
	if a.stopErr != nil {
		return ExitReason{Code: classifyStopExitCode(a.stopErr), Err: a.stopErr}
	}
	return ExitReason{Code: ExitSuccess}
}

func classifyStartExitCode(cause error) ExitCode {
	if _, ok := errors.AsType[*PanicError](cause); ok {
		return ExitStartPanic
	}
	if _, ok := errors.AsType[*TimeoutError](cause); ok {
		return ExitStartTimeout
	}
	if errors.Is(cause, context.DeadlineExceeded) {
		return ExitStartTimeout
	}
	return ExitStartFail
}

func classifyStopExitCode(se *StopError) ExitCode {
	if se.TimedOut {
		return ExitStopTimeout
	}
	for _, e := range se.Errs {
		if _, ok := errors.AsType[*PanicError](e); ok {
			return ExitStopPanic
		}
	}
	return ExitStopFail
}

// signalRelay 从 Start 开始持续接收 SIGINT/SIGTERM，直到 App 进入 stopped。
type signalRelay struct {
	osCh chan os.Signal
	quit chan struct{}
	done chan struct{}
}

func (a *App) startSignalRelay() {
	sr := &signalRelay{
		osCh: make(chan os.Signal, 1),
		quit: make(chan struct{}),
		done: make(chan struct{}),
	}
	signal.Notify(sr.osCh, syscall.SIGINT, syscall.SIGTERM)
	a.signalRelay = sr
	go func() {
		defer close(sr.done)
		for {
			select {
			case sig := <-sr.osCh:
				result := a.shutdown.requestSignal()
				a.logShutdownResult("signal", QuitModeQuit.String(), sig.String(), result)
			case <-sr.quit:
				return
			}
		}
	}()
}

func (a *App) stopSignalRelay() {
	if sr := a.signalRelay; sr != nil {
		signal.Stop(sr.osCh)
		close(sr.quit)
		<-sr.done
		a.signalRelay = nil
	}
}

func (a *App) stopAuxIfStopped() {
	if a.state == stateStopped {
		a.stopSignalRelay()
	}
}
