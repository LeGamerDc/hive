package svclife

import (
	"errors"
	"time"

	"github.com/legamerdc/hive/logger"
	"go.uber.org/zap"
)

const logPrefix = "[svclife] "

// errorKind 把 phase 失败错误归类为日志字段 error_kind 的取值：
// "timeout"（hook 自身超时）/ "canceled"（父 ctx 取消）/ "panic" / "user"。
func errorKind(err error) string {
	if _, ok := errors.AsType[*PanicError](err); ok {
		return "panic"
	}
	if _, ok := errors.AsType[*TimeoutError](err); ok {
		return "timeout"
	}
	if _, ok := errors.AsType[*CanceledError](err); ok {
		return "canceled"
	}
	return "user"
}

func logComponentInitExecuting(appName, comp string) {
	logger.Info(logPrefix+"component init executing",
		zap.String("app", appName),
		zap.String("component", comp))
}

func logComponentInitFailed(appName, comp string, err error) {
	fields := []zap.Field{
		zap.String("app", appName),
		zap.String("component", comp),
		zap.Error(err),
	}
	if pe, ok := errors.AsType[*PanicError](err); ok {
		fields = append(fields, zap.ByteString("stack", pe.Stack))
	}
	logger.Error(logPrefix+"component init failed", fields...)
}

func logPhaseExecuting(appName, comp string, p Phase, hookTimeout time.Duration) {
	logger.Info(logPrefix+"phase executing",
		zap.String("app", appName),
		zap.String("component", comp),
		zap.String("phase", p.String()),
		zap.Duration("hook_timeout", hookTimeout))
}

func logPhaseCompleted(appName, comp string, p Phase, runtime time.Duration) {
	logger.Info(logPrefix+"phase completed",
		zap.String("app", appName),
		zap.String("component", comp),
		zap.String("phase", p.String()),
		zap.Duration("runtime", runtime))
}

func logPhaseFailed(appName, comp string, p Phase, runtime time.Duration, perr error) {
	logger.Error(logPrefix+"phase failed",
		zap.String("app", appName),
		zap.String("component", comp),
		zap.String("phase", p.String()),
		zap.Duration("runtime", runtime),
		zap.String("error_kind", errorKind(perr)),
		zap.Error(perr))
}

func logPhaseSkipped(appName, comp string, p Phase) {
	logger.Warn(logPrefix+"phase skipped",
		zap.String("app", appName),
		zap.String("component", comp),
		zap.String("phase", p.String()))
}

// logComponentPanicked 在 runPhase 捕获 panic 时额外打一条带 stack 的 Error 日志。
func logComponentPanicked(appName, comp string, p Phase, stack []byte) {
	logger.Error(logPrefix+"component panicked",
		zap.String("app", appName),
		zap.String("component", comp),
		zap.String("phase", p.String()),
		zap.ByteString("stack", stack))
}

// logPhaseLeaked 在 TimeoutLeak 策略的 hook 超时被放弃（泄漏其 goroutine）时打一条 Warn。
func logPhaseLeaked(appName, comp string, p Phase) {
	logger.Warn(logPrefix+"phase leaked",
		zap.String("app", appName),
		zap.String("component", comp),
		zap.String("phase", p.String()))
}

// logPhaseLeakReturned 在被放弃（泄漏）的 hook **最终返回**时打一条 **best-effort** 诊断
// （存在纳秒级竞态窗口，极端情况下可能漏打，见 callHookLeaky）。该函数可能由辅助（已泄漏的）
// goroutine 调用，故要求注入的 logger 实现必须并发安全（包级默认 logger 满足）。
func logPhaseLeakReturned(appName, comp string, p Phase, err error) {
	fields := []zap.Field{
		zap.String("app", appName),
		zap.String("component", comp),
		zap.String("phase", p.String()),
	}
	if err != nil {
		fields = append(fields, zap.String("error_kind", errorKind(err)), zap.Error(err))
	}
	logger.Warn(logPrefix+"phase leak returned", fields...)
}

// logObserverPanicked 在某个 LifecycleObserver 回调 panic 被 recover 时打一条带 stack 的
// Error 日志。observer panic 不影响生命周期结果（不进 ExitReason、不改退出码），只记录。
func logObserverPanicked(appName, point string, recovered any, stack []byte) {
	logger.Error(logPrefix+"lifecycle observer panicked",
		zap.String("app", appName),
		zap.String("observe_point", point),
		zap.Any("panic", recovered),
		zap.ByteString("stack", stack))
}
