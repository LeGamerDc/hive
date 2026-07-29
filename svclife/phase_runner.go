package svclife

import (
	"context"
	"errors"
	"runtime/debug"
	"sync/atomic"
	"time"
)

// runPhase 执行一个组件某阶段的 hook，把「用户回调」包装成「框架可控、错误结构化、超时可观测」。
// 四个运行期阶段（Start/BeforeStop/Stop/AfterStop）都经它执行。h 为 nil（该阶段未注册）时直接返回 nil。
//   - parentCtx：来自 App 层（已含当前阶段的 App 级 timeout 与启动期 cancel）。
//
// 执行模型：由 hook 的 TimeoutPolicy 决定超时（ctx 到期）时框架的动作。
// 框架把带 deadline 的 ctx 交给 hook（deadline = min(App 级剩余预算, per-hook timeout)）：
//   - TimeoutWait（默认）：**同步等待 hook 返回**（即使已超时也等待完成），不起 goroutine、不在
//     ctx.Done() 时放弃。超时 / 取消的「检查」发生在 hook 执行的**间隙**——由 caller（Start 主循环 /
//     runStopPhase）在调用 runPhase 前后查 ctx 决定后续动作。
//   - TimeoutLeak：hook 跑在独立 goroutine，ctx 到期且未返回则**放弃等待、泄漏该 goroutine**、按
//     超时归因返回，流程继续（见 callHookLeaky）。
//
// runPhase 自身只负责忠实执行单个 hook 并对结果分类；超时归因（per-hook vs App 级）统一由
// classifyPhaseCause 完成，与策略无关。
//
// ⚠️ 取舍：TimeoutWait 的 hook 若不尊重 ctx（不在 ctx.Done() 时返回）会**永久挂住**对应 phase——
// 这是「等待完成 + 强屏障」的明确代价。要强制按时推进，请对该 hook 选 TimeoutLeak（代价是 goroutine
// 泄漏 + 弱屏障）。
func (a *App) runPhase(parentCtx context.Context, comp *node, p Phase, h *hook) error {
	if h == nil || h.fn == nil {
		return nil // 该阶段未注册：no-op，不计超时、不打日志
	}

	// 0. 执行前先查父 ctx：已 cancel/timeout 直接 short-circuit（防御性）。不调用回调。
	if parentCtx.Err() != nil {
		cause := &CanceledError{Cause: firstNonNil(context.Cause(parentCtx), parentCtx.Err())}
		perr := &PhaseError{Component: comp.name, Phase: p, Runtime: 0, Cause: cause}
		logPhaseSkipped(a.cfg.name, comp.name, p)
		return perr
	}

	// 1. 派生 phase 级 ctx（per-hook timeout 叠加在 parentCtx 上）。well-behaved hook 会在该 ctx
	//    取消时尽快返回；框架不主动打断。
	ctx := parentCtx
	if h.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(parentCtx, h.timeout)
		defer cancel()
	}

	started := time.Now()
	logPhaseExecuting(a.cfg.name, comp.name, p, h.timeout)

	// 2. 执行用户回调；panic 经 recover 转结构化 *PanicError。
	//    TimeoutWait（默认）：同步等待返回。TimeoutLeak：独立 goroutine + 到期放弃（泄漏）。
	var out hookOutcome
	if h.onTimeout == TimeoutLeak {
		out = a.callHookLeaky(ctx, comp.name, p, h.fn)
	} else {
		out = hookOutcome{err: safeCallHook(comp.name, p, ctx, h.fn)}
	}
	cause := classifyPhaseCause(out, parentCtx, ctx, h.timeout)

	runtime := time.Since(started)
	if cause == nil {
		logPhaseCompleted(a.cfg.name, comp.name, p, runtime)
		return nil
	}

	var panicErr *PanicError
	if errors.As(cause, &panicErr) {
		logComponentPanicked(a.cfg.name, comp.name, p, panicErr.Stack)
	}
	perr := wrapPhaseError(comp.name, p, runtime, cause)
	logPhaseFailed(a.cfg.name, comp.name, p, runtime, perr)
	return perr
}

// hookOutcome 是一次 hook 调用的原始执行结果，不做错误归因。
// abandoned 表示 TimeoutLeak 策略下 ctx 已到期且 hook 尚未返回，框架已放弃等待。
type hookOutcome struct {
	err       error
	abandoned bool
}

// safeCallHook 同步调用用户 hook 并把 panic 恢复成结构化 *PanicError（带 Value + Stack）。
// 不采用 algo/panicwrap.Do1E：后者会把 panic 拍平成 fmt.Errorf("panic: %v")，丢失 panic/error 的区分
// 与 stack——而二者是产出 ExitStartPanic / ExitStopPanic 退出码所必需的（见退出码分类）。
func safeCallHook(comp string, p Phase, ctx context.Context, fn func(context.Context) error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &PanicError{Component: comp, Phase: p, Value: r, Stack: debug.Stack()}
		}
	}()
	return fn(ctx)
}

// callHookLeaky 以 TimeoutLeak 策略执行 hook：把 hook 跑在独立 goroutine，select 在「hook 返回」与
// 「ctx 到期」之间。ctx 到期且 hook 尚未返回时，**放弃等待、泄漏该 goroutine**，并用 abandoned 明确
// 告诉 caller 这是一次放弃等待，而不是 hook 成功返回 nil。
//
// 安全性：
//   - worker 始终经 safeCallHook 执行 ⇒ 即便被放弃后 hook 再 panic 也被 recover、不崩进程；
//   - done 为 cap=1 缓冲 ⇒ worker 真返回时总能 send 后干净退出（hook 会返回 ⇒ 实际不泄漏；
//     只有「永不返回」的 hook 才真泄漏），且 send 永不阻塞；
//   - worker 只经 channel 回值、最多调日志函数，**从不写 App 字段** ⇒ 不破坏单写者不变量。
//
// 确定性归因（不依赖 select 随机性）：放弃时刻先非阻塞补读一次 done——只要 hook 真实返回值已可得，
// 就保留真实返回值（含 *PanicError，满足 panic 优先）；否则才归因为超时/取消并泄漏。
//
// late-return 日志（logPhaseLeakReturned）为 **best-effort**：abandoned 在「确认性补读」之前就置位，故
// 既可能误打（hook 恰在 deadline 返回、其值已被补读采用、未打过 phase leaked，worker 仍补一条 leak returned），
// 也可能漏打（worker 在 Store 对其可见前 Load 到 false）。两者都只是诊断观测的瑕疵——归因/退出码/流程推进
// 均不依赖它，生命周期正确性不受影响。
func (a *App) callHookLeaky(ctx context.Context, comp string, p Phase, fn func(context.Context) error) hookOutcome {
	done := make(chan error, 1)
	var abandoned atomic.Bool
	go func() {
		err := safeCallHook(comp, p, ctx, fn)
		done <- err // cap=1 缓冲：无论是否已被放弃都不阻塞
		if abandoned.Load() {
			logPhaseLeakReturned(a.cfg.name, comp, p, err) // 迟到返回的 best-effort 诊断
		}
	}()

	select {
	case err := <-done:
		return hookOutcome{err: err} // hook 先返回：保留真实结果
	case <-ctx.Done():
		abandoned.Store(true)
		select {
		case err := <-done:
			return hookOutcome{err: err} // 放弃时刻 hook 恰好已返回 ⇒ 仍优先采用真实结果
		default:
			logPhaseLeaked(a.cfg.name, comp, p)
			return hookOutcome{abandoned: true}
		}
	}
}

// wrapPhaseError 把用户/内部 cause 包装为统一的 *PhaseError。
func wrapPhaseError(comp string, p Phase, runtime time.Duration, cause error) *PhaseError {
	return &PhaseError{Component: comp, Phase: p, Runtime: runtime, Cause: cause}
}

// classifyPhaseCause 把 hookOutcome 归一成 PhaseError.Cause：
//   - panic 永远保留为 *PanicError；
//   - TimeoutLeak 放弃等待、hook 显式返回本次 ctx 错误、或 hook 返回 nil 但 ctx 已到期时，统一归因为
//     *TimeoutError / *CanceledError；
//   - 其它用户错误保留原样，避免把超时后才返回的真实诊断覆盖成 ctx 归因。
func classifyPhaseCause(out hookOutcome, parentCtx, phaseCtx context.Context, hookTimeout time.Duration) error {
	if out.err != nil {
		var panicErr *PanicError
		if errors.As(out.err, &panicErr) {
			return out.err
		}
		if phaseCtx.Err() != nil && isPhaseCtxErr(out.err, phaseCtx) {
			return classifyCtxErr(parentCtx, phaseCtx, hookTimeout, out.err)
		}
		return out.err
	}
	if out.abandoned || phaseCtx.Err() != nil {
		return classifyCtxErr(parentCtx, phaseCtx, hookTimeout, nil)
	}
	return nil
}

// isPhaseCtxErr 判断 err 是否携带本次 phase ctx 的取消/超时哨兵。Go 的 context 包只暴露
// context.Canceled / context.DeadlineExceeded 两个公共哨兵，因此这里只能做错误链匹配。
func isPhaseCtxErr(err error, phaseCtx context.Context) bool {
	ctxErr := phaseCtx.Err()
	return ctxErr != nil && errors.Is(err, ctxErr)
}

// classifyCtxErr 区分两类 ctx 取消（足够日志与错误链使用，不暴露 CancelSource）：
//   - *TimeoutError：hook 自身 timeout（parent 未 done、phaseCtx 已 done，且配置了 hookTimeout）。
//   - *CanceledError：父 ctx 取消（App 级 timeout / 启动期信号 / 用户 ctx）。
//
// observed 是 hook 返回的原始 ctx 相关错误（可为 nil），用于保留 "dial: context deadline exceeded"
// 这类诊断信息，同时仍暴露结构化 *TimeoutError / *CanceledError。
func classifyCtxErr(parentCtx, phaseCtx context.Context, hookTimeout time.Duration, observed error) error {
	if hookTimeout > 0 && parentCtx.Err() == nil && phaseCtx.Err() != nil {
		return &TimeoutError{Cause: firstNonNil(observed, context.Cause(phaseCtx), phaseCtx.Err())}
	}
	return &CanceledError{Cause: firstNonNil(
		observed,
		context.Cause(parentCtx), parentCtx.Err(),
		context.Cause(phaseCtx), phaseCtx.Err(),
	)}
}

// firstNonNil 返回首个非 nil 的 error。
func firstNonNil(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
