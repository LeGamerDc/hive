package svclife

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/legamerdc/hive/logger"
	"go.uber.org/multierr"
	"go.uber.org/zap"
)

// App 是生命周期容器。零值不可用，必须通过 New 构造。
//
// 并发模型：
//   - state/startErr/stopErr/started/exitReason 仅由控制 goroutine 写；
//   - Shutdown 与 signal relay 只更新并发安全的 shutdownController；
//   - 完成动作与并发 Shutdown 通过 controller 的互斥锁落定最终 mode。
type App struct {
	cfg      *config
	state    appState      // 单 goroutine 驱动的普通字段；零值即 stateBuilt
	running  chan struct{} // close-only：仅供内部提交边界同步
	stopped  chan struct{} // close-only：App 进入 stopped 终态时 close
	shutdown *shutdownController

	startErr   *StartError // 启动失败写一次（不被覆盖）
	stopErr    *StopError  // 停止失败写入
	exitReason ExitReason  // controller 落定 mode 后、close(stopped) 前写入

	signalRelay *signalRelay

	topo    []*node // 拓扑序全部组件
	started []*node // 已成功 Start 的组件（按 Start 顺序）
}

// ExitReason 是退出原因的结构化描述，由 App.ExitReason 读取（读取时机见该方法）。
type ExitReason struct {
	// Code 是最终退出码，落定优先级见 ExitCode。
	Code ExitCode
	// Err 是导致该退出码的结构化错误：*StartError（启动失败，含其回滚错误）或
	// *StopError（停止失败聚合）。干净退出、以及 fault 且停止干净时为 nil。
	Err error
}

// New 构造 App：构建依赖图、Dry-Run 校验、并按拓扑序执行所有组件的 init 构造函数
// （收集 Start/BeforeStop/Stop/AfterStop 回调）。任一环节失败返回 error 且不持有任何 OS 资源
// （不注册 signal handler、不起 goroutine）。
func New(opts ...Option) (app *App, err error) {
	cfg := newDefaultConfig()
	for _, opt := range opts {
		opt.apply(cfg)
	}

	a := &App{
		cfg:      cfg,
		running:  make(chan struct{}),
		stopped:  make(chan struct{}),
		shutdown: newShutdownController(),
	}
	// OnInitDone 是构造阶段结束的边界观察点：无论成功或失败都在 New 返回前触发一次
	// （err 即 New 将返回的错误，nil 表示成功）。失败时它是唯一的终态通知（无 App、无 OnAppDone）。
	defer func() { a.fireInitDone(err) }()

	// ---- 第一批：节点级校验 + 签名分析（不跑 init）→ 图级校验（产出者唯一/可满足/未知依赖/环）。 ----
	components, providers, errs := analyzeRegistrations(cfg.registrations)
	var topo []*node
	if len(errs) == 0 {
		t, e := buildGraph(components, providers)
		if e != nil {
			errs = append(errs, e)
		} else {
			topo = t
		}
	}
	if len(errs) > 0 {
		return nil, multierr.Combine(errs...)
	}

	// ---- 第二批：构造期取值 + 注入。valueStore: 类型 → 已就绪的值。 ----
	valueStore := make(map[reflect.Type]reflect.Value)

	// 先按 regIndex 序逐个调用 WithProvider 取值预置（provider 无依赖、先于所有 component）。
	// provider 返回 error 或 panic ⇒ New 失败（先于 component，停在 component 构造之前）。
	for _, p := range providers {
		logComponentInitExecuting(a.cfg.name, p.id)
		vals, provErr := safeCallProvider(p.id, p.init)
		if provErr != nil {
			logComponentInitFailed(a.cfg.name, p.id, provErr)
			return nil, &InitError{Component: p.id, Cause: provErr}
		}
		for t, v := range vals {
			valueStore[t] = v
		}
	}

	// 再按拓扑序逐个调 component 构造（注入依赖、登记产出）。
	for _, n := range topo {
		lc := newLifecycleHandle(a, n.name)
		logComponentInitExecuting(a.cfg.name, n.name)
		vals, initErr := safeCallInit(n, lc, valueStore)
		if initErr != nil {
			logComponentInitFailed(a.cfg.name, n.name, initErr)
			return nil, &InitError{Component: n.name, Cause: initErr}
		}
		hk, hkErr := lc.freeze()
		if hkErr != nil {
			return nil, hkErr
		}
		// 0-hook 放宽：仅当「无 hook 且无 DI 产出」才报错（纯产出者合法）。
		if hk.empty() && len(n.outputs) == 0 {
			return nil, fmt.Errorf("%w: %q", ErrComponentNoHook, n.name)
		}
		n.hooks = hk
		for t, v := range vals {
			valueStore[t] = v
		}
	}

	// a.topo 含 0-hook 产出者（生命周期惰性过客，runPhase 对 nil hook no-op）；provider 不在其中。
	a.topo = topo
	return a, nil
}

// Run 是驱动 App 生命周期的唯一对外入口：
// Start（拓扑序）→ 等待 stop → BeforeStop（逆拓扑序）→ Stop（逆拓扑序）→
// 等待 exit → AfterStop（逆拓扑序）。
// 启停由内部 start/stop 完成（不对外导出，杜绝用户绕过 Run 直接驱动）。退出码完全由框架按生命周期结果预定义：
//   - 启动失败（普通 / panic / 超时）：ExitStartFail / ExitStartPanic / ExitStartTimeout
//   - quit / maintain / signal 后干净停止：ExitSuccess(0)
//   - 最终有效 mode 为 fault：ExitRuntimeError(7)
//   - 停止失败（普通 / panic / 整体超时）：ExitStopFail / ExitStopPanic / ExitStopTimeout
//
// 调用约束：
//   - os.Exit 会跳过 defer，调用方须在 Run 返回后显式 flush 日志（logger.Sync()）。
//   - 单次启停：stopped 是终态，App 不可重启；对已 stopped 的 App 再次 Run 不会重新启动，
//     直接返回既有 ExitReason 的退出码。
//   - 二次 Ctrl-C 不强杀：重复 signal 只产生幂等的闸门请求。若某个 hook 卡死（TimeoutWait
//     且不响应 ctx），只能靠 SIGKILL 或外部 supervisor 兜底。
func (a *App) Run() int {
	if err := a.start(context.Background()); err != nil {
		return int(a.ExitReason().Code) // start 内已回滚到 stopped 并写好 ExitReason
	}
	<-a.Quit()
	_ = a.stop()
	return int(a.ExitReason().Code)
}

// start 阻塞执行 Start 阶段（拓扑序）。仅由 Run 驱动（不对外导出）；测试经 export_test.go 单独调度。
//
// ctx 语义：startCtx 直接派生自 parentCtx（叠加 StartTimeout）。parentCtx 取消 / StartTimeout
// 到期经 context 树天然传播，可中断正在执行的 hook。外部 Shutdown/signal 请求则**不**取消 startCtx，
// 由控制 goroutine 在组件间隙/末刻观察 controller 后处理（不中途打断 hook）。
// maintain-only 请求延迟到 Start 提交 running 后进入正常 Stop；quit/fault/signal 触发启动期回滚。
// start 成功返回后 startCtx 即被 cancel —— parentCtx 在 running 期被取消不会触发停止。
//
//   - 成功后 App 进入 running，返回 nil。
//   - 失败时已对已 Start 组件按「逆序 BeforeStop + 逆序 Stop + 逆序 AfterStop」完成回滚；
//     返回 *StartError。
func (a *App) start(parentCtx context.Context) (err error) {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	// 1. built → starting（单 goroutine 驱动，普通判断/赋值）
	if a.state != stateBuilt {
		if a.state == stateStopped {
			return ErrAlreadyStopped
		}
		return ErrInvalidState
	}
	a.state = stateStarting
	logger.Info(logPrefix+"app starting", zap.String("app", a.cfg.name))

	// 2. signal relay 从 Start 开始持续存活到 stopped。
	a.startSignalRelay()
	defer a.stopAuxIfStopped() // 仅在 stopped 终态时停辅助 goroutine（成功转 running 则保留）

	// 3. 派生 startCtx：parentCtx → +StartTimeout。外部 Shutdown/signal 请求不 cancel startCtx。
	startCtx, cancelStart := context.WithCancel(parentCtx)
	defer cancelStart()
	if a.cfg.startTimeout > 0 {
		var cancelTO context.CancelFunc
		startCtx, cancelTO = context.WithTimeout(startCtx, a.cfg.startTimeout)
		defer cancelTO()
	}

	// failStart：统一失败收尾 —— 写 startErr、推进 stopped，返回 *StartError。
	// rollbackErr 用具体类型 *StopError 接收：干净回滚返回 (*StopError)(nil)，若以 error 形参
	// 接收会被装箱成非 nil interface（typed-nil 陷阱），导致 RollbackErr != nil。仅在非 nil 时写入。
	failStart := func(cause error, rollbackErr *StopError) error {
		se := &StartError{Cause: cause}
		if rollbackErr != nil {
			se.RollbackErr = rollbackErr
		}
		a.setStartErr(se) // 写一次，不被覆盖
		a.markStopped()   // 落定终态 stopped 并 close(stopped)
		logger.Error(logPrefix+"app start failed", zap.String("app", a.cfg.name), zap.Error(se))
		return se
	}

	// abortByShutdown：启动期观察到 exit-capable 外部请求，按外部 mode 驱动回滚。
	// maintain-only 请求不构成启动失败，会延迟到 Start 提交 running 后再进入正常 Stop。
	abortByShutdown := func(started []*node) error {
		perr := &PhaseError{Phase: PhaseStart, Cause: &CanceledError{Cause: errShutdownDuringStart}}
		a.fireStartDone(perr) // Start 相位以失败收尾，先于回滚通知 observer
		a.markStopping(stateStarting)
		rollbackErr := a.rollback(started, perr)
		return failStart(perr, rollbackErr)
	}
	abortByContext := func(started []*node) error {
		perr := &PhaseError{Phase: PhaseStart, Cause: classifyCtxErr(startCtx, startCtx, 0, nil)}
		a.fireStartDone(perr) // 同上：先通知 Start 失败，再回滚
		a.markStopping(stateStarting)
		a.shutdown.forceExit()
		rollbackErr := a.rollback(started, perr)
		return failStart(perr, rollbackErr)
	}

	// 4. Start 阶段（拓扑序），记录「已 Start 组件」。框架 ctx 失败优先于并发外部请求。
	started := make([]*node, 0, len(a.topo))
	for _, n := range a.topo {
		if startCtx.Err() != nil {
			return abortByContext(started)
		}
		if a.shutdown.shouldAbortStart() {
			return abortByShutdown(started)
		}
		if perr := a.runPhase(startCtx, n, PhaseStart, n.hooks.start); perr != nil {
			a.fireStartDone(perr) // Start hook 失败，先通知 observer 再回滚
			a.markStopping(stateStarting)
			a.shutdown.forceExit()
			rollbackErr := a.rollback(started, perr)
			return failStart(perr, rollbackErr)
		}
		started = append(started, n)
	}
	a.started = started

	// 5+6. 最后检查是启动期/运行期请求的提交边界。
	if startCtx.Err() != nil {
		return abortByContext(started)
	}
	if a.shutdown.shouldAbortStart() {
		return abortByShutdown(started)
	}

	// 最后检查通过后到达的请求归为运行期请求；stopCh 会让 Run 立即进入停止流程。
	a.state = stateRunning
	close(a.running)

	logger.Info(logPrefix+"app started", zap.String("app", a.cfg.name), zap.Int("components", len(started)))
	a.fireStartDone(nil) // 已提交 running 之后才通知，避免制造新的启动/运行归类窗口
	return nil
}

// stop 执行 BeforeStop、Stop，等待 exit 闸门，再执行 AfterStop。各阶段分别受独立 timeout 约束。
//
//   - 仅在 running 推进；其它状态：built/starting → ErrInvalidState；
//     stopped → ErrAlreadyStopped；stopping → 返回 nil（单 goroutine 驱动下不可达，仅防御）。
//   - 收集所有非 nil 错误，合并为 *StopError 返回（停止阶段错误不中断流程，但被记录）。
func (a *App) stop() error {
	if a.state != stateRunning {
		switch a.state {
		case stateStopped:
			return ErrAlreadyStopped
		case stateStopping:
			return nil // 单 goroutine 驱动下不可达，保留为防御
		default:
			return ErrInvalidState
		}
	}
	a.state = stateStopping
	logger.Info(logPrefix+"app stopping", zap.String("app", a.cfg.name))

	serr := a.runStopSequence(a.started, nil)
	if serr != nil {
		a.setStopErr(serr)
	}

	a.markStopped()
	a.stopSignalRelay()

	if serr != nil {
		logger.Error(logPrefix+"app stopped with errors",
			zap.String("app", a.cfg.name),
			zap.Error(serr),
			zap.Int("exit_code", int(a.ExitReason().Code)))
		return serr
	}
	logger.Info(logPrefix+"app stopped", zap.String("app", a.cfg.name))
	return nil
}

// cause 区分停止来源：正常停止为 nil；启动失败回滚为对应的启动失败原因（透传给 OnStopBegin）。
func (a *App) runStopSequence(started []*node, cause error) *StopError {
	a.fireStopBegin(a.shutdown.mode(), cause) // 进入停止主流程之前；mode 为当前快照（回滚时可能为 unset）
	beforeStopErr := a.runStopPhaseWithTimeout(started, PhaseBeforeStop, a.cfg.beforeStopTimeout)
	stopErr := a.runStopPhaseWithTimeout(started, PhaseStop, a.cfg.stopTimeout)
	preExitErr := combineStopErrors(beforeStopErr, stopErr)
	a.fireStopDone(preExitErr) // BeforeStop + Stop 结束、等待 exit 之前
	a.waitForExit()
	a.fireAfterStopBegin() // exit 闸门已打开、进入 AfterStop 之前（maintain 等待已结束）
	afterStopErr := a.runStopPhaseWithTimeout(started, PhaseAfterStop, a.cfg.afterStopTimeout)
	return combineStopErrors(preExitErr, afterStopErr)
}

func (a *App) waitForExit() {
	select {
	case <-a.shutdown.exitCh:
		return
	default:
	}

	mode := a.shutdown.mode()
	logger.Info(logPrefix+"app waiting for exit",
		zap.String("app", a.cfg.name),
		zap.String("quit_mode", mode.String()),
		zap.Duration("maintain_timeout", a.cfg.maintainTimeout))

	if a.cfg.maintainTimeout <= 0 {
		<-a.shutdown.exitCh
	} else {
		timer := time.NewTimer(a.cfg.maintainTimeout)
		defer timer.Stop()
		select {
		case <-a.shutdown.exitCh:
		case <-timer.C:
			logger.Warn(logPrefix+"app maintain wait timed out",
				zap.String("app", a.cfg.name),
				zap.String("quit_mode", a.shutdown.mode().String()),
				zap.Duration("maintain_timeout", a.cfg.maintainTimeout))
			a.shutdown.forceExit()
		}
	}

	logger.Info(logPrefix+"app exit wait released",
		zap.String("app", a.cfg.name),
		zap.String("quit_mode", a.shutdown.mode().String()))
}

func (a *App) runStopPhaseWithTimeout(started []*node, phase Phase, timeout time.Duration) *StopError {
	ctx := context.Background()
	cancel := func() {}
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, timeout)
	}
	serr := a.runStopPhase(ctx, started, phase)
	cancel()
	return serr
}

// runStopPhase 执行单个停止阶段；best-effort 聚合为 *StopError。
func (a *App) runStopPhase(ctx context.Context, started []*node, phase Phase) *StopError {
	var errs []error
	var skipped int
	timedOut := false

	var phaseHook func(*node) *hook
	switch phase {
	case PhaseBeforeStop:
		phaseHook = func(n *node) *hook { return n.hooks.beforeStop }
	case PhaseStop:
		phaseHook = func(n *node) *hook { return n.hooks.stop }
	case PhaseAfterStop:
		phaseHook = func(n *node) *hook { return n.hooks.afterStop }
	default:
		return nil
	}

	runOne := func(comp *node, h *hook) {
		// 未注册的阶段：no-op，不计 skipped、不打日志。
		if h == nil || h.fn == nil {
			return
		}
		// 进入前先查 ctx：已过期 ⇒ 计 skipped + 标 timedOut + 打 "phase skipped"，不调用回调。
		if ctx.Err() != nil {
			skipped++
			timedOut = true
			logPhaseSkipped(a.cfg.name, comp.name, phase)
			return
		}
		perr := a.runPhase(ctx, comp, phase, h)
		// runPhase 返回后再查一次：若停止预算在回调执行期间耗尽，本组件算「已尝试但超时」。
		if ctx.Err() != nil {
			timedOut = true
		}
		if perr != nil {
			errs = append(errs, perr)
		}
	}

	for _, s := range slices.Backward(started) {
		runOne(s, phaseHook(s))
	}

	if len(errs) == 0 && skipped == 0 && !timedOut {
		return nil
	}
	return &StopError{Errs: errs, Skipped: skipped, TimedOut: timedOut, Cause: context.Cause(ctx)}
}

func combineStopErrors(parts ...*StopError) *StopError {
	var combined StopError
	for _, part := range parts {
		if part == nil {
			continue
		}
		combined.Errs = append(combined.Errs, part.Errs...)
		combined.Skipped += part.Skipped
		combined.TimedOut = combined.TimedOut || part.TimedOut
		combined.Cause = firstNonNil(combined.Cause, part.Cause)
	}
	if len(combined.Errs) == 0 && combined.Skipped == 0 && !combined.TimedOut {
		return nil
	}
	return &combined
}

// rollback 对已 Start 组件执行 BeforeStop → Stop → 等待 exit → AfterStop。
// cause 为启动失败原因，透传给 OnStopBegin。
func (a *App) rollback(started []*node, cause error) *StopError {
	logger.Info(logPrefix+"app rolling back",
		zap.String("app", a.cfg.name),
		zap.Int("started", len(started)),
		zap.Duration("before_stop_timeout", a.cfg.beforeStopTimeout),
		zap.Duration("stop_timeout", a.cfg.stopTimeout),
		zap.Duration("after_stop_timeout", a.cfg.afterStopTimeout),
		zap.Duration("maintain_timeout", a.cfg.maintainTimeout))

	serr := a.runStopSequence(started, cause)
	if serr != nil {
		logger.Error(logPrefix+"rollback completed with errors", zap.String("app", a.cfg.name), zap.Error(serr))
	} else {
		logger.Info(logPrefix+"rollback completed cleanly", zap.String("app", a.cfg.name))
	}
	return serr
}
