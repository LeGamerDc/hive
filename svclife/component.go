package svclife

import (
	"context"
	"fmt"
	"reflect"
	"time"
)

// Phase 是生命周期阶段标识，导出以便用户在错误处理中比较（如 PhaseError.Phase）。
type Phase int

const (
	// PhaseInit 仅用于 New 阶段标注 init panic 的错误（非运行期阶段）。
	PhaseInit Phase = 1
	// PhaseStart 启动阶段（拓扑序）。
	PhaseStart Phase = 2
	// PhaseBeforeStop 所有 Stop 开始前的准备阶段（逆拓扑序）。
	PhaseBeforeStop Phase = 3
	// PhaseStop 停止阶段（逆拓扑序）。
	PhaseStop Phase = 4
	// PhaseAfterStop 所有 Stop 完成后的清理阶段（逆拓扑序）。
	PhaseAfterStop Phase = 5
)

// String 返回阶段的日志字段表示（init / start / before_stop / stop / after_stop）。
func (p Phase) String() string {
	switch p {
	case PhaseInit:
		return "init"
	case PhaseStart:
		return "start"
	case PhaseBeforeStop:
		return "before_stop"
	case PhaseStop:
		return "stop"
	case PhaseAfterStop:
		return "after_stop"
	default:
		return fmt.Sprintf("phase(%d)", int(p))
	}
}

// Lifecycle 由框架注入给每个组件的 init 构造函数，作用域为「当前组件」。
// Set* 仅在 init 执行期间「同步」调用有效；init 返回后（如在 init 内起 goroutine、init 返回后再调）
// 调用 Set* 属用户错误、行为未定义（框架不再忽略/告警，也不再防御）。
type Lifecycle interface {
	// SetStart 注册本组件的 Start 回调。opts 可选，见 HookOption（WithHookTimeout / WithTimeoutPolicy /
	// LeakOnTimeout）。不传 opts 时：无 per-hook 超时（仍受 App 级 StartTimeout 约束）、TimeoutWait 策略。
	// 重复调用记 ErrDuplicateHook。
	SetStart(fn func(context.Context) error, opts ...HookOption)
	// SetBeforeStop 注册本组件的 BeforeStop 回调（语义同上，受 WithBeforeStopTimeout 约束）。
	SetBeforeStop(fn func(context.Context) error, opts ...HookOption)
	// SetStop 注册本组件的 Stop 回调（语义同上，受 WithStopTimeout 约束）。
	SetStop(fn func(context.Context) error, opts ...HookOption)
	// SetAfterStop 注册本组件的 AfterStop 回调（语义同上，受 WithAfterStopTimeout 约束）。
	SetAfterStop(fn func(context.Context) error, opts ...HookOption)
	// Shutdown 非阻塞、并发安全。请求只会按 unset < maintain < quit < fault 升级。
	Shutdown(mode QuitMode)
	// QuitMode 返回调用时刻的有效业务退出模式快照。
	QuitMode() QuitMode
}

// TimeoutPolicy 决定一个 hook **超时**（其 ctx 到期）时框架的动作。
//
// 超时层级：hook 拿到的 ctx 的 deadline = min(App 级剩余预算, per-hook timeout)——
// 这是 context.WithTimeout 天然「取最近者」的结果。App 级超时**没有独立的抢占/放弃能力**：
// 它只贡献 deadline 值（合并进 hook ctx）+ 在 hook 之间做 wait 式的 skip 检查。合并之后，
// **「是否放弃」的唯一事实来源就是这里的 TimeoutPolicy**——无论最近的 deadline 来自 App 级还是 per-hook。
type TimeoutPolicy int

const (
	// TimeoutWait（默认）：框架同步等待 hook 返回，超时只是 ctx 信号（协作式）。well-behaved
	// hook 应在 ctx 取消时尽快返回；不响应 ctx 的 hook 会**永久挂住**对应 phase。保持强屏障、
	// 无 goroutine 泄漏。
	TimeoutWait TimeoutPolicy = iota
	// TimeoutLeak：hook 跑在独立 goroutine；其 ctx 到期且尚未返回时，框架**放弃等待、泄漏该
	// goroutine**、按超时归因，流程继续往前走。换取「超时可强制执行 / 流程一定能推进」，代价是
	// goroutine 泄漏 + **对该 hook 降级为弱屏障**（被放弃的 hook 可能与后续阶段并发）。
	// 注意：若该 hook 既无 per-hook timeout、其 ctx 也无任何 deadline，则 ctx 永不到期，
	// TimeoutLeak 退化为 TimeoutWait。
	TimeoutLeak
)

// String 返回策略的日志/可读名（wait / leak）。
func (p TimeoutPolicy) String() string {
	switch p {
	case TimeoutWait:
		return "wait"
	case TimeoutLeak:
		return "leak"
	default:
		return fmt.Sprintf("policy(%d)", int(p))
	}
}

// HookOption 配置单个 hook（per-hook 超时 / 超时策略）。所有 With* / LeakOnTimeout 返回 HookOption。
type HookOption interface{ applyHook(*hook) }

// hookOptionFunc 适配普通函数为 HookOption。
type hookOptionFunc func(*hook)

func (f hookOptionFunc) applyHook(h *hook) { f(h) }

// WithHookTimeout 设置该 hook 的 per-hook 超时（叠加在 App 级超时之上，取最近者）。
// <=0 视为不设 per-hook 超时（仍受 App 级超时约束）。
func WithHookTimeout(d time.Duration) HookOption {
	return hookOptionFunc(func(h *hook) {
		if d > 0 {
			h.timeout = d
		}
	})
}

// WithTimeoutPolicy 设置该 hook 超时（其 ctx 到期）时的行为，默认 TimeoutWait。见 TimeoutPolicy。
func WithTimeoutPolicy(p TimeoutPolicy) HookOption {
	return hookOptionFunc(func(h *hook) { h.onTimeout = p })
}

// LeakOnTimeout 便利构造：等价于 WithHookTimeout(d) + WithTimeoutPolicy(TimeoutLeak)。
// 适用于「宁可泄漏一个卡住的 hook，也要保证对应 phase 流程按时推进」的组件。
func LeakOnTimeout(d time.Duration) HookOption {
	return hookOptionFunc(func(h *hook) {
		if d > 0 {
			h.timeout = d
		}
		h.onTimeout = TimeoutLeak
	})
}

// hook 是一个已注册的阶段回调 + 其 per-hook 超时 + 超时策略。
type hook struct {
	fn        func(context.Context) error
	timeout   time.Duration // 0 表示不在 hook 级加超时
	onTimeout TimeoutPolicy // 零值 TimeoutWait
}

// componentHooks 是一个组件在 init 期间注册的运行期回调集合。
type componentHooks struct {
	start      *hook
	beforeStop *hook
	stop       *hook
	afterStop  *hook
}

func (h componentHooks) empty() bool {
	return h.start == nil && h.beforeStop == nil && h.stop == nil && h.afterStop == nil
}

// node 是依赖图中的一个组件节点（仅 kindComponent 才构造 node；provider 不进图）。
type node struct {
	*registration
	hooks   componentHooks
	inputs  []reflect.Type // DI 依赖入参类型（不含 Lifecycle），按入参顺序
	outputs []reflect.Type // DI 产出出参类型（不含末位 error）
}

// provider 是一次 WithProvider 取值函数的签名分析结果（不进图、无生命周期）。
type provider struct {
	*registration
	outputs []reflect.Type // 取值函数的非 error 返回类型集
}

// lifecycleHandle 是 Lifecycle 接口的具体实现，per-component 作用域。
// Set* 仅在 init 执行期间「同步」收集回调；init 全程跑在 New() 单 goroutine 内串行执行，
// 既无并发写者，故无需加锁，也不再维护 frozen。init 返回后调用 Set* 行为未定义。
type lifecycleHandle struct {
	app        *App
	component  string
	start      *hook
	beforeStop *hook
	stop       *hook
	afterStop  *hook
	setErr     error // 注册阶段的首个错误（重复 Set 等），由 freeze() 返回（带 component）
}

func newLifecycleHandle(a *App, name string) *lifecycleHandle {
	return &lifecycleHandle{app: a, component: name}
}

func (l *lifecycleHandle) set(slot **hook, fn func(context.Context) error, opts []HookOption, phase Phase) {
	if *slot != nil {
		// 同一阶段重复注册：记首个错误，由 freeze() 返回。
		if l.setErr == nil {
			l.setErr = fmt.Errorf("%w: component %q phase %q", ErrDuplicateHook, l.component, phase)
		}
		return
	}
	h := &hook{fn: fn}
	for _, opt := range opts {
		opt.applyHook(h)
	}
	*slot = h
}

func (l *lifecycleHandle) SetStart(fn func(context.Context) error, opts ...HookOption) {
	l.set(&l.start, fn, opts, PhaseStart)
}

func (l *lifecycleHandle) SetBeforeStop(fn func(context.Context) error, opts ...HookOption) {
	l.set(&l.beforeStop, fn, opts, PhaseBeforeStop)
}

func (l *lifecycleHandle) SetStop(fn func(context.Context) error, opts ...HookOption) {
	l.set(&l.stop, fn, opts, PhaseStop)
}

func (l *lifecycleHandle) SetAfterStop(fn func(context.Context) error, opts ...HookOption) {
	l.set(&l.afterStop, fn, opts, PhaseAfterStop)
}

func (l *lifecycleHandle) Shutdown(mode QuitMode) { l.app.Shutdown(mode) }

func (l *lifecycleHandle) QuitMode() QuitMode { return l.app.shutdown.mode() }

// freeze 在 init 返回后调用：校验注册错误并收集 hooks。单 goroutine 串行，无需加锁；
// 保留此方法以维持 New 的调用形态。
func (l *lifecycleHandle) freeze() (componentHooks, error) {
	if l.setErr != nil {
		return componentHooks{}, l.setErr
	}
	return componentHooks{
		start:      l.start,
		beforeStop: l.beforeStop,
		stop:       l.stop,
		afterStop:  l.afterStop,
	}, nil
}
