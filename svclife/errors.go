package svclife

import (
	"errors"
	"fmt"
	"time"

	"go.uber.org/multierr"
)

// 哨兵错误：New / 校验阶段。用 errors.Is 比较。
var (
	// ErrInvalidState 表示当前状态不允许该操作（如在 running 之外进入停止流程）。
	ErrInvalidState = errors.New("svclife: invalid state for this operation")
	// ErrAlreadyStopped 表示 App 已进入 stopped 终态，不可再启停。
	ErrAlreadyStopped = errors.New("svclife: app already stopped")
	// ErrEmptyComponentName 表示组件 name 为空。
	ErrEmptyComponentName = errors.New("svclife: component name must not be empty")
	// ErrDuplicateComponent 表示组件 name 重复。
	ErrDuplicateComponent = errors.New("svclife: duplicate component name")
	// ErrComponentNoHook 表示组件 init 未注册任何生命周期回调（且无 DI 产物）。
	ErrComponentNoHook = errors.New("svclife: component registered no lifecycle hook")
	// ErrDuplicateHook 表示同一阶段被 Set* 注册了多次。
	ErrDuplicateHook = errors.New("svclife: lifecycle hook set more than once")
	// ErrUnknownDependency 表示 DependsOn 引用了未注册的组件名。
	ErrUnknownDependency = errors.New("svclife: depends on unknown component")
	// ErrCyclicDependency 表示依赖图存在环（含 DI 推导边、DependsOn 边、以及自依赖形成的自环）。
	ErrCyclicDependency = errors.New("svclife: cyclic dependency")
	// ErrUnsupportedInitSignature 表示 WithComponent 的 init 构造函数签名不被支持：
	// 形态须为 func(Lifecycle, dep...) (out..., error?)——首参必须是 svclife.Lifecycle，
	// 槽 1+ 为 DI 依赖（不得再出现 Lifecycle、不得重复同类型）；出参为 0..n 产出 + 末位可选 error
	// （非末位出参不得实现 error 或为 Lifecycle、产出类型不得重复）；不接受 variadic / 非函数 / nil 函数值。
	ErrUnsupportedInitSignature = errors.New("svclife: unsupported init signature")
	// ErrDuplicateProvider 表示同一类型被多个产出者（component 出参 / WithProvider 函数返回类型）覆盖。
	// 全局唯一产出者约束：任一类型至多一个产出者，重复即报错（不区分是否被消费）。
	ErrDuplicateProvider = errors.New("svclife: type produced by multiple providers")
	// ErrUnsatisfiedDependency 表示某 component 的 DI 依赖入参类型在容器中无产出者（类型可满足性校验）。
	ErrUnsatisfiedDependency = errors.New("svclife: dependency type has no provider")
	// ErrInvalidProvider 表示 WithProvider 实参非法：形态须为 func() (out..., error?)——
	// 非函数 / 入参≠0 / 无非 error 产出 / nil 函数值 / 产出含保留类型（Lifecycle、非末位 error）/ 产出类型重复。
	ErrInvalidProvider = errors.New("svclife: invalid provider")
)

// errShutdownDuringStart 仅内部使用：启动期间隙/末刻观察到 quit/fault/signal 导致启动失败的 cause。
var errShutdownDuringStart = errors.New("svclife: shutdown requested during start")

// ExitCode 是进程退出码的类型（底层 int），完全由框架按「生命周期结果」预定义，用户不可自由传入。
// 用独立类型而非裸 int，避免与其它整型误比较/误用；Run() 在边界处转回 int 以喂 os.Exit。
// 编号无语义（按阶段/职责分组）：
//   - 0           ：干净退出（含 signal / quit / maintain）
//   - 1 / 2 / 3   ：启动阶段失败（普通 error / panic / 超时）
//   - 4 / 5 / 6   ：停止阶段失败（普通 error / panic / 超时）
//   - 7           ：Start 成功且最终有效 QuitMode 为 fault
//
// 一次运行可能同时满足多个条件，落定优先级为：
// 启动失败（1/2/3）> fault（7）> 停止失败（4/5/6）> 成功（0）。
// 被更高优先级盖住的错误不会丢失，仍保留在 ExitReason.Err 中。
type ExitCode int

const (
	// ExitSuccess 干净退出：Start+Stop 生命周期成功走完，且最终有效 QuitMode 不是 fault。
	ExitSuccess ExitCode = 0
	// ExitStartFail 启动失败（普通）：启动 hook 返回 error / 启动期收到 quit/fault/signal /
	// parentCtx 取消，触发已启动组件回滚。
	ExitStartFail ExitCode = 1
	// ExitStartPanic 启动失败：启动 hook panic，触发回滚。
	ExitStartPanic ExitCode = 2
	// ExitStartTimeout 启动失败：启动超时（per-hook 超时或 App 级 StartTimeout 到期），触发回滚。
	ExitStartTimeout ExitCode = 3
	// ExitStopFail BeforeStop/Stop/AfterStop 有 hook 返回 error（含 per-hook 超时；best-effort 续跑后聚合）。
	ExitStopFail ExitCode = 4
	// ExitStopPanic BeforeStop/Stop/AfterStop 有 hook panic（best-effort 续跑后聚合）。
	ExitStopPanic ExitCode = 5
	// ExitStopTimeout BeforeStop、Stop 或 AfterStop 阶段整体超时，后续同阶段 hook 被跳过。
	ExitStopTimeout ExitCode = 6
	// ExitRuntimeError 表示 Start 成功且最终有效 QuitMode 为 fault。该码优先于 ExitStopXXX；
	// 停止阶段错误仍保留在 ExitReason.Err。
	ExitRuntimeError ExitCode = 7
)

// String 返回退出码的可读名（便于日志/打印），未知值回退为 exit(N)。
func (c ExitCode) String() string {
	switch c {
	case ExitSuccess:
		return "success"
	case ExitStartFail:
		return "start_fail"
	case ExitStartPanic:
		return "start_panic"
	case ExitStartTimeout:
		return "start_timeout"
	case ExitStopFail:
		return "stop_fail"
	case ExitStopPanic:
		return "stop_panic"
	case ExitStopTimeout:
		return "stop_timeout"
	case ExitRuntimeError:
		return "runtime_error"
	default:
		return fmt.Sprintf("exit(%d)", int(c))
	}
}

// InitError 表示某组件的 init 构造函数返回 error 或 panic（New 阶段）。
type InitError struct {
	// Component 是失败者的诊断标识：WithComponent 为其 name；WithProvider 的取值函数为
	// "provider#<regIndex>"（provider 无 name）。
	Component string
	Cause     error // 用户 error 或 *PanicError
}

func (e *InitError) Error() string {
	return fmt.Sprintf("svclife: init of component %q failed: %v", e.Component, e.Cause)
}

func (e *InitError) Unwrap() error { return e.Cause }

// PhaseError 是任何运行期 phase（Start/BeforeStop/Stop/AfterStop）失败的统一外包装。
type PhaseError struct {
	Component string
	Phase     Phase
	Runtime   time.Duration
	Cause     error // *PanicError / *TimeoutError / *CanceledError / 用户 error
}

func (e *PhaseError) Error() string {
	if e.Component == "" {
		return fmt.Sprintf("svclife: phase %q failed: %v", e.Phase, e.Cause)
	}
	return fmt.Sprintf("svclife: phase %q of component %q failed after %s: %v",
		e.Phase, e.Component, e.Runtime, e.Cause)
}

func (e *PhaseError) Unwrap() error { return e.Cause }

// PanicError 表示一次 panic（Init/Start/BeforeStop/Stop/AfterStop 通用）。
type PanicError struct {
	// Component 为 component name，或 WithProvider 取值函数的 "provider#<regIndex>"（PhaseInit 下）。
	Component string
	Phase     Phase
	Value     any
	Stack     []byte
}

func (e *PanicError) Error() string {
	return fmt.Sprintf("svclife: panic in %q phase of component %q: %v", e.Phase, e.Component, e.Value)
}

// TimeoutError 表示 hook 自身 timeout（仅 per-hook timeout 触发）。
type TimeoutError struct{ Cause error }

func (e *TimeoutError) Error() string { return fmt.Sprintf("svclife: hook timed out: %v", e.Cause) }

func (e *TimeoutError) Unwrap() error { return e.Cause }

// CanceledError 表示父 ctx 取消（App 级 timeout / 启动期信号 / 用户 ctx；不再细分 Source）。
type CanceledError struct{ Cause error }

func (e *CanceledError) Error() string { return fmt.Sprintf("svclife: canceled: %v", e.Cause) }

func (e *CanceledError) Unwrap() error { return e.Cause }

// StartError 表示 Start 整体失败。
type StartError struct {
	Cause       error // 首个失败原因（通常 *PhaseError，或 ErrInvalidState 等顶层错误）
	RollbackErr error // 回滚阶段的 *StopError，可能为 nil
}

func (e *StartError) Error() string {
	if e.RollbackErr == nil {
		return fmt.Sprintf("svclife: start failed: %v", e.Cause)
	}
	return fmt.Sprintf("svclife: start failed: %v\n  rolled back with errors: %v", e.Cause, e.RollbackErr)
}

// Unwrap 返回 [Cause, RollbackErr]（已滤 nil），便于 errors.Is/As 同时穿两条链。
func (e *StartError) Unwrap() []error {
	return nonNilErrors(e.Cause, e.RollbackErr)
}

// StopError 是 BeforeStop/Stop/AfterStop（或回滚）阶段的聚合错误。
type StopError struct {
	Errs     []error // 各组件 BeforeStop/Stop/AfterStop 的非跳过错误
	Skipped  int     // 因预算耗尽被 short-circuit 跳过的 phase 次数
	TimedOut bool    // 是否发生过 App 级 BeforeStop/Stop/AfterStop 阶段超时
	Cause    error   // 通常 context.Cause(ctx)（超时时）
}

func (e *StopError) Error() string {
	combined := multierr.Combine(e.Errs...)
	switch {
	case combined != nil && e.Skipped > 0:
		return fmt.Sprintf("svclife: stop failed (%d skipped, timed_out=%v): %v",
			e.Skipped, e.TimedOut, combined)
	case combined != nil:
		return fmt.Sprintf("svclife: stop failed (timed_out=%v): %v", e.TimedOut, combined)
	case e.Skipped > 0:
		return fmt.Sprintf("svclife: stop incomplete: %d phase(s) skipped (timed_out=%v): %v",
			e.Skipped, e.TimedOut, e.Cause)
	default:
		return fmt.Sprintf("svclife: stop timed out: %v", e.Cause)
	}
}

// Unwrap 返回各组件错误（附带 Cause），便于 errors.Is/As 穿透。
func (e *StopError) Unwrap() []error {
	errs := make([]error, 0, len(e.Errs)+1)
	errs = append(errs, e.Errs...)
	if e.Cause != nil {
		errs = append(errs, e.Cause)
	}
	return errs
}

// nonNilErrors 过滤掉 nil，返回非空错误切片（可能为空）。
func nonNilErrors(errs ...error) []error {
	out := make([]error, 0, len(errs))
	for _, err := range errs {
		if err != nil {
			out = append(out, err)
		}
	}
	return out
}
