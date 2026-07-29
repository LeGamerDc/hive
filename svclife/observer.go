package svclife

import (
	"context"
	"runtime/debug"
)

// LifecycleObserver 是 App 级「生命周期边界观察者」：在框架固定的相位边界点位上被同步回调，
// 用于实现无法用依赖表达的横切观察者——典型如向外部接口上报 server 状态的 reporter。
//
// 它与 Component 的本质区别是「观察者 vs 参与者」：
//   - 不参与依赖图（DAG）、不产出/消费 DI、不计入 started；
//   - 不能改变退出码、不能中止 Start、不能改变 QuitMode 或停止流程；
//   - 回调 panic 一律被框架 recover + 记日志后继续，绝不影响生命周期结果。
//
// 因此选型准则为「有真实依赖 → 用 Component；无依赖、只观察全局边界 → 用 LifecycleObserver」。
//
// 并发模型：所有回调都在框架的控制 goroutine 上「同步串行」执行（OnInitDone 在 New() 的
// goroutine 内，其余在 Run() 的控制 goroutine 内；两者不并发，但可能是不同 goroutine，
// 因此有状态 observer 需自行保证状态在不同 goroutine 间可见）。
//
// 阻塞约定（非强制）：框架「不对回调设置超时」。请勿在回调里长时间阻塞，否则会同步拖住对应
// 相位（例如在 OnStopBegin 里做无界网络上报会拖住整个停止流程）。回调收到的 ctx 当前为
// context.Background()（无 deadline），仅供透传给下游调用。
//
// 任一字段为 nil 即表示该点位无操作。
type LifecycleObserver struct {
	// OnInitDone 在 New() 即将返回时调用（构造阶段结束），无论成功或失败都触发一次。
	// err == nil 表示构造成功、App 将进入运行期；err != nil 表示构造失败（结构性校验失败 /
	// 某组件 init 返回 error 或 panic），New() 将返回该 err，后续 Start/BeforeStop/Stop/AfterStop/
	// OnAppDone 都不会发生——此时 OnInitDone(err) 是唯一的终态通知。
	OnInitDone func(ctx context.Context, err error)

	// OnStartDone 在 Start 相位结束时调用。
	// err == nil 表示全部组件已启动、App 已进入 running（在提交 running 之后才回调）；
	// err != nil 表示启动失败，框架随后会对已启动组件逆序回滚
	// （BeforeStop + Stop + AfterStop）。
	OnStartDone func(ctx context.Context, err error)

	// OnStopBegin 在进入停止主流程（BeforeStop 相位）之前调用（正常停止与启动失败回滚都会触发）。
	// mode 是此刻的 QuitMode 快照：正常停止为 maintain/quit/fault；启动失败回滚时可能为
	// QuitModeUnset（框架不会把它伪造成 quit）。cause == nil 表示正常停止；cause != nil 表示
	// 这是启动失败回滚，其值为启动失败原因。
	OnStopBegin func(ctx context.Context, mode QuitMode, cause error)

	// OnStopDone 在 BeforeStop 与 Stop 相位结束后、等待 exit 闸门之前调用。err 为这两个相位的
	// 聚合错误（*StopError，可为 nil，不含 AfterStop）。注意 maintain 模式下，OnStopDone 与
	// OnAfterStopBegin 之间可能隔着很长的 exit 等待（默认 MaintainTimeout 90 分钟）。
	OnStopDone func(ctx context.Context, err error)

	// OnAfterStopBegin 在 exit 闸门打开后、进入 AfterStop 相位之前调用（maintain 等待已结束）。
	OnAfterStopBegin func(ctx context.Context)

	// OnAppDone 在 App 落定 ExitReason 并进入 stopped 终态后调用（terminal 通知）。
	// 它覆盖「New() 成功后」的所有运行期终态（含启动失败回滚）；New() 失败（无 App）的终态由
	// OnInitDone(err) 表达。注意：Stopped() 关闭不保证 OnAppDone 已上报完成。
	OnAppDone func(ctx context.Context, reason ExitReason)
}

// observe 点位标识，仅用于诊断日志。
const (
	observeInitDone       = "init_done"
	observeStartDone      = "start_done"
	observeStopBegin      = "stop_begin"
	observeStopDone       = "stop_done"
	observeAfterStopBegin = "after_stop_begin"
	observeAppDone        = "app_done"
)

// WithLifecycleObserver 注册 App 级生命周期边界观察者。多次调用「后者覆盖前者」（last-wins）：
// observer 是单一可选配置，不存在「同点位多个回调」的排序问题。
func WithLifecycleObserver(obs LifecycleObserver) Option {
	return optionFunc(func(c *config) { c.observer = obs })
}

// observe 同步执行单个 observer 回调，recover 其 panic（记日志后继续），保证 observer 绝不
// 破坏生命周期。回调统一收到 context.Background()。
func (a *App) observe(point string, call func(context.Context)) {
	defer func() {
		if r := recover(); r != nil {
			logObserverPanicked(a.cfg.name, point, r, debug.Stack())
		}
	}()
	call(context.Background())
}

func (a *App) fireInitDone(err error) {
	if fn := a.cfg.observer.OnInitDone; fn != nil {
		a.observe(observeInitDone, func(ctx context.Context) { fn(ctx, err) })
	}
}

func (a *App) fireStartDone(err error) {
	if fn := a.cfg.observer.OnStartDone; fn != nil {
		a.observe(observeStartDone, func(ctx context.Context) { fn(ctx, err) })
	}
}

func (a *App) fireStopBegin(mode QuitMode, cause error) {
	if fn := a.cfg.observer.OnStopBegin; fn != nil {
		a.observe(observeStopBegin, func(ctx context.Context) { fn(ctx, mode, cause) })
	}
}

// fireStopDone 传出 BeforeStop + Stop 相位聚合错误；nil *StopError 须以 nil error 传出，
// 避免 typed-nil 陷阱。
func (a *App) fireStopDone(se *StopError) {
	fn := a.cfg.observer.OnStopDone
	if fn == nil {
		return
	}
	var err error
	if se != nil {
		err = se
	}
	a.observe(observeStopDone, func(ctx context.Context) { fn(ctx, err) })
}

func (a *App) fireAfterStopBegin() {
	if fn := a.cfg.observer.OnAfterStopBegin; fn != nil {
		a.observe(observeAfterStopBegin, func(ctx context.Context) { fn(ctx) })
	}
}

func (a *App) fireAppDone(reason ExitReason) {
	if fn := a.cfg.observer.OnAppDone; fn != nil {
		a.observe(observeAppDone, func(ctx context.Context) { fn(ctx, reason) })
	}
}
