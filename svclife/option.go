package svclife

import (
	"fmt"
	"time"
)

// 默认 App 级超时。
const (
	defaultStartTimeout      = 30 * time.Second
	defaultBeforeStopTimeout = 15 * time.Second
	defaultStopTimeout       = 15 * time.Second
	defaultAfterStopTimeout  = 15 * time.Second
	defaultMaintainTimeout   = 90 * time.Minute
	defaultAppName           = "svclife"
)

// Option 配置 App。所有 With* 返回 Option。
type Option interface{ apply(*config) }

// ComponentOption 配置单个组件。
type ComponentOption interface{ applyComponent(*registration) }

// config 是 App 的内部配置（由 Option 填充）。
type config struct {
	name              string
	startTimeout      time.Duration
	beforeStopTimeout time.Duration
	stopTimeout       time.Duration
	afterStopTimeout  time.Duration
	maintainTimeout   time.Duration
	registrations     []*registration   // 按 WithComponent 出现顺序排列
	observer          LifecycleObserver // App 级生命周期边界观察者；last-wins，零值即各点位无操作
}

func newDefaultConfig() *config {
	return &config{
		name:              defaultAppName,
		startTimeout:      defaultStartTimeout,
		beforeStopTimeout: defaultBeforeStopTimeout,
		stopTimeout:       defaultStopTimeout,
		afterStopTimeout:  defaultAfterStopTimeout,
		maintainTimeout:   defaultMaintainTimeout,
	}
}

// registrationKind 区分注册种类：component（参与生命周期的图节点）/ provider（构造期取值，不入图）。
// kind 必须在注册期就定（落在 registration，而非 node）：节点级校验在造 node 之前先按 kind 分支，
// 否则 provider 会被当成「空 name component」误拒。
type registrationKind uint8

const (
	kindComponent registrationKind = iota // WithComponent：图节点，参与拓扑/注入/eager 构造/生命周期
	kindProvider                          // WithProvider：0 入参取值函数，构造前调用一次预置产出值，不入图
)

// registration 是一次 WithComponent / WithProvider 注册产生的原始数据。
type registration struct {
	name      string // component 名；provider 为空
	init      any    // kindComponent: func(Lifecycle, dep...)(out..., error?)；kindProvider: func()(out..., error?)
	dependsOn []string
	regIndex  int              // 统一注册序号（component 与 provider 共享计数器），用于 Kahn 同层 tie-break
	kind      registrationKind // 注册期由 WithComponent / WithProvider 写入
	id        string           // 诊断标识：component=name；provider="provider#<regIndex>"
}

// optionFunc 适配普通函数为 Option。
type optionFunc func(*config)

func (f optionFunc) apply(c *config) { f(c) }

// WithStartTimeout 设置 App 级启动总超时（覆盖整个 Start 阶段）。默认 30s。<=0 表示无超时。
func WithStartTimeout(d time.Duration) Option {
	return optionFunc(func(c *config) { c.startTimeout = d })
}

// WithBeforeStopTimeout 设置 BeforeStop 阶段的执行总预算。默认 15s。<=0 表示无超时。
func WithBeforeStopTimeout(d time.Duration) Option {
	return optionFunc(func(c *config) { c.beforeStopTimeout = d })
}

// WithStopTimeout 设置 Stop 阶段的执行总预算。默认 15s。<=0 表示无超时。
func WithStopTimeout(d time.Duration) Option {
	return optionFunc(func(c *config) { c.stopTimeout = d })
}

// WithAfterStopTimeout 设置 AfterStop 阶段的执行总预算。默认 15s。<=0 表示无超时。
func WithAfterStopTimeout(d time.Duration) Option {
	return optionFunc(func(c *config) { c.afterStopTimeout = d })
}

// WithMaintainTimeout 设置 maintain 在 Stop 完成后等待 exit 请求的最长时间。
// 超时后框架自动放行 AfterStop，保持 QuitModeMaintain，并按正常停止结果退出。
// 默认 90 分钟。<=0 表示无限等待。
func WithMaintainTimeout(d time.Duration) Option {
	return optionFunc(func(c *config) { c.maintainTimeout = d })
}

// WithName 设置 App 名称，仅用于日志的 "app" 字段。默认 "svclife"。
func WithName(name string) Option {
	return optionFunc(func(c *config) { c.name = name })
}

// WithComponent 注册一个组件。
//
//   - name : 全局唯一标识，用作 DAG 节点 key 与日志字段。必填、非空、不重复。
//   - init : 组件的构造函数，由框架在 New() 内按拓扑序反射调用一次。约定签名为
//     func(Lifecycle, dep...) (out..., error?)：
//   - 槽 0 必须是 svclife.Lifecycle（用于注册回调）；槽 1+ 为 DI 依赖入参（任意具体/接口/指针类型，
//     按类型从产出者注入；不得再出现 Lifecycle、不得重复同类型）。
//   - 出参为 0..n 个 DI 产出 + 末位可选 error；非末位出参不得实现 error 或为 Lifecycle、产出类型不得重复。
//     按精确类型匹配登记/解析（不做接口 assignability）；任何实现 error 的类型均不可作为产出。
//   - 合法性：「≥1 hook 或 ≥1 DI 产出」即合法；既无 hook 又无产出 ⇒ ErrComponentNoHook。
//     纯产出者（有产出、无 hook）合法，作为生命周期的「无操作过客」留在拓扑序中。
//   - init 返回非 nil error 或 panic ⇒ New() 失败（无回滚）。
//     Init 严格无副作用是本库与用户的协议：产出应是配置/纯内存对象/工厂，资源分配放 Start、释放放 Stop。
//   - opts : 组件级选项，目前仅 DependsOn。
//
// DI 的两条使用约束：
//   - 全局唯一产出者：同一类型至多一个产出者（component 出参或 provider 返回），即使无人消费，
//     重复 ⇒ ErrDuplicateProvider；依赖入参类型无产出者 ⇒ ErrUnsatisfiedDependency。
//   - 产出值是 singleton 且按引用共享：所有消费者拿到同一产物，map/slice/pointer/chan 共享底层
//     数据，并发读写安全由用户负责。
func WithComponent(name string, init any, opts ...ComponentOption) Option {
	return optionFunc(func(c *config) {
		reg := &registration{name: name, init: init, kind: kindComponent}
		for _, opt := range opts {
			opt.applyComponent(reg)
		}
		reg.regIndex = len(c.registrations)
		reg.id = name
		c.registrations = append(c.registrations, reg)
	})
}

// WithProvider 注册一个或多个「取值函数」，为 DI 提供产出值（替代全局变量传递）。
//
// 每个实参 ctor 是一个 0 入参取值函数 func() (out_1, ..., out_n, error?)：返回值约定与 WithComponent
// 完全一致（0..n 产出 + 末位可选 error），仅去掉 (Lifecycle, 依赖...) 入参。框架在 New() 构造前按
// regIndex 序逐个调用一次（先于所有 component），按各返回类型（非 error）登记产出值；返回非 nil error
// 或 panic ⇒ New() 失败。
//
//   - 至少产出 1 个非 error 值；0 入参（无法消费依赖）；产出不得含保留类型（Lifecycle、非末位 error）、
//     不得重复同类型；非函数 / nil 函数值 / 入参≠0 ⇒ ErrInvalidProvider。
//   - 用函数而非裸值：值装箱进 any 会丢失接口静态类型；函数签名能保留声明类型（func() net.Listener
//     登记在 net.Listener 下）。需要按接口注入时把返回类型声明为接口即可。
//   - provider 不参与生命周期：不进拓扑序、不计入 started、Start/BeforeStop/Stop/AfterStop
//     对它无任何动作。
//     它应是「可失败的纯取值」——不分配需回收的资源（New 失败无回滚，会泄漏）。
func WithProvider(ctors ...any) Option {
	return optionFunc(func(c *config) {
		for _, ctor := range ctors {
			reg := &registration{init: ctor, kind: kindProvider}
			reg.regIndex = len(c.registrations)
			reg.id = fmt.Sprintf("provider#%d", reg.regIndex)
			c.registrations = append(c.registrations, reg)
		}
	})
}

// dependsOnOption 实现 DependsOn。
type dependsOnOption []string

func (d dependsOnOption) applyComponent(r *registration) {
	r.dependsOn = append(r.dependsOn, d...)
}

// DependsOn 显式声明本组件依赖哪些其它组件的 Name。它只排序、不注入实参；需要拿到对方产出的对象
// 时改用 DI（把产出声明为 init 的入参，见 WithComponent）。两种边合并进同一张 DAG，排序时无差异。
//
// 语义：若 A.DependsOn 含 B，则 B 先于 A Init/Start；A 先于 B BeforeStop/Stop/AfterStop。
// 出现未注册的 Name，New() 返回 ErrUnknownDependency；成环返回 ErrCyclicDependency。
// 相互之间没有依赖关系的组件，按 WithComponent 的书写顺序决定相对次序。
func DependsOn(names ...string) ComponentOption {
	return dependsOnOption(names)
}
