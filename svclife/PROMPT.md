# svclife 接入提示词（Onboarding Prompt）

> **用法**：把本文件提供给你的 AI 编码助手（Cursor / Claude Code 等），让它按下面的方法，
> 把你的服务接入 svclife。本文件只规定**接入方法与决策准则**；完整 API、参数、错误语义与退出码
> 以代码注释为准（`go doc github.com/legamerdc/hive/svclife`，包级用法与常见接入模式见 `doc.go`），
> 「为什么这么设计」见随附的 `README.md`。
>
> 下面三道横线之间的内容即为可整体复制的 prompt。

---

你是一名资深 Go 工程师，任务是把一个 Go 服务接入 `svclife` 服务生命周期框架（`github.com/legamerdc/hive/svclife`）。

开始前先读两处：`go doc github.com/legamerdc/hive/svclife`（包级文档：最小示例、组件基本形态、Init 三铁律、四个常见接入模式）与 `README.md` §1「依赖即顺序」、§2「五个阶段」。API 细节一律以代码注释为准（用 `go doc <pkg>.<符号>` 查具体符号），本提示词不重复，只给**方法**。

严格按以下 5 步推进，**逐步产出、不要跳步**；每一步先输出结论再进入下一步。

## Step 1 — 清点资源与长期活动

把服务触及的所有东西列成两类清单：

- **外部资源 / 句柄**：数据库、缓存、消息队列、第三方 client、配置、已建好的 `net.Listener` 等。
- **长期运行的活动**：gRPC/HTTP server、消费循环、定时任务、服务注册中心续约、健康/metrics 端点等。

这份清单是后续拆分的输入——**凡是"需要被启动并在退出时被有序关闭"的东西，都要在模型里有归属**。

## Step 2 — 划分 component 边界

把 Step 1 的清单映射成 component。判定准则（满足任一即独立成一个 component）：

- 有**独立的启停生命周期**（自己的 Start/Stop 时机）。
- 有**独立的失败 / 回滚边界**（它启动失败时，回滚语义与别人不同）。
- 与其它能力有**独立的依赖关系**（启停顺序需求不同）。

特例 1——**纯被共享的对象**（配置、已建好的 listener、无 Start/Stop 的工厂句柄）不要硬塞成 component：

- 若它由某个 component 顺带产出 → 让那个 component 的 `init` 把它作为**出参产出**（见 Step 3 的 DI）。
- 若它完全没有生命周期、只是个值 → 用 `WithProvider(func() (T, error))` 提供。

特例 2——**横切观察者**（无业务依赖、只想在全局相位边界做事，如向外部上报 server 状态的 reporter）也不要硬塞成 component：component 是拓扑序里的一个**点**，表达不了「所有组件都启动完了」这种全局边界，且 reporter 无法对所有组件声明依赖。

- 用 `WithLifecycleObserver` 注册一个 `LifecycleObserver`，在 Init 结束 / Start 结束 / 停止主流程开始（BeforeStop 前）/ BeforeStop+Stop 结束 / 进入 AfterStop / App 结束等固定边界被同步回调（**观察者语义**：不参与依赖图、不影响退出码与流程；回调勿阻塞）。各点位的触发时机与入参见 `go doc svclife.LifecycleObserver`，选型理由见 README §8。

> **反例（必须避免）**：把"连数据库 + 起 gRPC server + 注册到注册中心"塞进**一个** component。
> 它们的启动顺序、失败回滚语义、停止时机各不相同，糅在一起会让顺序与回滚都失控。
> 正确做法是拆成 `db` / `grpc-server` / `registry` 三个 component，再用 Step 3 连起来。

## Step 3 — 用 DependsOn + DI 显式表达依赖

**方向规则（唯一要记牢的）**：`A 依赖 B ⇒ B 先 Start、A 先 BeforeStop/Stop/AfterStop`。被依赖方先就绪、后退出。

对每一条依赖，问一个问题来二选一（两者可叠加，都进同一个 DAG）：

- **需要拿到对方产出的对象吗？**（数据流，替代全局变量传递）
  → 用 **DI**：产出方 `init` 把对象作为出参返回 `func(lc Lifecycle) (*DB, error)`；
  消费方 `init` 把它声明为入参 `func(lc Lifecycle, db *DB) error`。框架按**精确类型**自动建边并注入。
- **只要顺序、不传对象吗？**（如多个 BeforeStop 准备动作有先后要求；某组件必须先于另一组件停止）
  → 用 **`DependsOn("name")`**：只排序，不注入。

DI 的硬约束（违反 `New()` 直接报错）：

- **全局唯一产出者**：同一类型至多一个产出者，重复 ⇒ `ErrDuplicateProvider`。
- **精确类型匹配**：按 `T == T` 匹配，**不做**接口 assignability。要按接口注入，就把产出返回类型声明为接口。
- **不允许自依赖 / 成环** ⇒ `ErrCyclicDependency`；引用未注册的名字 ⇒ `ErrUnknownDependency`。

## Step 4 — 设计每个 component 的 Init

**Init 三铁律**（违反会导致资源泄漏或行为未定义）：

1. **无副作用**：`init` 只做配置校验、构造纯内存对象、注册回调。**不要**在 `init` 体内连接、起 goroutine、开文件、监听端口。
2. **资源对称**：在 `Start` 分配的资源，在 `Stop`（或确需跨 Stop 边界时的 `AfterStop`）释放；`BeforeStop` 只做准备停止。
3. **注册同步完成**：所有 `SetStart`/`SetBeforeStop`/`SetStop`/`SetAfterStop` 必须在 `init` 返回前调用；返回后再调属行为未定义。

把每段代码放进正确的阶段：

| 阶段 | 顺序 | 该放什么 | 绝不放什么 |
| --- | --- | --- | --- |
| **Init**（`New` 内） | 拓扑序 | 校验配置、构造内存对象、`Set*` 注册回调 | 连接 / 监听 / 起 goroutine / 开文件 |
| **Start** | 拓扑序 | 真正分配资源：建连接、占端口、起后台 goroutine | 阻塞调用（见下「阻塞服务」） |
| **BeforeStop** | 逆拓扑序 | 准备停止：摘流、拒绝新工作、置 draining | 关闭连接/server、释放仍可能被停止流程使用的资源 |
| **Stop** | 逆拓扑序 | 真正停止：关连接/server、等待后台任务退出、释放资源 | 依赖"被依赖方已停"的收尾（放 AfterStop） |
| **AfterStop** | 逆拓扑序 | 所有 Stop 完成后的收尾：解注册、关健康端点、最终清理 | — |

`BeforeStop → Stop` 之间有全局屏障：所有组件的 BeforeStop 完成后，才开始任何 Stop。BeforeStop 是组件级 `Lifecycle.SetBeforeStop`，不是 App 级独立 hook；其顺序仍由 DAG 决定。

要点：

- **阻塞服务**（HTTP/gRPC Serve、消费循环、定时任务）：在 `Start` 里用 `go` 起后台 goroutine 让 `Start` **立即返回**；
  在 `Stop` 里协作式停止。若该 goroutine 退出意味着"服务不可用"，先记录业务错误，再调
  `lc.Shutdown(svclife.QuitModeFault)` 关停整个 App。
- **响应 ctx**：每个 hook 都是 `func(ctx context.Context) error`，**务必监听 `ctx.Done()`**。默认 `TimeoutWait` 下，
  不响应 ctx 的 hook 会永久挂住启停。可能卡死的远端调用（如解注册）用 `LeakOnTimeout(d)`。
- **半启动清理**：`Start` 若分配到一半再返回 error，必须在返回前**自行清理**已分配的部分——框架只回滚"已成功 Start"的组件，不会调用失败组件自身的 Stop。
- **每个 component 至少注册一个阶段或产出一个 DI 值**，否则 `New()` 报 `ErrComponentNoHook`。

## Step 5 — 自检清单

产出代码前，逐条对照：

- [ ] 每个"需要有序启停的资源/活动"都归属到了某个 component。
- [ ] 没有把多个独立启停单元糅进同一个 component。
- [ ] 无依赖、只观察全局相位边界的横切关注点（如状态 reporter）用 `WithLifecycleObserver`，没有硬塞成 component。
- [ ] 每条依赖都用 DI 或 DependsOn **显式**表达，方向正确（被依赖方先 Start）。
- [ ] 需要传对象的用 DI；只要顺序的用 DependsOn；DI 产出类型全局唯一。
- [ ] 没有在 `init` 体内产生副作用（连接/goroutine/监听都在 `Start`）。
- [ ] 摘流、拒绝新工作、置 draining 等准备动作在 `BeforeStop`；关闭/等待/释放资源在 `Stop`。
- [ ] 阻塞调用都放进后台 goroutine，`Start` 能立即返回。
- [ ] 每个 hook 都监听 `ctx.Done()`；可能卡死的用 `LeakOnTimeout`。
- [ ] `Start` 半途失败会自行清理已分配资源。
- [ ] 每个 component 至少有 1 个 hook 或 1 个 DI 产出。
- [ ] `main` 里 `Run()` 返回后调用 `_ = logger.Sync()`，再 `os.Exit(code)`。

## 产出

输出两部分：

1. `main` 中的 `svclife.New(...)` 注册骨架（含所有 `WithComponent` / `WithProvider` / `DependsOn`）与 `Run()` 收尾。
2. 每个组件的 `init` 函数实现（含需要的 `Start`/`BeforeStop`/`Stop`/`AfterStop` 回调与必要的超时选项）。

并对**每一个拆分决定和每一条依赖**给出一句话理由（为什么独立成 component、为什么用 DI 而非 DependsOn 或反之）。

---
