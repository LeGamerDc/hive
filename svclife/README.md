# svclife 设计

`svclife` 是服务启停生命周期管理框架：把进程拆成若干 **Component**，声明它们之间的依赖，
框架按依赖的拓扑序编排启动与停止，并统一处理超时、回滚、信号与退出码。它**不关心组件在做什么**，
只回答两个问题——谁先谁后、失败了怎么退回去。

本文说明**为什么这么设计**，API 语义见代码注释（`go doc github.com/legamerdc/hive/svclife`）。

---

## 1. 依赖即顺序

整个框架建立在一条规则上：

> **若 A 依赖 B，则 B 先于 A 启动，A 先于 B 停止。**

它保证一个不变量：**使用方存活期间，被依赖方始终可用**。被依赖方先就绪、后退出，
使用方永远看不到「依赖已经没了但自己还在跑」的窗口。

三条推论决定了后面所有设计：

**推论 1：停止顺序不是独立的配置项，而是启动顺序的镜像。** 框架只有一张 DAG，
Start 走拓扑序，三个停止相位一律走逆拓扑序。用户不能、也不需要单独声明停止顺序——
能声明就意味着能声明出一个与启动顺序不对称的序，那个不变量当场就破了。

**推论 2：顺序必须能被单独声明。** 有些依赖只要顺序、不传对象（「naming 必须先于 grpc-server 停」），
所以 `DependsOn` 与 DI 是两种建边方式，而不是「DI 顺便带来顺序」（对比 §10 fx）。

**推论 3：回滚只能逆序。** Start 到一半失败时，已启动的组件必须按与启动相反的顺序退回，
否则会出现「被依赖方先被拆掉、使用方还在收尾」。见 §4。

```
db.Start -> server.Start -> [running] -> server.BeforeStop -> db.BeforeStop
  -> [barrier] -> server.Stop -> db.Stop -> [exit gate] -> server.AfterStop -> db.AfterStop
```

---

## 2. 五个阶段：为什么是这几个

```
Init        topological order    New(): validate config, build in-memory objects, register hooks
Start       topological order    allocate: dial, listen, spawn background goroutines
[running]                        <-- wait for a stop request
BeforeStop  reverse topological  prepare: drain traffic, reject new work, mark migrating
--------- global barrier: every BeforeStop finishes before any Stop begins ---------
Stop        reverse topological  close connections/servers, wait for tasks, free resources
[exit gate]                      <-- maintain parks here (quit/fault/signal or MaintainTimeout)
AfterStop   reverse topological  final cleanup: deregister, close health endpoints
```

**Init 与 Start 分离**，是为了让「构造失败」与「启动失败」有截然不同的代价。Init 跑在 `New()` 内、
无副作用、不分配资源，因此它失败时**没有任何东西需要回滚**——`New()` 直接返回 error 即可。
这条边界是用户与框架的协议（框架不强制检查）：一旦有人在 `init` 里 `sql.Open`，靠后组件构造失败时
那条连接就永久泄漏了。相应地，Init 期间框架也**不持有任何 OS 资源**：不注册 signal handler、不起 goroutine。

**BeforeStop 与 Stop 分离 + 全局屏障**，是优雅下线的现实需求。真实的下线是两步：先让整个进程
「停止接客」（摘流、置迁移态、拒绝新请求），等上游把流量迁走，再开始拆资源。如果只有一个 Stop 相位，
`server.Stop` 关掉端口时 `naming` 可能还没来得及把自己标成迁移中——顺序对了，时机却不对。
屏障保证「所有组件都不再接客」这个**全局状态**先成立，然后才开始破坏性动作。

**AfterStop 单列**，是因为有些收尾必须发生在**所有** Stop 之后。典型是彻底解注册：
要等 server 真的关了才能撤租约，否则注册中心里还挂着一个已经不服务的地址。
Stop 相位内部只有相对顺序，表达不了「所有人都停完」这个全局时刻。

**exit 闸门在 Stop 与 AfterStop 之间**，是 maintain 模式的落点。运维希望「先把服务摘下来、
保留现场排查，确认后再真正退出」，于是 `QuitModeMaintain` 执行完 BeforeStop+Stop 就停在闸门上，
等后续的 quit/fault/signal，或者 `MaintainTimeout`（默认 90 分钟）兜底放行。
兜底超时的存在是为了不让一个被遗忘的 maintain 把进程永久钉住。

---

## 3. 依赖图：两种边、一张图

`DependsOn`（只排序）与 DI（按类型注入，顺带排序）产生的边**合并进同一张 DAG**，排序时无差异。
同一对 `(from, to)` 只计一次入度，所以「既 DependsOn 又注入」不会让 Kahn 算法卡死。

构图与校验分两批，顺序是刻意的：

1. **节点级**（`analyzeRegistrations`）：name 空/重复、init 签名形态。用 multierr 一次收齐所有问题，
   而不是遇到第一个就返回——注册错误通常是成片的，一次报完能少跑几轮。
2. **图级**（`buildGraph`）：产出者唯一性 → DI 边解析（含可满足性）→ `DependsOn` 边 → **环检测**。

**环检测排在最后，且前面任一类错误存在时直接返回**。理由：产出者重复或依赖无产出者时，图本身是残缺的
（重复产出的类型**不建边**，避免连到任意一个「首个产出者」污染图），此时报出的环路径没有诊断价值，
只会把用户引向错误的方向。

排序用 Kahn 入度法，同层按注册序号 `regIndex` 升序 tie-break——**无依赖关系的组件保持书写顺序**，
让启停日志在多次运行间稳定可比。环检测则用三色 DFS 沿前驱边提取一条**具体环路**（形如 `[a b c a]`）
而非只报「有环」；前驱列表同样按 `regIndex` 排序，使报出的环路径确定、可写进测试断言。
自依赖（`DependsOn` 自指或 DI 自产自消）落进同一条路径，报为长度 1 的自环。

---

## 4. 失败与回滚

**Start 失败 ⇒ 对「已成功 Start 的组件」执行完整的逆序停止**：BeforeStop → Stop → AfterStop，
三个相位各用自己的 App 级预算。回滚走的是与正常停止完全相同的代码路径（`runStopSequence`），
所以观察者、错误聚合、超时语义都一致，没有第二套半吊子的清理逻辑。

**失败组件自身的停止 hook 不会被调用。** 这是个明确的取舍：框架只知道「Start 返回了 error」，
不知道它分配到哪一步，贸然调用它的 Stop 反而可能对着半初始化的状态操作。
代价转嫁给用户——**`Start` 中途失败必须在返回前自行清理已分配的部分**，这条约束写进了 `doc.go` 的铁律。

**回滚不会停在 exit 闸门上。** 启动失败的三条路径要么本身就已请求 exit（quit/fault/signal），
要么由框架 `forceExit()` 放行，所以回滚一定能一口气走到 AfterStop，不会被 maintain 语义困住。

**maintain 是启动期的例外。** 启动过程中收到 quit/fault/signal 会中断启动并回滚；
但只收到 maintain 不算启动失败——框架照常跑完全部 Start、提交 running，再立即进入正常停止流程。
因为 maintain 表达的是「停下来待命」，不是「启动失败」，两者的退出码不该相同。

---

## 5. hook 失败语义

panic 一律被框架 `recover`（**不会让进程直接崩溃**），归一后与「返回 error」走同一条路径，
但保留 `*PanicError` 与栈，因为退出码要区分 panic 与普通 error。

| 阶段 | 返回 error / panic | 超时 |
| --- | --- | --- |
| **Init**（`New` 内） | 中止 `New()`：不启动任何组件、**不回滚**（尚无资源分配） | 无超时（`New` 内同步调用一次） |
| **Start** | 中止启动，对**已成功 Start 的组件**逆序回滚 | 同 error：中止启动并回滚 |
| **BeforeStop** | 记录错误后**继续**其它 BeforeStop，并在全局屏障后继续 Stop | per-hook 超时只影响本 hook；App 级预算耗尽则跳过尚未开始的 BeforeStop，但仍进入 Stop |
| **Stop** | 记录错误后**继续**停止其它组件（best-effort，不中断） | 同上；App 级预算耗尽则**跳过**后续尚未开始的 hook |
| **AfterStop** | 同 Stop：best-effort **继续** | 使用独立 AfterStopTimeout；耗尽后跳过后续 AfterStop hook |

**停止相位为什么是 best-effort？** 因为此刻已经没有「取消停止」这个选项了。一个组件关不掉，
不能成为其它组件也关不掉的理由——那只会让泄漏面变大。所有错误聚合进 `StopError`
（`errors.Is/As` 可穿透到各组件错误）并映射成退出码，让外部能观察到，但流程一定往前推。

**每个停止相位有独立预算**，而不是共享一个「停止总超时」。否则一个卡住的 BeforeStop 会吃光额度，
连累 Stop 和 AfterStop 一次都执行不了——而 AfterStop 里往往正是解注册这类最不该被跳过的动作。

---

## 6. 超时与卡死防护

hook 拿到的 ctx deadline = `min(App 级相位预算, per-hook timeout)`，这是 `context.WithTimeout`
天然「取最近者」的结果。**App 级超时没有独立的抢占能力**：它只贡献 deadline 值，外加在 hook 之间做
skip 检查。合并之后，「到期了要不要放弃」的唯一事实来源就是 per-hook 的 `TimeoutPolicy`。

| 策略 | 行为 | 代价 |
| --- | --- | --- |
| `TimeoutWait`（默认） | ctx 到期只是信号，框架**同步等待** hook 返回 | 不响应 ctx 的 hook 会**永久挂住**该相位 |
| `TimeoutLeak` | ctx 到期未返回则放弃等待、**泄漏该 goroutine**、流程继续 | goroutine 泄漏 + 该 hook 降级为弱屏障（可能与后续相位并发） |

**默认选 Wait，是把正确性放在活性前面。** 顺序保证的价值全在「上一个 hook 真的做完了」，
一旦框架可以随时放弃等待，`server.Stop` 就可能与 `db.Stop` 并发，§1 的不变量退化成尽力而为。
所以框架默认不背这个锅，而是把「hook 必须监听 `ctx.Done()`」定为硬约定；
确实可能卡死的调用（解注册、跨机房 RPC）由用户逐个显式选 `LeakOnTimeout`，代价明码标价。

被放弃的 hook 仍跑在 `safeCallHook` 里，所以它事后再 panic 也不会崩进程；
放弃时刻还会**非阻塞补读一次**结果通道——只要真实返回值已可得就采用它（含 panic），
不让 select 的随机性影响错误归因。

---

## 7. DI 的能力边界

svclife 的 DI **只做一件事：替代全局变量传递，并顺带把数据流变成依赖边**。
它刻意不是一个通用 DI 容器，因此有一组硬限制——每条限制都在换取「依赖关系一眼可见」：

| 限制 | 为什么 |
| --- | --- |
| **全局唯一产出者**（同类型至多一个产出者，即使无人消费也报错） | 多产出者一出现，「谁产出的」就不再能从类型推出来，边的方向随之不确定。命名值/值组是另一套模型，不在本框架范围内 |
| **精确类型匹配**（`T == T`，不做接口 assignability） | assignability 是多对多的：一个 `*Impl` 可以满足多个接口入参，谁该建边成了搜索问题。要按接口注入就把产出**声明**为接口，让匹配重新变成一对一 |
| **不允许自依赖 / 成环** | DAG 是拓扑序的前提；自产自消在图上就是自环 |
| **产出不得是 `error` 或 `Lifecycle`** | 末位 `error` 是失败信号，不能同时是产物；`Lifecycle` 是框架注入的控制句柄，用户产出它会制造两个真相 |
| **产出必须无副作用**（协议，不强制检查） | `New()` 失败无回滚，init 里分配的资源必然泄漏。见 §2 |

**`WithProvider` 用函数而不是裸值**，是为了保留接口的静态类型：裸值装箱进 `any` 后只剩动态具体类型
（`net.Listener` 会退化成 `*net.TCPListener`），按接口注入就再也匹配不上。
函数签名的返回类型是声明期信息，反射能原样读到。

**provider 不建边。** 它在所有 component 构造之前就取值完毕，对任何消费者都「已经就绪」，
不存在顺序约束。它也完全不参与生命周期：不进拓扑序、不计入 started、四个相位对它无任何动作。

**纯产出者（有产出、无 hook）是合法组件**，作为拓扑序里的「无操作过客」保留——
它可能是别人的依赖跳板，删掉它会破坏传递顺序。

---

## 8. LifecycleObserver：观察者而非参与者

有些横切关注点（典型是向外部上报 server 状态的 reporter）要在「所有组件都启动完了」
这样的**全局相位边界**做事。它们不该被硬塞成 component：component 是拓扑序里的一个**点**，
表达不了全局边界，而且 reporter 无法对所有业务组件声明依赖——放在哪里都是错的。

于是框架提供一个可选的 App 级观察者，在**六个固定边界**上被同步回调：`OnInitDone` /
`OnStartDone` / `OnStopBegin` / `OnStopDone` / `OnAfterStopBegin` / `OnAppDone`。
点位是固定的、不可扩展的——这正是它区别于 hook 的地方。

**它是观察者，不是参与者**：不进依赖图、不产出/消费 DI、不计入 started，
不能改退出码、不能中止 Start、不能改 mode；回调 panic 一律被 recover 记日志后继续。
**每个点位至多一个回调**（`WithLifecycleObserver` 是 last-wins 的单一配置），
所以不存在「多个观察者谁先谁后」这个问题——这是刻意不给的能力。

两条调用时机保证值得单独记：

- **`OnInitDone` 必触发一次**，无论 `New()` 成功还是失败。`New()` 失败时没有 App、
  后续什么都不会发生，它就是**唯一的终态通知**。终态因此是非对称的：
  `OnAppDone` 覆盖「`New()` 成功之后」的所有终态（含启动失败回滚），`New()` 失败的终态归 `OnInitDone`。
- **`OnStartDone(nil)` 在提交 running 之后才触发**。若在提交前触发，观察者看到「已启动」的瞬间，
  框架还可能把并发到达的停止请求归类成启动期请求并转去回滚，等于对外暴露了一个自相矛盾的窗口。

回调**同步执行且框架不设超时**（约定，非强制）。在 `OnStopBegin` 里做无界网络上报会直接拖住整个停止流程。
不设超时是因为一旦设了，就要回答「超时后是放弃还是继续」——那会让观察者重新变成流程的一部分。

---

## 9. 退出码的编码

退出码**完全由框架按生命周期结果预定义，用户不能自定义数值**。理由是退出码属于运维契约：
它要能被 supervisor、K8s、告警规则稳定地解读。如果业务能塞任意数字，`3` 到底是「启动超时」
还是某个业务错误码就说不清了。业务想表达故障，用 `Shutdown(QuitModeFault)`，
具体原因走日志与 `ExitReason.Err`。

编号按**阶段 × 失败类型**分组：`0` 干净退出；`1/2/3` 启动阶段的 error / panic / 超时；
`4/5/6` 停止阶段的 error / panic / 超时；`7` 运行期故障（Start 成功且最终 mode 为 fault）。
同段内的 `+0/+1/+2` 偏移一致，运维只需记住「1 字头是起不来、4 字头是停不干净」。

落定优先级：**启动失败 > fault > 停止失败 > 成功**。启动失败最优先，因为它意味着服务从未提供过；
`fault` 压过停止失败，因为「进程是因为业务故障而死」比「关的时候有个 hook 报了错」更值得告警。
被盖住的错误不会丢——它们仍在 `ExitReason.Err` 里。

---

## 10. 与 uber fx 的取舍差异

svclife 的工程形态借鉴 fx：函数式 `Option` 注册、`Lifecycle` 句柄注册 hook、
反射读构造函数签名做 DI、扁平单包 + `internal/` 的文件划分、`App`/`Run` 的外形。
差异都集中在「它是一个服务启停编排器，不是一个通用 DI 容器」这一点上：

| 维度 | uber fx | svclife | 为什么不同 |
| --- | --- | --- | --- |
| 顺序来源 | 停止顺序 = OnStart hook 追加顺序的倒序，而追加顺序又由 dig 决定的构造顺序决定 —— 顺序是 DI 图的**副产品** | 顺序是**一等公民**：`DependsOn` 只排序不注入，DI 边只是另一种建边方式 | 大量真实依赖只有顺序、没有数据流（naming 先于 server 停），fx 里只能靠伪造一个类型来表达 |
| 构造时机 | lazy：只构造 `Invoke` 可达的部分 | eager：每个注册的 component 的 init 都执行 | component 的定义就是「需要被启停的东西」，不存在「没人用就不必启动」 |
| 相位数 | `OnStart` / `OnStop` 两段 | Start / BeforeStop / Stop / AfterStop 四段 + 全局屏障 | 优雅下线需要「全局停止接客」与「所有人都停完」两个全局时刻，两段式表达不了（§2） |
| 超时策略 | hook 恒跑在独立 goroutine，ctx 到期即放弃等待（相当于恒为 leak，不可关） | 默认 `TimeoutWait`（同步等待、强屏障），放弃等待需逐 hook 显式 `LeakOnTimeout` | 默认值应偏向不变量不被打破；泄漏是明码标价的例外，不是隐式默认（§6） |
| 超时预算 | 一个 StartTimeout + 一个 StopTimeout | Start / BeforeStop / Stop / AfterStop 各自独立预算 | 共享预算会让卡住的前一段吃掉后一段，解注册这类动作最不该被连坐（§5） |
| 退出码 | 可由用户 `fx.ExitCode(n)` 指定 | 完全框架预定义，用户不可传 | 退出码是运维契约，不是业务返回值（§9） |
| DI 表达力 | dig 全套：named values、value groups、optional、`fx.As`、`Decorate`/`Replace`/`Module` | 只有「按精确类型的全局唯一产出者」 | DI 在这里只为替代全局变量并顺带建边；引入命名值/值组后，「依赖即顺序」的边就不再一眼可见（§7） |
| 观察 | `fxevent.Logger` 细粒度事件流 | 6 个固定全局相位边界 + 包级 logger | 观察者只被允许观察「全局边界」；细粒度事件由框架日志承担，不进用户回调（§8） |
| 待命态 | 无 | `QuitModeMaintain`：停在 Stop 与 AfterStop 之间的 exit 闸门 | 「摘流后保留现场排查」是运维刚需（§2） |
