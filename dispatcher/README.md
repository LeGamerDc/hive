# dispatcher 设计

`dispatcher` 是 Hive 的核心枢纽：它把一次 RPC/Stream 请求变成"在正确节点上、正确对象的
worker goroutine 里、串行执行的一个 task"，并在这个过程中保证对象在整个集群唯一。

本文说明**为什么这么设计**。各 API 的具体语义、参数与调用约束见代码注释（`go doc`）。

---

## 1. 三个角色的分工

```
                    ┌──────────────────────────────────────────┐
                    │              Dispatcher                  │
                    │  routing entry + lifecycle coordinator   │
                    └──────────────────────────────────────────┘
                       │                              │
       creates via     │                              │  delegates scheduling
       ManagedObject-  │                              │
       Factory         ▼                              ▼
          ┌────────────────────────┐      ┌────────────────────────┐
          │     ManagedObject      │      │     WorkerManager      │
          │  per-object lifecycle  │◀─────│  goroutine scheduling  │
          │  (framework-owned)     │ owns │  (pluggable)           │
          └────────────────────────┘      └────────────────────────┘
                       │
        Init/Destroy   │
                       ▼
          ┌────────────────────────┐
          │     ObjectManager      │
          │  uniqueness + locking  │
          │  (framework-internal)  │
          └────────────────────────┘
```

- **Dispatcher**：唯一入口。持有配置、hashring、ObjectManager 和 WorkerManager；
  同时实现 `core.ManagedObjectFactory` 和 `core.StreamConnector`。
- **ManagedObject**：单个对象的生命周期包装。它是 struct 而非 interface —— 这部分逻辑
  由框架固定，不开放给用户改写。它**不持有** `ObjectInitI`，创建走 ObjectManager，职责因此清晰。
- **ObjectManager**：唯一性协商。**对 WorkerManager 完全透明** —— 自定义 WorkerManager
  只看到 `ManagedObjectI` 的 `Init/Tick/BeginDestroy/Destroy`，不需要理解分布式锁。

### 循环依赖的破解

Dispatcher 需要 WorkerManager 调度任务，WorkerManager 又需要 Dispatcher 提供的
`ManagedObjectFactory` 创建对象。解法是把构造推迟一步：用户传入
`WorkerManagerCreator`，Dispatcher 初始化完毕后调用它，并把自己作为 factory 传进去。

---

## 2. 对象唯一性协商（Occupy）

`Occupy` 是唯一性保证的核心，在对象首次被访问时由 `ManagedObject.Init()` 触发。

```
Occupy(key)
  │
  ├─ hashring not ready? ─────────────────────────────────▶ ErrRetry
  │
  ├─ routeKey does not hash to me, or me.IsMigrating()? ──▶ ErrWrongNode
  │
  ├─ GetHolder() fails? ──────────────────────────────────▶ ErrRetry
  │
  ├─ lock empty  OR  holder is me  OR  holder is down
  │  (and not within sudden-death grace)?
  │       │ no ────────────────────────────────────────────▶ ErrWrongFlag
  │       │ yes
  │       ▼
  │   CAS Acquire(oldHolder=rawHolder, newHolder=me)
  │       │ err ─────────────────────────────────────────▶ ErrRetry
  │       │ pass=false (lost the race) ──────────────────▶ ErrWrongFlag
  │       │ pass=true
  │       ▼
  │   InitObject()
  │       │ err ──▶ rollback: Release(me) ──────────────▶ init error
  │       ▼
  └────────────────────────────────────────────────────────▶ object
```

三条设计要点：

**1）CAS 而非 SETNX。** `Acquire` 传入当前读到的 `rawHolder` 作为 `oldHolder`，
只有值仍然匹配才写入。这样"读 holder → 判断能否接管 → 写入"三步之间若有人抢先，
CAS 会失败并回落到 `ErrWrongFlag`，而不是覆盖别人的锁。

**2）holder 稳定且可重入。** holder 编码为 `{registerKey}_{createTimestamp}`，
`createTimestamp` 在节点运行期内不变，所以同一节点实例永远生成相同的 holder 值。
这一性质同时带来两个好处：进程内重复 `Acquire` 天然幂等；`Release` 用同一个值做 CAS，
不会误删别人的锁。解析时用**最后一个**下划线切分，以兼容 registerKey 自身含下划线。

**3）接管别人的锁需要两个条件同时成立。** `checkHostDown` 要求节点已不在环上
**且** 其 timestamp 已超过 15 秒；`!IsSuddenDeath` 要求它不在哈希环记录的突然死亡宽限期内。
前者防止刚注册尚未同步的节点被误判，后者留出窗口让崩溃节点的锁自然过期或让它自己重启回来。
详见 [hashring/README.md](../hashring/README.md)。

### 自愈：锁属于自己

如果读到的 holder 就是自己（通常意味着上次进程崩溃，锁未释放），Occupy 直接接管并打 Warn 日志。
这是允许的——只有一个进程能生成这个 holder 值。

---

## 3. 分布式锁的生命周期

| 阶段 | 动作 | 说明 |
|------|------|------|
| 创建 | `Acquire(old, me, TTL)` | Occupy 中 CAS 抢锁 |
| 持有 | `Refresh(me, TTL)` | 周期续约，CAS 语义 |
| 销毁 | `Release(me)` | `ManagedObject.Destroy` 中释放 |

**刷新间隔不可单独配置**，它由 TTL 推导：`refresh = HoldFlagExpire / 4`（`holdFlagRefreshDivisor`）。
这样设计是为了消除一类配置错误——刷新间隔一旦被配得比 TTL 长，锁会周期性失效；
由 TTL 推导则永远落在安全区内，且留出 3 个周期的余量容忍抖动或漏掉一次。

**默认 TTL 是 24 小时，刷新间隔 6 小时。** 24h 来自 `DefaultOptions()`，
而 `NewDispatcher` 总是以它为起点，因此走公开构造路径时这就是实际生效值。

> ⚠️ `object_manager.go` 里还有一个 `defaultHoldFlagExpire = 8h`，容易被误读成默认值。
> 它只是 `config.HoldFlagExpire == 0` 时的兜底，仅在直接构造 `Options`（如单元测试）时才会命中；
> 而且框架**没有**提供 `WithHoldFlagExpire`，所以正常接入根本改不到这个字段。

**Refresh 用 CAS**：`pass=false` 表示锁已经不属于自己（被抢走或已过期消失）。
这时只记录指标和日志，不做补救——真正的处理由后续请求的 Occupy 或对象迁移完成。

**刷新的派发路径**：ObjectManager 的事件循环按分片轮询（`internal/ticker`），
通过 `IterateShard` 注入的 `dispatch` 把 Refresh 作为普通 task 投进 worker 队列。
用注入的 dispatch 而不是直接回调 Manager，是为了避免在遍历分片时反向调用 Manager 造成死锁。

---

## 4. 两段式销毁

对象销毁不能一刀切：stream 的 gRPC buffer 里可能还有已发送、未处理的消息。
框架用两段式停止把"停止接收新请求"和"真正销毁"拆开。

```
   WorkerManager                ManagedObject                 Client
        │                             │                          │
        │  1. BeginDestroy(ctx)       │                          │
        │────────────────────────────▶│                          │
        │                             │  halting = true          │
        │                             │  (reject new RPC/stream) │
        │                             │                          │
        │                             │  2. ss.Halting() on all  │
        │                             │─────────────────────────▶│
        │                             │                          │
        │                             │        3. stop sending, CloseSend()
        │                             │◀─────────────────────────│
        │  ◀── done chan              │                          │
        │  (closed when every stream's RecvDone fires, or ctx timeout)
        │                             │                          │
        │  4. keep draining taskCh    │                          │
        │     while halting           │                          │
        │                             │                          │
        │  5. Destroy(reason)         │                          │
        │────────────────────────────▶│  close streams           │
        │                             │  user Destroy()          │
        │                             │  release lock            │
```

**等的是 RecvDone，不是 Disconnect。** `BeginDestroy` 等待的是服务端接收循环结束
（client `CloseSend` 后 server `Recv` 返回 EOF），而不是 `Disconnect` 回调执行完毕。
理由：接收循环退出即代表"不会再有新消息进入队列"，这正是安全销毁所需的条件；
而 Disconnect 是用户回调，等它可能被业务逻辑无限拖住。

**超时是可配置的 trade-off。** 超过 `BeginDestroyTimeout`（`standards/worker` 默认 3s）
仍未等到 RecvDone 就强制进入 Destroy，避免一条卡死的 stream 让对象永远无法销毁、锁永远无法释放。
超时会记入 `hive_object_halting_timeout_total`。

**halting 期间仍然处理任务。** worker 在 halting 阶段继续消费 `taskCh`，并且**优先**
处理已就绪的 task（先做一次非阻塞 select），避免与 `haltingDone` 同时就绪时随机丢掉队尾消息。
最后 `drainTasks(nil)` 以 `err=nil` 执行已入队的尾部消息，而不是按 moved 丢弃。

---

## 5. halting 的对外语义

`BeginDestroy` 之后 `halting=true`，此时：

- 新的 RPC 请求 → `ErrHalting`（`Unavailable`）→ 客户端重试到新节点
- 新的 stream 连接 → `ErrHalting` → 客户端重连到新节点
- 已建立的 stream → 收到 HALTING 消息，后续 `Send` 返回 `ErrHalting`

检查逻辑集中在 `WrapTaskWithHaltingCheck` 一个地方，而不是散落在每个调用点——
它把 task 包一层，发现对象 halting 就用 `ErrHalting` 替代真实执行。

---

## 6. 无锁模型

`ManagedObject` 的 `streams []core.ServerStream` 和 `halting bool` **没有任何锁保护**。
这不是疏漏，而是串行执行不变量的直接结果：所有对它们的读写
（`RegisterStream` / `UnregisterStream` / `BeginDestroy` / `IsHalting` / `Destroy`）
都发生在该对象的 worker goroutine 内。

维持这个不变量的方式是：**所有 stream 操作都通过 Dispatch/TryDispatch 派发**，
而不是直接调用。这也是为什么 `Connect` 用 `Process`、`Handle` 用 `TryDispatch`、
`Disconnect` 用 `TryProcess`。

`streams` 用 slice 而非 map：单个对象的连接数通常很小，slice 省掉 map 的分配开销，
`slices.Index` 的线性查找在这个量级上更快。

---

## 7. Stream 生命周期为什么用 Try* 系列

| 时机 | 用的方法 | 原因 |
|------|----------|------|
| `Connect` | `Process` | 连接建立时对象**应该**被创建，这正是 Dispatch 语义 |
| `Handle` | `TryDispatch` | 对象可能正在销毁、worker 已被移除。用 `Dispatch` 会被入站消息**复活一个僵尸对象**——它没有任何 stream 连着。遇到对象不存在就丢弃消息 |
| `Disconnect` | `TryProcess` | 同上：断连时对象往往正处于 `BeginDestroy → Destroy` 流程中，不应把它拉起来。`ErrObjectNotExist` 是正常终态，不告警 |

`Disconnect` 的超时挂在 dispatcher 的 ctx 上（而非 `context.Background()`），
这样节点关闭时不会白等 5 秒。

---

## 8. 停机与 FakeRing

`Dispatcher.Cancel()` 只发信号不等待；`Dispatcher.Close()` 发信号并驱动所有对象走完销毁、
释放它们持有的分布式锁。两者分离是为了让调用方能在中间插入自定义清理。

ctx 取消后，ObjectManager 事件循环把哈希环换成 `FakeRing`——一个只包含本节点、
所有查询都返回空的环。效果是**停机期间任何新对象都无法通过 Occupy 的路由检查**，
不会出现"边关边建"。

停机是尽力而为：`Close` 在有限的验证窗口内轮询确认对象已关闭，超时只记日志；
单个锁释放失败也只记日志，不向上传播。真正的兜底是锁 TTL 和对端的接管逻辑。

> ⚠️ 关于分区存活节点的自我隔离契约，见根 [README.md](../README.md) §4.1。

---

## 9. Stateless 模式的差异

`NewStatelessObjectManager` 下没有 hashring 也没有 lock：

- `Occupy` 直接调 `InitObject`，跳过路由检查与抢锁
- `IsMe` 恒为 true，`WhereIs` 返回空
- 事件循环退化为"等 ctx 取消 → 停 WorkerManager"，没有环更新和锁刷新
- 串行执行保证不变，唯一性保证消失

---

## 10. 请求委托的三条路径

`middleware/server` 的拦截器根据方法名把请求分成三类：

| 路径 | 触发条件 | 行为 |
|------|----------|------|
| **normal** | 默认 | `Dispatch` 入队 → worker 串行执行 → 等结果或超时（无 deadline 时默认 4s） |
| **bypass** | `BypassMethod(method)` 为 true | `TryExecute` 绕过队列**直接在调用方 goroutine 执行**。仅当对象已存在时可用；失败则回落到 normal 路径。⚠️ 这类方法必须自行保证并发安全 |
| **cast** | 方法名以 `GrpcCastMsg` 结尾 | fire-and-forget：入队成功后立刻返回 `ErrCast`，入队失败则返回错误；用 detached context 执行以免 RPC 返回时被取消 |

bypass 的安全性由 `standards/worker` 的 `ScopedWaitGroup` 保证：cleanup 会先关闭
bypass 窗口并等待在途调用结束，再执行 Destroy。
