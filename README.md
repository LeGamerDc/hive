# Hive Framework

Hive 是一个面向有状态服务的分布式 RPC/Stream 框架。它解决的核心问题是：**如何在分布式集群中为有状态对象（如玩家数据、对战房间、IM 会话）提供一致性路由、串行执行、生命周期管理和平滑迁移能力**。

> 本文件描述**框架整体设计**。各模块自身的设计见对应目录的 README；**如何使用**（API 语义、参数含义、调用约束）一律写在代码注释里，用 `go doc` 查阅。

---

## 1. 框架概述

### 1.1 核心价值

| 特性 | 说明 |
|------|------|
| **对象唯一性** | 通过一致性哈希 + 分布式锁保证同一个对象在整个集群中最多只有一个实例 |
| **串行执行** | 同一对象的排队任务与正常生命周期回调串行执行；bypass 与强制 Kill 是显式的并发例外 |
| **生命周期管理** | 自动管理对象的创建、Tick、销毁，支持自定义 WorkerManager 实现淘汰策略 |
| **平滑迁移** | 在集群扩缩容或节点故障时，自动处理带状态对象的销毁和重建，RPC 重试和 Stream 消息的重放 |
| **Stateful Stream** | 提供基于对象/节点的双向长连接；对象通过持有的 ServerStream 同步向 client 推送消息 |

### 1.2 设计目标

1. **准确定义边界**：明确框架职责范围，不过度耦合业务逻辑
2. **高扩展性**：通过接口设计支持自定义实现（如自定义 WorkerManager、锁实现）
3. **高性能**：最小化框架开销，支持大规模对象管理
4. **可观测性**：完善的 Metrics 支持，便于监控和问题排查

### 1.3 适用场景

- IM/游戏等按用户/房间/会话隔离状态的服务
- 需要随业务波动按需创建/销毁对象的系统
- 需要在集群内确保对象唯一性与可迁移的应用

### 1.4 运行模式

**Stateful 模式**：完整的有状态服务模式，提供对象唯一性、一致性路由、平滑迁移等全部能力。
需要配置节点发现（`NodeDiscoveryI`）、分布式锁（`DistributedLockI`）和节点信息（`NodeEntryI`），
即创建 Dispatcher 时传入 `dispatcher.WithStateful(...)`。

**Stateless 模式**：轻量级模式，仅提供对象串行执行能力，不保证对象唯一性。创建 Dispatcher 时
不传 `WithStateful` 即进入该模式，适用于不需要跨节点唯一性的场景、本地对象池管理、开发测试环境。

---

## 2. 核心概念

### 2.1 关键术语

```
┌─────────────────────────────────────────────────────────────────────┐
│                         Terminology Map                             │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│   Namespace (NS)          isolates different business domains       │
│        │                                                            │
│        ▼                                                            │
│   ┌─────────┐   determines   ┌─────────┐             ┌──────────┐   │
│   │RouteKey │──────────────▶ │  Node   │             │  Object  │   │
│   └─────────┘    (hash)      └─────────┘             └──────────┘   │
│        │                                                  ▲         │
│        │                     ┌─────────┐                  │         │
│        └────────────────────▶│ObjectKey│──────────────────┘         │
│                   usually    └─────────┘   uniquely identifies      │
│                   equals                                            │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

- **Namespace (NS)**：命名空间，用于隔离不同的业务场景
- **RouteKey**：路由键，Balancer 根据该值确定路由到哪个节点
- **ObjectKey**：对象标识符，`(NS, ObjectKey)` 可唯一锁定一个对象
- **通常情况下 `RouteKey == ObjectKey`**，但用户可设定不同的 RouteKey 以实现特殊路由策略
- **重要约束**：ObjectKey 对应的 RouteKey 一旦确定不可更改，否则会导致一致性问题

### 2.2 核心组件

```
┌─────────────────────────────────────────────────────────────────────────┐
│                              Client Side                                │
├─────────────────────────────────────────────────────────────────────────┤
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────────────────────┐  │
│  │   Context   │───▶│  Balancer   │───▶│   gRPC / Stream Client      │  │
│  │  (routeKey) │    │(Ketama/SFK) │    │   + Retry Interceptor       │  │
│  └─────────────┘    └─────────────┘    └─────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                              Server Side                                │
├─────────────────────────────────────────────────────────────────────────┤
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │                    gRPC / Stream Server                         │    │
│  │  ┌─────────────────────────────────────────────────────────────┐│    │
│  │  │              Request Delegate Interceptor                   ││    │
│  │  └─────────────────────────────────────────────────────────────┘│    │
│  └─────────────────────────────────────────────────────────────────┘    │
│                                    │                                    │
│                                    ▼                                    │
│  ┌──────────────────────────────────────────────────────────────────┐   │
│  │                         Dispatcher                               │   │
│  │  ┌───────────────┐  ┌───────────────┐  ┌───────────────────────┐ │   │
│  │  │ WorkerManager │  │ ObjectManager │  │       Metrics         │ │   │
│  │  │  (pluggable)  │  │  (internal)   │  │                       │ │   │
│  │  └───────────────┘  └───────────────┘  └───────────────────────┘ │   │
│  └──────────────────────────────────────────────────────────────────┘   │
│            │                                                            │
│            ▼                                                            │
│  ┌───────────────────┐                                                  │
│  │  ManagedObject    │                                                  │
│  │  ┌─────────────┐  │                                                  │
│  │  │   Object    │  │                                                  │
│  │  │ (User Code) │  │                                                  │
│  │  └─────────────┘  │                                                  │
│  └───────────────────┘                                                  │
└─────────────────────────────────────────────────────────────────────────┘
```

| 组件 | 职责 | 谁实现 |
|------|------|--------|
| **Dispatcher** | 框架统一入口：接收 RPC/Stream 请求并派发到正确的对象，协调 WorkerManager 与 ObjectManager，管理框架生命周期 | 框架（`dispatcher/`） |
| **WorkerManager** | 为任务调度运行 goroutine，管理对象创建/销毁，触发 Tick 与淘汰。**可插拔** | 用户可自定义；标准实现见 `standards/worker/` 与 `standards/worker3/` |
| **ObjectManager** | 对象唯一性协商：创建前确认路由、获取分布式锁，销毁后释放锁。**对 WorkerManager 透明** | 框架内部（`dispatcher/`） |
| **ManagedObject** | 封装用户对象与生命周期管理。stream 元数据用小锁保护以应对 Kill，关闭请求与诊断标签用原子量传递 | 框架内部（`dispatcher/`） |
| **Object** | 业务对象，Hive 管理的核心实体 | 用户（实现 `core.ObjectI`） |

### 2.3 请求处理流程

```
┌──────────────────────────────────────────────────────────────────────────┐
│                        Request Processing Flow                           │
└──────────────────────────────────────────────────────────────────────────┘

Client                          Server
  │                               │
  │  1. Attach routeKey to ctx    │
  │─────────────────────────────▶ │
  │                               │
  │  2. Balancer picks node       │
  │      (Ketama hash)            │
  │─────────────────────────────▶ │
  │                               │
  │                     3. Interceptor extracts
  │                        ns/routeKey/objectKey
  │                               │
  │                     4. Dispatcher.Dispatch()
  │                               │
  │                     5. WorkerManager.Dispatch()
  │                               │
  │                     6. ManagedObject handles task
  │                        (Occupy on first request)
  │                               │
  │                     7. Object executes business logic
  │                        (serial execution)
  │                               │
  │◀──────────────────────────────│
  │  8. Return response           │
  │                               │
```

---

## 3. 架构

### 3.1 Package 结构

```
hive/
├── core/                    # 核心接口和类型定义（对象、Worker、Stream、错误）
├── context/                 # Context & Metadata 统一管理（注入 / 提取）
├── provider/                # 外部依赖接口定义（分布式锁、节点发现、WorkerManager）
│
├── dispatcher/              # 核心：请求派发、对象唯一性协商、生命周期  → dispatcher/README.md
├── stream/                  # Stateful Stream（双向流通信）             → stream/README.md
├── resolver/                # gRPC resolver（对接 NodeDiscoveryI）
├── balancer/                # 有状态负载均衡器                          → balancer/README.md
├── hashring/                # 一致性哈希环与突然死亡保护                  → hashring/README.md
├── middleware/              # gRPC 中间件（client / server）
├── internal/                # 框架内部工具，不对外暴露                    → internal/README.md
│
├── standards/               # 标准实现（可替换）                         → standards/README.md
│   ├── worker/              # 标准 WorkerManager（每对象一 goroutine）
│   ├── worker3/             # 重新设计的 WorkerManager（mailbox + manager 循环）  → standards/worker3/README.md
│   ├── streammgr/           # Object 级 ClientStream 集中管理
│   ├── hostmgr/             # Host 级 ClientStream 集中管理
│   ├── picker/              # 无状态 Picker（ketama / random_first / round_robin / specify）
│   ├── lock/                # Redis 分布式锁
│   ├── sweep_lock/          # 释放失败后台重试的锁装饰器
│   ├── naming/              # 基于 etcd 的服务注册与发现库
│   └── node/                # 标准 NodeEntryI 实现
│
├── algo/                    # 通用基础算法与数据结构库（cache / container / job / utils）
├── logger/                  # 基于 Zap 的结构化日志库
├── svclife/                 # 服务启停生命周期框架
│
└── tests/                   # 集成测试与性能基准测试
```

> `algo/`、`logger/`、`svclife/`、`standards/naming/` 原为独立仓库，现已合并进 Hive 作为子包，
> 不再是独立 go module；它们各自保留 README.md，可独立于框架核心使用。

### 3.2 依赖规则

1. **core** 是最底层的包，除标准库与 gRPC 外不依赖任何包
2. **context** 仅依赖标准库和 gRPC，不依赖其他业务包
3. **provider** 依赖 core；此外它还依赖 `standards/naming`——`NodeEntryI` 内嵌了 `naming.Entry`，
   这是 standards 唯一一处被核心层反向依赖的地方（见下）
4. **internal** 仅被框架内部使用，不对外暴露
5. **standards** 是接口的可替换实现，业务可以整包不用（`standards/naming` 除外，它是编译期必需的）
6. 框架通用容器（如 concurrenthashmap、lru）来自仓库内的 **algo** 子包；仅框架用的小工具放到 **internal**
7. **dispatcher / stream / middleware / balancer** 依赖 core、provider、internal、context
8. 禁止循环依赖

### 3.3 两处关键的解耦设计

**WorkerManagerCreator 打破循环依赖**：Dispatcher 需要 WorkerManager 来调度任务，
WorkerManager 又需要 Dispatcher 提供的 `ManagedObjectFactory` 来创建对象。
框架的解法是让用户传入 `func(core.ManagedObjectFactory) provider.WorkerManagerI`，
Dispatcher 初始化完成后调用它并把自己作为 factory 传入。

**ObjectManager 对 WorkerManager 透明**：唯一性协商（哈希环校验 → 抢锁 → 创建对象）
全部封装在 `ManagedObject.Init()` 内。WorkerManager 只看到 `ManagedObjectI` 的
`Init / Tick / BeginDestroy / Destroy`，因此自定义 WorkerManager 无需理解分布式锁。

---

## 4. 契约与保证

### 4.1 对象唯一性（Stateful 模式）

在进程与分布式锁服务访问正常时，同一个 `(NS, ObjectKey)` 在整个集群中最多只有一个实例。

**无法保证**：锁服务故障可能导致对象无法创建或短暂多实例。

**调用方契约（重要）**：服务进程**必须**在自身向 etcd 的注册 keepalive 失败（租约丢失 / 网络分区）时
立刻调用 `Dispatcher.Close()`，而不是只在优雅退出时调用。框架不观测自己的注册状态；
缺少这一步，一个"分区但仍存活"的节点会继续持有对象，而对端在突然死亡宽限期结束后抢锁接管，
从而产生双实例。

### 4.2 消息串行处理

除 bypass 请求外，同一对象的所有 RPC 请求和 Stream 消息在该对象的 worker goroutine 中串行运行。
正常生命周期回调也在其中串行执行。强制 Kill 可能在另一 goroutine 上调用 Destroy，
与卡住的任务或在途 bypass 并发；ManagedObject 保护自身元数据，业务状态的并发安全由业务负责。

### 4.3 RPC 可靠性

客户端默认只对框架显式标记的可重试错误重新路由和重试，例如对象迁移、尚未建立连接。
普通传输层 `Unavailable` 不默认重试：服务端可能已经执行了请求，只是响应未送达，重复调用可能产生副作用。

**无法保证**：对象无法在超时范围内准备就绪可能导致 RPC 失败；队列满会导致请求被拒绝。

### 4.4 Stream 可靠性

迁移时用两段式停止尽量处理已接收的消息：

1. Object 停止前在后台发送 HALTING 通知 client
2. Client 收到后停止发送新消息并 CloseSend
3. 关闭窗口内继续接收和投递 stream 消息
4. 排空已入队的任务后执行 Destroy

**消息语义**：正常关闭会排空已经入队的 stream 消息。客户端发送成功只代表传输层接受，
不能推导业务已经处理：服务端队列满、关闭期限之后到达的消息仍可能被丢弃。
尾部消息即使被处理，其回复也可能因 stream 已结束而无法送达。

**无法保证**：网络在 HALTING 发送前中断可能导致 client 无感知；超时强制关闭或 Kill 可能导致消息未处理完毕。
HALTING 发送与接收结束的等待独立，发送阻塞不延长等待期限。

细节见 [stream/README.md](stream/README.md) 与 [dispatcher/README.md](dispatcher/README.md)。

### 4.5 Disconnect 不保证被调用

对象销毁时可能整体拆除，`ObjectStreamHandler.Disconnect` 会被跳过。
**任何必须释放的资源都应在 `ObjectI.Destroy` 中兜底**，而不是只依赖 Disconnect。

### 4.6 Stateless 模式契约

- 不保证对象唯一性，不进行分布式锁协商，不支持跨节点迁移
- 仍保证同一对象的消息串行处理

### 4.7 主动关闭与结果分离

RPC、cast、bypass 与 Tick 可以同时表达本次结果和关闭意图。middleware 与 ManagedObject
还原结果并登记对象的首个关闭请求，WorkerManager 负责消费请求并驱动销毁；调用方主动关闭的
原因是 `Requested`，强制 Kill 的原因仍是 `ForceKill`。`standards/worker3` 在每个回调之后消费关闭请求；`standards/worker` 不消费，行为保持原样。

关闭标记只存在于进程内，不经网络传播，因此下游对象关闭不会级联关闭上游对象。
Init 的关闭标记按初始化失败处理。Destroy 在每个对象生命周期至多调用一次，error 与 panic
只记录日志，不阻止释放锁；业务存盘的重试与兜底由业务内部完成。

---

## 5. 错误约定

框架默认的可重试标记是 **`codes.Unavailable` 加 `errdetails.RetryInfo` detail**，
`core.IsRetryableError` 同时检查两者，不根据错误文案判断。只有 `Unavailable` 状态码而没有 RetryInfo，
或在其他状态码上携带 RetryInfo，都不满足这个框架标记。客户端 `NodeErrRetryUnaryInterceptor` 对标记错误重试，
并设置 `WithRetry` 让 balancer 绕过缓存重新选点。

调用方可通过 `RetryStatusCodes` 显式增加要重试的状态码；这会放宽默认规则，调用方应确保相应业务
可以安全重复执行。下表描述默认策略。

| 错误 | gRPC Code | 含义 | 客户端行为 |
|------|-----------|------|------------|
| `ErrWrongNode` | `Unavailable` | 请求到达了错误的节点 | 重试到正确节点 |
| `ErrObjectMoved` | `Unavailable` | 对象已迁移 | 重试到正确节点 |
| `ErrWrongFlag` | `Unavailable` | 分布式锁冲突 | 重试 |
| `ErrRetry` | `Unavailable` | 临时错误 | 重试 |
| `ErrObjectBusy` | `Unavailable` | 对象队列满 | 重试或降级 |
| `ErrClosing` | `Unavailable` | Dispatcher 正在关闭 | 重试到其他节点 |
| `ErrHalting` | `Unavailable` | Object 正在关闭 | 断开并重连到新节点 |
| `ErrObjectNotExist` | `NotFound` | 对象不存在 | 业务决定 |
| `ErrServerPanic` | `Internal` | 服务端 panic | 记录日志 |
| `ErrRPCCallTimeout` | `DeadlineExceeded` | 对象未在期限内处理完请求 | **不重试** |
| `ErrCast` | `Unknown` | Cast（fire-and-forget）方法的占位返回值 | **忽略**，不重试 |
| `ErrNotStateful` | `Unimplemented` | 对象不是 stateful 模式 | 业务决定 |
| `ErrStreamUnimplemented` | `Unimplemented` | 对应的 stream connector 为 nil | 业务决定 |

> 超时特意使用 `DeadlineExceeded` 而非 `Unavailable`，以免"对象处理不过来"被重试放大。

---

## 6. 可观测性

所有指标使用 Prometheus，命名统一为 `hive_<subsystem>_<name>`（核心指标的 subsystem 体现在
name 前缀中，如 `hive_object_*` / `hive_stream_*`）。

**设计原则**：
- 不使用 `objectKey` 作为 label（对象数量可达百万级，会造成高基数问题）
- 请求级指标（RPC 延迟、请求数）可由 gRPC Interceptor 提供，框架不重复造

### 6.1 核心指标（`internal/metrics/`，始终可用）

| 指标名 | 类型 | 标签 | 说明 |
|--------|------|------|------|
| `hive_object_occupy_total` | Counter | `ns`, `result` | Occupy 调用次数 |
| `hive_object_occupy_duration_seconds` | Histogram | `ns` | Occupy 耗时（含锁获取 + 对象初始化） |
| `hive_object_destroy_duration_seconds` | Histogram | `ns` | Destroy 耗时（含锁释放） |
| `hive_object_refresh_errors_total` | Counter | `ns` | Refresh 失败次数 |
| `hive_object_destroy_errors_total` | Counter | `ns` | Destroy 失败次数 |
| `hive_object_halting_timeout_total` | Counter | `ns` | BeginDestroy 超时次数 |
| `hive_stream_connections` | Gauge | `type` | 当前 Stream 连接数（`object` / `host`） |

`result` 取值：`success`、`error_retry`、`error_wrong_node`、`error_wrong_flag`、`error_init_fail`

### 6.2 标准实现指标（仅在使用对应实现时可用）

**`standards/worker/`**

| 指标名 | 类型 | 标签 | 说明 |
|--------|------|------|------|
| `hive_worker_objects` | Gauge | `ns` | 当前对象数量 |
| `hive_worker_objects_total` | Counter | `ns`, `result` | Worker 创建次数（`success` / `init_fail`） |
| `hive_worker_destroy_total` | Counter | `ns`, `reason` | Worker 销毁次数（`migrating` / `idle_kick` / `force_kill` / `shutdown`） |
| `hive_worker_evict_objects_total` | Counter | - | LRU 淘汰对象数量 |
| `hive_worker_dispatch_errors_total` | Counter | `reason` | Dispatch 失败次数（`busy` / `closing`） |

**`standards/worker3/`**（沿用上表的指标名，两种实现的看板可以连续；以下是取值的差异与新增的指标）

| 指标名 | 类型 | 标签 | 说明 |
|--------|------|------|------|
| `hive_worker_objects_total` | Counter | `ns`, `result` | `success` / `init_fail` / `backoff`（写入了退避记录的失败）；三者互斥，之和等于 Init 次数 |
| `hive_worker_destroy_total` | Counter | `ns`, `reason` | 新增 `requested`；未知原因记为 `unknown` |
| `hive_worker_dispatch_errors_total` | Counter | `reason` | `busy` / `closing` / `halting` / `moved` / `backoff` |
| `hive_worker_destroying` | Gauge | - | 正在 Destroy 的对象数 |
| `hive_worker_destroy_waiting` | Gauge | - | 等待 Destroy 名额的对象数 |
| `hive_worker_stuck_total` | Counter | `kind` | 同一个步骤持续执行达到 `StuckThreshold` 的次数；`kind` 为 `init` / `rpc` / `cast` / `stream` / `tick` / `refresh` / `task` / `maintenance` / `begin_destroy` / `bypass_wait` / `destroy`。只告警，不自动处理 |
| `hive_worker_failure_records` | Gauge | - | Init 退避记录数；没有上限，持续增长说明有大量不同的 key 在失败 |

**`standards/lock/`**

| 指标名 | 类型 | 标签 | 说明 |
|--------|------|------|------|
| `hive_lock_duration_seconds` | Histogram | `op` | 锁操作耗时（`acquire` / `release` / `refresh` / `get_holder`） |

**`standards/sweep_lock/`**

| 指标名 | 类型 | 标签 | 说明 |
|--------|------|------|------|
| `hive_sweeplock_pending` | Gauge | - | 当前等待释放的锁 claim 数量 |
| `hive_sweeplock_release_deferred_total` | Counter | `ns` | 因基础设施错误而延迟释放的次数 |
| `hive_sweeplock_retry_total` | Counter | `ns`, `result` | 后台重试释放次数（`discharged` / `error`） |
| `hive_sweeplock_pending_seconds` | Histogram | `ns` | claim 从挂起到被释放的时长 |

**`standards/streammgr/`**

| 指标名 | 类型 | 标签 | 说明 |
|--------|------|------|------|
| `hive_streammgr_streams` | Gauge | `ns` | 当前管理的 stream 数量 |
| `hive_streammgr_reconnect_total` | Counter | `ns` | stream 重连次数 |
| `hive_streammgr_evict_total` | Counter | `ns` | 因空闲超时被淘汰的 stream 数量 |
| `hive_streammgr_send_errors_total` | Counter | `ns` | 消息投递失败次数 |
| `hive_streammgr_send_queue_full_total` | Counter | `ns` | Send 因队列满被拒绝的次数 |

**`standards/hostmgr/`**（host 级连接全局共享，无标签）

| 指标名 | 类型 | 说明 |
|--------|------|------|
| `hive_hostmgr_streams` | Gauge | 当前管理的 host stream 数量 |
| `hive_hostmgr_reconnect_total` | Counter | host stream 重连次数 |
| `hive_hostmgr_send_errors_total` | Counter | 消息投递失败次数 |
| `hive_hostmgr_send_queue_full_total` | Counter | Send 因队列满被拒绝的次数 |

**`standards/naming/`**

| 指标名 | 类型 | 标签 | 说明 |
|--------|------|------|------|
| `hive_naming_discovery_watch_total` | Counter | `prefix` | 已启动的 watch 次数 |
| `hive_naming_discovery_watch_stopped_total` | Counter | `prefix`, `reason` | 已停止的 watch 次数 |
| `hive_naming_discovery_watch_retry_total` | Counter | `prefix` | watch 重试次数 |
| `hive_naming_discovery_entries_updated_total` | Counter | `prefix`, `type` | 节点条目更新次数（`PUT` / `DELETE`） |
| `hive_naming_discovery_active_watches` | Gauge | - | 当前活跃 watch 数 |
| `hive_naming_registry_register_total` | Counter | - | 已启动的注册次数 |
| `hive_naming_registry_register_stopped_total` | Counter | `reason` | 已停止的注册次数 |
| `hive_naming_registry_register_retry_total` | Counter | - | 注册重试次数 |
| `hive_naming_registry_active_registrations` | Gauge | - | 当前活跃注册数 |

`reason` 取值：discovery 为 `context_cancelled` / `max_retries_exceeded`；
registry 为 `context_cancelled` / `etcd_error` / `max_retries_exceeded`。
租约过期不单列 reason——etcd 客户端把它表现为 keepalive channel 关闭，
与其他 keepalive 故障无法区分，统一归入 `etcd_error`。

### 6.3 告警建议

| 场景 | 指标 | 阈值建议 |
|------|------|----------|
| 对象创建过慢 | `hive_object_occupy_duration_seconds` P99 | > 1s |
| 对象数量异常 | `hive_worker_objects` | 超出预期容量 |
| 淘汰频繁 | `hive_worker_evict_objects_total` 增长率 | 根据业务评估 |
| 队列满 | `hive_worker_dispatch_errors_total{reason="busy"}` | > 0 |
| 回调卡死（worker3） | `hive_worker_stuck_total` 增长 | > 0，按日志里的 key 与 kind 人工判断是否 Kill |
| 销毁积压（worker3） | `hive_worker_destroy_waiting` | 持续偏高：调大 `DestroyConcurrency` 或排查慢 Destroy |
| 锁刷新失败 | `hive_object_refresh_errors_total` 增长率 | > 0 需关注 |
| 锁释放积压 | `hive_sweeplock_pending` | 持续 > 0 |

---

## 7. 测试与性能

```bash
make test                      # 全部测试
p=tests/integration make test  # 指定目录
p=dispatcher make lint         # 指定目录 lint
make bench                     # 性能基准
```

| 目录 | 说明 |
|------|------|
| `tests/integration/` | 集成测试：RPC 路由、对象生命周期、一致性、错误处理 |
| `tests/benchmark/` | 基准测试：RPC 性能、对象管理开销、调度性能 |

**静态开销**：Dispatcher 事件循环 1~2 个 goroutine，哈希环 watch 1 个，Metrics 无独立 goroutine。

**每对象开销（标准 WorkerManager）**：1 个 goroutine + 2 个 channel（task / control）。
实测常驻内存约 8~12KB（goroutine 栈 + channel 缓冲），随 `QueueSize` 配置浮动。

**Stream 开销**：server 端每条连接 1 个接收 goroutine（用于解耦阻塞 `Recv()` 与本地 `Close()`、
两段式停止）；client 端 `ClientStream` 本身不启动 goroutine，`Recv()` 由调用方驱动。

详细基准数据见 [tests/benchmark/README.md](tests/benchmark/README.md)。

---

## 8. 文档地图

**怎么用**：看代码注释。`go doc github.com/legamerdc/hive/dispatcher`、
`go doc github.com/legamerdc/hive/core.ObjectI` 等；`hive.go` 的包注释里有 Server/Client 端的最小接入示例。

**为什么这么设计**：看 README。

| 文档 | 内容 |
|------|------|
| [dispatcher/README.md](dispatcher/README.md) | 对象唯一性协商、两段式销毁、锁生命周期、并发边界 |
| [stream/README.md](stream/README.md) | 薄封装边界、连接确认、两段式停止、Object vs Host 路由 |
| [balancer/README.md](balancer/README.md) | 懒连接、属性更新、防抖、对象→节点缓存 |
| [hashring/README.md](hashring/README.md) | 一致性哈希、突然死亡保护、FakeRing |
| [internal/README.md](internal/README.md) | 框架内部工具的存在理由与边界 |
| [standards/README.md](standards/README.md) | 标准实现总览与替换方式 |
| [standards/worker/README.md](standards/worker/README.md) | 每对象一 goroutine、Tick 分片、LRU 淘汰、bypass |
| [standards/worker3/README.md](standards/worker3/README.md) | mailbox 与 manager 循环、关闭流水线、Init 退避、Destroy 并发、Kill 的执行权交接 |
| [standards/streammgr/README.md](standards/streammgr/README.md) | Object 级连接托管、自动重连、TTL 丢弃 |
| [standards/hostmgr/README.md](standards/hostmgr/README.md) | Host 级连接托管、广播 |
| [standards/picker/README.md](standards/picker/README.md) | 四种无状态路由策略 |
| [standards/lock/README.md](standards/lock/README.md) | Redis CAS 锁语义、holder 不透明性 |
| [standards/sweep_lock/README.md](standards/sweep_lock/README.md) | 释放失败重试的安全性论证 |

**并入的独立子包**（可脱离框架单独使用）：

| 文档 | 内容 |
|------|------|
| [algo/README.md](algo/README.md) | 通用算法与数据结构（cache / container / job / utils） |
| [logger/README.md](logger/README.md) | 基于 Zap 的结构化日志库 |
| [svclife/README.md](svclife/README.md) | 服务启停生命周期框架 |
| [standards/naming/README.md](standards/naming/README.md) | 基于 etcd 的服务注册与发现 |
