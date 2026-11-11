# standards 设计

`standards` 是 Hive 各扩展点的**标准实现集合**：`core/` 与 `provider/` 只定义接口，
`standards/` 提供一套开箱可用、且**可以被整体替换**的实现。它不属于框架核心。

本文说明**为什么这么设计**，各 API 的语义、参数与调用约束见代码注释（`go doc`）。

---

## 1. 定位与边界

框架核心（`dispatcher` / `stream` / `balancer` / `hashring`）只依赖 `provider` 中的接口。
`standards` 站在依赖箭头的下游：**核心不 import standards**，因此业务完全可以自带
WorkerManager、锁、节点发现，不引入本目录的任何实现。

**唯一的例外是 `standards/naming`**：`provider.NodeEntryI` 直接内嵌了 `naming.Entry`
（`provider/discovery.go`），所以 naming 的类型定义是编译期必需的。这是有意为之——
naming 本身是一个可独立使用的库（见 [naming/README.md](naming/README.md)），
`Entry` 只是"能注册的东西"这一最小抽象，把它复用到 `NodeEntryI` 上比再定义一份等价接口更划算。

---

## 2. 子包一览

| 子包 | 实现的接口 | 说明 |
|------|-----------|------|
| `worker/` | `provider.WorkerManagerI` | 每对象一 goroutine，附带 Tick 分片调度与 LRU 淘汰 → [worker/README.md](worker/README.md) |
| `worker3/` | `provider.WorkerManagerI` | `worker/` 的重新设计：每对象一个 mailbox（一条队列 + 可合并的标志）、一个只做决策的 manager 循环；有界的关闭流水线、主动关闭、Init 退避、Destroy 并发上限、可接手卡住回调的 Kill → [worker3/README.md](worker3/README.md) |
| `lock/` | `provider.DistributedLockI` | 基于 Redis 的 CAS 锁，holder 值对锁层不透明 → [lock/README.md](lock/README.md) |
| `sweep_lock/` | `provider.DistributedLockI` | 装饰器：Release 因基础设施错误失败时在后台重试直到 claim 解除 → [sweep_lock/README.md](sweep_lock/README.md) |
| `naming/` | 自有的 `DiscoveryI[T]` / `RegistryI[T]` 泛型接口 | 基于 etcd 的注册与发现，可独立于框架使用 → [naming/README.md](naming/README.md) |
| `node/` | `provider.NodeEntryI` | JSON 序列化的标准节点实现 |
| `picker/` | gRPC `balancer.Picker`（经 `balancer.PickerBuilderInit` 注册为 LB policy） | 四种**无状态**路由策略 → [picker/README.md](picker/README.md) |
| `streammgr/` | 无（client 侧工具） | 按 `(ns, objectKey)` 集中托管 `core.ClientStream`，自动重连 + 空闲淘汰 → [streammgr/README.md](streammgr/README.md) |
| `hostmgr/` | 无（client 侧工具） | 按 hostID 集中托管 host 级 `core.ClientStream`，自动重连 → [hostmgr/README.md](hostmgr/README.md) |

`streammgr` / `hostmgr` 不实现任何 `provider` 接口：它们是 client 侧的便利封装，
只消费 `stream` 包暴露的 `Connector`。不用它们不会影响框架的任何保证。

---

## 3. discovery.go / registration.go：泛型具化的薄封装

`naming` 是泛型库（`DiscoveryI[T]`），而 `provider.NodeDiscoveryI` 是非泛型接口——
Go 的泛型实例化**不会**自动满足非泛型接口，两者之间必须有一层适配。
`EtcdNodeDiscovery` 就是这层：内部持有 `naming.DiscoveryI[provider.NodeEntryI]`，
逐个方法转发，不加任何逻辑。

`Copy()` 是这层适配存在的第二个理由：`resolver` 为每个 ClientConn 需要一份**独立 watch 状态、
共享配置**的 discovery，这个语义在 `provider.NodeDiscoveryI` 上表达，由 naming 侧实现。

注册侧没有对应的 `provider` 接口（框架不观测自己的注册状态，见根
[README.md](../README.md) §4.1），因此 `registration.go` 更薄：`EtcdNodeRegistry`
只做类型具化，`NodeRegistration` 直接是 `naming.Registration[provider.NodeEntryI]` 的别名。

---

## 4. 替换任一实现时的契约

替换实现时，**接口注释是规范文本**，README 只说明必须守住的不变量：

- **`WorkerManagerI`**：同一对象的所有 task 必须串行执行；`Init` 成功前不得对外暴露对象；
  同一个对象的 `Destroy` 至多执行一次；`Kick` 必须最终导致 `BeginDestroy → Destroy`，
  否则分布式锁不会被释放。细节与标准实现的取舍见 [worker/README.md](worker/README.md)。
- **`DistributedLockI`**：`Acquire` / `Release` / `Refresh` 必须是 CAS 语义，
  holder 字符串对锁层不透明（格式由 ObjectManager 决定）；返回值必须区分
  "CAS 未命中"（`pass=false`）与"基础设施错误"（`err`）——ObjectManager 对两者的处理完全不同，
  见 [dispatcher/README.md](../dispatcher/README.md) §2。
- **`NodeEntryI`**：`RegisterKey()` 在进程生命周期内不可变；`CreateTimestamp()` 进程内恒定
  （holder 的可重入性依赖它）；`IsMigrating()` 只能单向从 false 变 true。
- **`NodeDiscoveryI`**：`Watch` 每次推送**完整**节点列表而非增量；`Copy()` 返回的实例
  必须能独立 `Watch`。
- **picker**：只影响 client 侧选点，不参与对象唯一性——选错节点由服务端
  `ErrWrongNode` + 重试兜底，因此 picker 的自定义实现不会破坏一致性。

---

## 5. 文档索引

| 文档 | 内容 |
|------|------|
| [worker/README.md](worker/README.md) | 每对象一 goroutine、两条通路、两段式关闭、Tick 分片、LRU 淘汰、bypass |
| [worker3/README.md](worker3/README.md) | 执行模型与状态归属、mailbox、关闭流水线、失败表与退避、Destroy 并发、Kill 的执行权交接、不变量与已知限制 |
| [picker/README.md](picker/README.md) | 四种无状态路由策略、hostID 定向、错误语义 |
| [lock/README.md](lock/README.md) | Redis CAS 锁语义、holder 不透明性 |
| [streammgr/README.md](streammgr/README.md) / [hostmgr/README.md](hostmgr/README.md) | client 侧连接托管 |
| [naming/README.md](naming/README.md) | etcd 注册与发现（可独立使用） |
| [../dispatcher/README.md](../dispatcher/README.md) | 对象唯一性协商、锁生命周期、两段式销毁 |
| [../balancer/README.md](../balancer/README.md) | 有状态 balancer 与懒连接机制 |
