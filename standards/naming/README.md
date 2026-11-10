# naming 设计

`standards/naming` 是基于 etcd 的服务注册与发现库：Registry 用租约把一个 `Entry` 持续写在 etcd 上，
Discovery 用 watch 把某个前缀下的 `Entry` 全量投递给使用方。它复用 `last.Last` 合并投递，
可以脱离 Hive 框架单独使用。

本文说明**为什么这么设计**，API 语义见代码注释（`go doc`）。

---

## 1. 定位与分层

单一包，按职责分文件：`types.go`（`Entry` 与共用超时常量）、`discovery.go`、`registry.go`、
`metrics.go`。Discovery 与 Registry 各自带着自己的接口、错误与 Option，两边不共享除 `Entry` 外的类型。

```
      writer side                            reader side
+-----------------------+           +--------------------------+
| RegistryI[E].Register |           | DiscoveryI[E].Watch      |
|   -> Registration[E]  |           |   -> []E, <-chan []E     |
|   lease + keepalive   |           |   get + watch + retry    |
+-----------+-----------+           +------------+-------------+
            | put with lease                     ^ watch by prefix
            v                                    |
      +--------------------- etcd ---------------------+
```

**职责边界是「一个 key」对「一段前缀」**：Registration 只管自己那一个 key 的存活，
Discovery 只管把前缀下的集合投出去。两者之间没有任何进程内耦合——同一进程既注册又发现时，
自己的注册也要通过 etcd 绕一圈才被自己看见。

**泛型而非 `any`**：`DiscoveryI[E Entry]` / `RegistryI[E Entry]` 让调用方直接拿到具体类型
（`[]*ServiceEntry`），省掉每个使用点的类型断言。代价是 Discovery 需要一个 `Unmarshaller[E]`
把 etcd 的 `(key, value)` 还原成 `E`——value 的编码由使用方决定，本包不规定。

---

## 2. Discovery：全量投递

`Watch` 返回 `(entries []E, update <-chan []E, err error)`：先同步给一份当前快照，之后每次变化
从 channel 收到**完整列表**，而不是增量事件。全量投递允许使用方跳过中间更新后，
仍从最后一次快照恢复正确的当前成员视图；它不保证保留状态变化历史。这直接支撑了两个实现决策：
**watch 循环非阻塞**（`updateCh` 容量 8，由 `last.Last` 串行发送，慢消费者的中间快照会被合并，
但始终保留最新待发送快照，不会让内存无界增长）；**重连后无条件补一次全量**。
普通事件与重连快照共用同一个 Last，避免旧快照在重连后倒灌；watch 仍运行时，消费者恢复读取
就能收敛到最新状态，即使之后没有任何新事件。

包内维护一个 `entryMap`，watch 事件只改这个 map，提交发送任务前在 watch goroutine 内拍平成
新的 slice；异步发送不读取 map。退出时先取消阻塞的发送，再通过同一个 Last 串行关闭 channel，
防止发送与关闭竞态；停止或重试耗尽后不再保证投递剩余快照。

**已接受的历史丢失边界。** Last 会合并中间快照；同一个 WatchResponse 也只在全部事件应用后
生成一次快照；本层重连 Get 则只恢复当前状态。因此，消费者不能把快照流当作完整事件日志。
Hashring 本身也通过 Last 合并建环，可能进一步跳过中间状态；两层合并均不保证完整历史：

| 被遗漏的事实 | sudden-death 判断可能受到的影响 |
| --- | --- |
| 已知 normal 节点在删除前进入 migrating | 假阳性：正常下线被记为异常消失 |
| 节点在两份快照之间出现又消失，或同 key 换成新实例再消失 | 假阴性：没有生成应有的保护 |
| 已有保护的节点重现后再次消失 | 可能沿用第一次消失的期限，提前结束保护 |

假阳性会错误增加保护，延长旧锁仍残留时的接管等待；锁已正常释放时不必等该保护。
假阴性需要相应的关键状态被遗漏，实际接管还受 holder、创建时间与 CAS 等条件限制，
但“创建满 15 秒”的保护不能替代“消失后 15 秒”的保护。

当前接受这一取舍，保留快照协议与 Last，不增加事件历史机制。若未来需要严格的转换保留，
应一起设计事件批次、重同步与过载语义；仅删除 Last 无法补回同批合并或重同步丢失的历史。

### 2.1 重试与 revision 续接

watch channel 关闭（etcd 断开、compact、服务端出错）后进入重试循环：

```
watch(rev+1) ---- channel closed ----> ctx cancelled? --yes--> stop (context_cancelled)
     ^                                      |no
     |                                      v
     |                              backoff(attempt)
     |                                      |
     |                                      v
     |                              Get(prefix)  --err--> attempt++, latestErr=err
     |                                      |ok             (stop if > MaxAttempts)
     +---- rev = getRev, rebuild map, push full list
```

三个要点：

**1）重连必经 Get，不直接续 watch。** 断开期间可能发生 compact，旧 revision 已不可用；先 Get
拿到当前快照与 `Header.Revision`，再从 `rev+1` 开始 watch，既避开 compact，也保证 Get 与 watch
之间不漏事件——etcd 的 revision 全序，这个衔接是精确的。

**2）只有 Get 失败才累加 attempt。** watch 断开本身不算失败——它可能只是一次正常的连接迁移。
Get 一成功就回到外层循环，计数重新从 1 开始，所以长期运行中偶发的断开不会逐渐耗尽 `MaxAttempts`。
默认策略是**无限重试**（`MaxAttempts: 0`）+ 指数退避封顶 10s：服务发现断掉通常比慢一点更糟。

**3）重试期间不打断使用方。** `Watch` 早已返回，没有地方能同步抛错；重试中的错误存进 `Err()`
供轮询，并打点到 metrics。使用方能观察到的终止信号只有一个：`update` channel 被关闭。

### 2.2 一次性使用与 Copy

`Watch` 用 `atomic.Bool` CAS 保护，重复调用返回 `ErrAlreadyWatching`。这不是防御式编程，
而是因为一个 `EtcdDiscovery` 实例只持有一份 `cancel` 与一份 `latestErr`：允许并发 Watch
就得引入一层实例内的会话管理，而那正是 `Copy()` 用一行代码解决的事情——它复制 client、前缀、
unmarshaller 与 options（**共享配置**），但 watch 状态全是零值（**独立状态**）。

`Stop()` 只是调用 `Watch` 时保存的 `cancel`，因此**必须在 `Watch` 之后调用**；之前调用是 no-op。
Stop 与外部 ctx 取消走同一条路径，语义完全一致，metrics 里也记为同一个 reason。

---

## 3. Registry：租约与状态机

`Register` 成功后返回一个 `Registration[E]`，背后是一个持续续租的 keepalive goroutine。

**首次注册用事务，重试注册用直接 Put。** 首次用 `Txn(CreateRevision(key) == 0)` 保证 key 尚不存在，
否则返回 `ErrAlreadyRegistered`——这是「同一个服务实例被启动两次」的检测点。而 keepalive 失败后的
重注册**故意不做**这个检查：此时旧租约要么已过期（key 已被 etcd 删除）、要么就是自己的，
再判一次「已存在」只会让本该自愈的场景永久失败。

任何一步失败都会 `Revoke` 刚申请的租约，避免留下没人续期、要等满 TTL 才消失的孤儿租约。
`Revoke` 用独立的 `context.Background()` + 短超时，因为触发清理的往往正是原 ctx 超时或取消。

### 3.1 Registration 状态机

```
  Register() ok
       |
       v
  +---------+  keepalive failed, RetryPolicy != nil  +----------+
  | Active  | -------------------------------------> | Retrying |
  |         | <------------------------------------- |          |
  +----+----+            re-register ok              +-----+----+
       |                                                   |
       +------------------------+--------------------------+
                                |
    Stop() / ctx cancelled / MaxAttempts exceeded / RetryPolicy == nil
                                v
                           +---------+
                           | Stopped |  doneCh closed, lease revoked
                           +---------+
```

状态用 `atomic.Int32` 表示，只由 keepalive goroutine 写、其他方法只读，因此不需要额外加锁。
`Stopped` 是终态：`doneCh` 关闭、租约回收、metrics 计数落地。

**`RetryPolicy` 默认为 nil，即不重试。** 刻意的保守默认：重注册意味着「这个 key 短暂消失过，
现在又回来了」，对依赖唯一性的上层而言，快速失败并让编排系统重启进程往往比自动复活更安全。
需要自愈的场景显式传 `WithRetry`。

### 3.2 Update 的三种行为

`Update` 与 keepalive 循环是**并行**的两条路径，不通过 channel 排队，因此任一侧失败都不影响另一侧。
它在三个状态下的行为不同：

| 状态 | 行为 | 返回 |
|------|------|------|
| Active | 先更新内存中的 entry，再用当前 leaseID 直接 Put | `nil` 或 etcd 错误 |
| Retrying | 只更新内存 entry，重注册成功后自动带上新值 | `ErrRetrying` |
| Stopped | 不做任何事 | `ErrRegistrationStopped` |

关键点：**内存中的 entry 先于 etcd 写入更新**。Update 表达的是「最新期望状态」，即使这次 Put
结果未知，后续重注册也不应该回退到旧值。`ErrRetrying` 因此是**信息性的而非失败性的**——
数据已被接受，只是还没落到 etcd；它与 `ErrRegistrationStopped` 的区别就是「会自动收敛」与「不会了」。

---

## 4. 错误设计：终态与可重试

| 错误 | 性质 | 使用方该做什么 |
|------|------|----------------|
| `ErrAlreadyRegistered` | **终态**，Register 返回 | 说明 key 被别的进程占着，重试无益；应当报警或换 key |
| `ErrInvalidArgument` | **终态**，参数错误 | 修代码 |
| `ErrKeyMismatch` | **终态**，Update 的 entry 换了 key | 修代码；Registration 与 key 是一对一绑定的 |
| `ErrRegistrationStopped` | **终态**，注册已结束 | 需要的话重新 Register |
| `ErrAlreadyWatching` | **终态** | 用 `Copy()` 拿一个新实例 |
| `ErrRetrying` | **可收敛**，见 §3.2 | 通常可以忽略 |
| `ErrKeepaliveFailed` | **可重试**，出现在 `Err()` 里 | 由 RetryPolicy 决定是否自愈 |

分界线是「重试有没有意义」：`Register` 返回的错误都是终态，由调用方决定要不要再来一次；
进入 keepalive 之后的错误则统一走 `Err()` + RetryPolicy，不再向调用方同步抛出。

**租约过期不单列一种错误。** etcd 客户端把租约失效表现为 keepalive channel 被关闭，
与网络中断、etcd 重启在客户端侧无法区分，因此统一归入 `ErrKeepaliveFailed`
（对应 stop reason `etcd_error`）。真要区分得去查 etcd 侧的日志。

注意 `Err()` 的语义是「最后一次失败的原因」而不是「结束的原因」——主动 `Stop()` 或 ctx 取消时
它被清成 `nil`，因为那不是故障。判断结束原因的正确姿势：等 `Done()`（或 update channel）关闭，
再读 `Err()`。

---

## 5. 并发安全约定

所有公开方法都是并发安全的，内部按不同粒度选用了三种同步手段：

| 保护对象 | 手段 | 理由 |
|----------|------|------|
| `watching`（Discovery）、`state`（Registration） | `atomic` | 单个标志位，读多写少，且写方唯一 |
| `entry` / `leaseID` 与 etcd 操作（Registration） | `sync.Mutex` | 二者必须一起改；同时把 etcd 调用圈进临界区，避免 client 内部竞态 |
| `latestErr` | `sync.RWMutex` | 读（`Err()`）可能被高频轮询 |

停止控制**统一走 context 取消**：`Stop()` 就是调用内部保存的 `cancel`，与使用方自己取消 ctx
走同一条路径。只有一套退出逻辑，也就不存在「两种停止方式行为不一致」的问题。
`entryMap`（Discovery）则完全不加锁：它只被 watch goroutine 访问，投出去的是拍平后的新 slice。

---

## 6. Metrics

指标清单见根 [README.md](../../README.md) §6.2，这里只说命名与标签为什么这么切。

**指标名分三段：`hive` + 子系统 + 名字。** 全仓所有指标共用 `hive` 这个 namespace，
naming 又拆成 `naming_discovery` 与 `naming_registry` 两个 subsystem，因此完整名形如
`hive_naming_discovery_watch_total`、`hive_naming_registry_register_total`。
Prometheus 的 namespace/subsystem 只是拼接前缀，抓取端看到的**永远是拼好的全名**——
写告警规则、配面板时不能用代码里那个裸的 `Name` 字段。

**Discovery 的指标全部带 `prefix` 标签。** 一个进程通常同时发现多个服务，不区分前缀的话
「watch 在重试」这类指标定位不到是哪个依赖出了问题。prefix 的基数等于本进程依赖的服务数，
有界，可以安全地做标签。

**Registry 的指标全部不带标签。** 一个进程注册的 key 通常只有 1 个，而 key 本身往往含实例 id
（IP、端口、uuid），拿它做标签会造成基数爆炸。要定位到具体实例日志里有 key，指标只需回答
「有没有在掉线」。

**停止类指标带 `reason`。** `hive_naming_discovery_watch_stopped_total` 与
`hive_naming_registry_register_stopped_total` 是最重要的两个信号——它们递增就意味着
一路发现或一条注册**永久结束**了，而 reason 直接区分「计划内」（`context_cancelled`）
与「计划外」（`max_retries_exceeded` / `etcd_error`）。告警只需盯后者。

指标在 `init` 时通过 `promauto` 注册到默认 registry，使用方不需要任何配置。naming 在标准实现中的
位置、框架侧 `provider` 如何使用它，见 [standards/README.md](../README.md)。
