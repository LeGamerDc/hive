# hashring 设计

`hashring` 回答一个问题：**某个 routeKey 属于哪个节点**。它把节点发现推来的列表变成一致性哈希环，
并额外维护"刚刚突然消失的节点"这份记录，供分布式锁的接管判断使用。它不做路由动作，只提供判断依据。

本文说明**为什么这么设计**。各 API 的具体语义、参数与调用约束见代码注释（`go doc`）。

---

## 1. 确定性是第一约束

集群里每个节点、以及每个客户端的 balancer，都各自独立地构建这个环。只要有一处算出不同的结果，
请求就会永远送到会返回 `ErrWrongNode` 的节点上。因此环的构建必须是**输入相同则输出逐位相同**的纯函数。

框架现直接复用 [algo/container/hashring](../algo/container/hashring/README.md)，协议标识为
`xxhash64-framed-v2`。默认每单位权重 **512 个虚拟节点**，查询二分找第一个 `>= hash`
的位置并在环尾回绕。节点身份始终取 `RegisterKey`。

```text
vnode = xxHash64("hive/hashring/v2/node\x00" || LE64(len(key)) || key || LE64(i))
query = xxHash64("hive/hashring/v2/key\x00" || routeKey)
i in [0, 512 * weight)
```

长度和序号使用固定 8 字节小端编码，节点名称不会与副本序号拼接混淆。序号不乘副本总数，
提高副本数或单个节点权重时，已存在的点位置保持稳定。节点名按字典序排序；hash 相同时
字典序最小的节点获胜，从而不受 map 遍历顺序影响。64 位 hash 大幅降低偶然碰撞概率，
`Diagnostics()` 仍报告丢弃点和每节点实际份额，不能把碰撞视为绝对不可能。

存储采用 `[]uint64` hash 与节点下标数组，最多 65536 个节点时每点 10 字节，
更大规模使用 32 位下标、每点 12 字节。节点值集中存储，点数组不含指针。
长 routeKey 查询也不分配临时字符串；单节点查询直接返回唯一值。

服务端和两种 Ketama picker 都读取可选的 `provider.NodeWeightI`。未实现该接口或返回零
均按权重 1 处理；`standards/node.Node.Weight` 的 JSON 字段会随发现同步。
已发布的权重应视为不可变，更新时通过新快照发布。客户端和服务端必须使用相同的成员、权重
和副本配置，见 [balancer/README.md](../balancer/README.md) §7。

同一成员及权重下，`Rebind` 只创建新的值表，复用只读拓扑。服务端节点元数据更新、客户端
SubConn 状态变化因此不再重新生成和排序虚拟点；旧 Picker 的值表仍保持独立。
`Diagnostics()` 返回算法、指纹、名义/实际点数、点存储字节数与各节点的权重/点数/弧长份额。
框架每次实际构建拓扑后，通过全局 logger 打印一行 Info 级别的 `hashring built` 日志，
包含算法、环指纹、节点数、副本数、名义/实际点数、碰撞数、点存储字节数和构建耗时。
`Rebind` 只复用拓扑，不打印构建日志；hashring 不单独注册 Prometheus 指标。

本次协议变更按**全量停服更新**部署：新旧环映射不同，所有服务端和客户端应一起更新，
没有保留双环兼容路径。完整实测见 [优化结果](../tests/benchmark/ketama/IMPLEMENTATION.md)。

---

## 2. Migrating：出环，但留在 hostMap

`newRing` 对每个节点做两件不同的事：

```
hostMap[k] = node                      // always
if !node.IsMigrating() { ringMap[k] = node }   // ring excludes migrating
```

出环是迁移隔离的全部机制：不在环上就不会被哈希到，新对象自然不再落到它头上，而它已经持有的对象
继续正常服务，直到自己被销毁或被 kick。

留在 `hostMap` 则是为了让 `HostExist` 仍然认得它。`HostExist` 服务于锁接管判断
（见 §3），语义是"这个节点还活着吗"而不是"这个节点还接新对象吗"。正在优雅下线的节点显然还活着，
它持有的锁绝不能被别人抢走。两个 map 的分工正是"能否接新对象"与"是否存活"两个问题的分离。

---

## 3. 突然死亡保护

节点优雅下线时会先 `SetMigrating()`、把对象逐个销毁并释放锁；**进程被 kill / 机器宕机时不会**，
锁会留在锁服务里直到 TTL 过期。如果对端一发现它从列表里消失就立刻抢锁，会踩到两类风险：
崩溃节点其实只是短暂闪断、马上就回来；或者它正在重启，重启后自己就能凭稳定的 holder 值自愈。

`newRing` 因此维护 `suddenDeath map[registerKey]deadline`：

| 规则 | 代码依据 |
|------|----------|
| 触发条件：上一轮在 `hostMap` 里、这一轮不在，**且**上一轮的 `IsMigrating()` 为 false | `newRing` 第二个循环 |
| 窗口：`now + suddenDeathProtect`，即 **15 秒** | `hashring.go` 常量 |
| 跨轮继承：未过期（`now < deadline`）且仍未回来的记录原样带到新一轮 | `newRing` 第一个循环 |
| 节点重现即清除：新 `hostMap` 里出现了这个 key 就不再继承 | 继承循环里的 `if _, ok := hostMap[k]; !ok` |

**跨轮继承是必需的**，不是优化。记录只在"消失的那一轮"生成；如果不继承，下一次环更新
（节点变更频繁时可能只隔几秒）就会把它抹掉，15 秒的窗口形同虚设。

**Migrating 节点消失不触发保护**：它是优雅下线，锁已经在 Destroy 里释放了，没有等待的理由。

**已接受的观察边界：** 上述判断依据实际建成的相邻两份环。Discovery 快照和本包的建环任务都可能
合并中间状态：遗漏 migrating 可能把正常下线误判为异常消失；遗漏节点出现或同 key 实例替换，
也可能漏记保护。前者主要影响残留锁的接管等待，后者还受创建时间等接管条件限制，但不等于无风险。
当前接受这一取舍，不增加逐事件跟踪、节点克隆或额外观察状态；只保证最终成员视图收敛，
不保证变化历史完整。Discovery 的批次合并和重同步边界见 [naming 设计](../standards/naming/README.md)。

### 与 `checkHostDown` 的配合

`dispatcher/object_manager.go` 的 `Occupy` 想接管别人的锁时，要同时满足两个条件：

```
checkHostDown(hr, holderRegKey, holderTs)   &&   !hr.IsSuddenDeath(holderRegKey)
       │                                                │
       │  !HostExist(rk, ts)                            │  not within the 15s
       │  && now - ts > 15                              │  grace window after
       │                                                │  it vanished
       ▼                                                ▼
"the holder instance is gone from my view,       "and it did not just vanish
 and it is not a freshly registered node          a moment ago"
 my view has not caught up with yet"
```

两个条件防的是**两个方向的时间差**：

- `checkHostDown` 里的 `now - ts > suddenDeathWindow` 用的是持有者的**创建时间戳**，
  防的是"对方刚注册、我的节点发现还没同步到"——此时 `HostExist` 会返回 false，
  但它其实活得好好的。时间戳这一项把这类误判挡在门外。
- `IsSuddenDeath` 防的是"对方刚消失"，给出 15 秒让它自己回来，
  同时避免全集群在同一瞬间对同一批锁发起抢占。

两处的 15 是**两个独立常量**（`hashring.suddenDeathProtect` 与
`dispatcher.suddenDeathWindow`），值相同但语义不同：一个是消失后的宽限期长度，
一个是注册后的静默期长度。修改其中之一不应假设另一个会跟着变。

完整的 Occupy 判定见 [dispatcher/README.md](../dispatcher/README.md) §2。

---

## 4. HostExist 为什么要带时间戳

```go
func (r *ring) HostExist(registerKey string, registerTs int64) bool {
    host, ok := r.hostMap[registerKey]
    return ok && host.CreateTimestamp() == registerTs
}
```

`RegisterKey` 在节点重启后通常不变（同一个服务实例名 / 同一个 IP:Port）。只比对 key 的话，
"崩溃后重启回来的新进程"和"崩溃前那个持有锁的老进程"无法区分——而这两者的正确处理完全相反：
老进程的锁应该被接管，新进程的锁不该被碰。

`CreateTimestamp` 在节点运行期内不变、重启后必变，把 `(RegisterKey, CreateTimestamp)` 当作
节点**实例**身份，这个歧义就消失了。这也正是分布式锁 holder 编码成
`{registerKey}_{createTimestamp}` 的原因——两处用的是同一个身份定义。

---

## 5. 本节点永远在环上：一个刻意的缺口

`newRing` 无条件把 `me` 加进 `hostMap`，并在其未迁移时加进环，**不检查自己是否还在
discovery 推来的列表里**。

这样做是因为反过来更危险：节点注册与 watch 之间存在竞态，启动初期或 etcd 抖动时，
推来的列表短暂不含自己是正常现象。若据此自我隔离，正常运行的节点会周期性地拒绝所有本该属于它的请求。

代价是一个真实的缺口：**网络分区但进程仍存活的节点永远不会自我隔离**。它继续认为
自己在环上、继续持有对象；而分区另一侧在 15 秒宽限期后接管这些对象的锁——双实例。

框架的应对不是在环里加检测，而是把它变成**文档化契约**：服务进程必须在自身向 etcd 的注册
keepalive 失败时立刻调用 `Dispatcher.Close()`。理由是自身注册状态这个信号，注册方比哈希环
准确得多——哈希环只能看到"列表里没有我"，无法区分是分区还是同步延迟。详见根
[README.md](../README.md) §4.1。

---

## 6. 更新通道：容量 1 + 合并 + 阻塞发送

```
discovery updates ──▶ watch()  ──▶ doLast.Do(rebuild)  ──▶ updateChan (cap 1) ──▶ ObjectManager
                       (never       (coalesce bursts,        (blocking send
                        blocks)      keep the newest)         from the doLast worker)
```

三个选择互相咬合：

**`last.Last` 合并**：节点批量变更时 `updates` 会连续来若干次，`Do` 覆盖尚未执行的任务，
只保留最后一次重建。它保证最终拓扑收敛，但可能丢失 sudden-death 判断所需的中间状态，见 §3。

**阻塞发送而非丢弃**：`select` 加 `default` 的丢弃语义在这里恰好是反的——被丢掉的是**最新**的环，
留在 channel 里的是旧的。阻塞发送保证消费者恢复读取后最终收到最新环；期间仍可能先收到旧环，
并不保证每次读取都已经是最新状态。

**阻塞发生在 doLast 的 worker goroutine 里，不在 `watch()` 里**，因此它不会反压 discovery 的
updates channel。阻塞期间新到的更新照样被 doLast 合并成一个待执行任务，不会堆积。
`ctx.Done()` 分支保证停机时这个 worker 不泄漏。

**容量 1**：`New` 里初始环是直接送进 channel 的，此时还没有消费者，所以容量必须 ≥1；
而合并 + 阻塞已经保证不丢最新值，容量再大也没有收益。

`Stop()` 取消的是内部派生的 ctx，因此调用方不必为了停掉 watch 而取消父 ctx。

---

## 7. FakeRing

`NewFakeRing` 返回一个只保留 `GetMyHost()`、其余查询全部为空的环：`GetHostByKey` 恒返回 `""`，
`HostExist` 恒 false，`IsSuddenDeath` 恒 false。

它是**停机开关的最小实现**。Dispatcher 的 ctx 取消后，ObjectManager 把当前环替换成 FakeRing，
于是 `Occupy` 的路由检查 `hr.GetHostByKey(routeKey) != me.RegisterKey()` 恒成立，
所有新对象一律 `ErrWrongNode`——停机期间不会出现"边关边建"。

选择换掉一个字段，而不是给 ObjectManager 加一个 `shutdown` 标志再在各处补分支：
关停语义因此只存在于一个地方，`Occupy` 的判定逻辑保持单一形态。
保留 `GetMyHost()` 是因为 `Occupy` 与日志仍需要本节点身份。
