# lock 设计

`standards/lock` 是 `provider.DistributedLockI` 的 Redis 实现，为 Hive 的对象唯一性
协商提供底层的原子存取能力。

本文说明**为什么这么设计**。各 API 的具体语义、参数与调用约束见代码注释（`go doc`）。

---

## 1. 职责边界：只做原子存取

这一层**不解析 holder、不生成 holder、不判断节点是否活着、不决定能不能接管**。
它只回答一个问题：在给定的前置条件下，这次写入是否发生了。

所有策略都在上层：holder 的格式化/解析在 `dispatcher/object_manager.go` 的
`formatHolder` / `parseHolder`，接管条件（节点是否已下线、是否处于突然死亡宽限期）
在 `Occupy`。见 [dispatcher/README.md](../../dispatcher/README.md) §2。

---

## 2. 三个写操作都是 CAS，都用 Lua

| 操作 | 前置条件 | pass=true | pass=false |
|------|----------|-----------|------------|
| `Acquire` | 存储值 == `oldHolder`（key 不存在归一化为 `""`） | 已写入 `newHolder` 并设置 TTL | 当前值与预期不符，竞争失败 |
| `Release` | key 不存在，或存储值 == `holder` | 锁已不属于该 holder | key 存在且属于别人，无权删除 |
| `Refresh` | 存储值 == `holder` | TTL 已续期 | 锁已易主或已消失 |
| `GetHolder` | — | 返回原始值，key 不存在返回 `""` | — |

"读 → 判断 → 写"必须在一次往返内完成。拆成 `GET` + `SET` 的话，两个节点可以同时读到
同一个旧值，各自认为自己赢了竞争，唯一性保证当场失效。Lua 脚本在 Redis 中单线程执行，
把这三步压成一个不可分割的操作。

`GetHolder` 是唯一不用脚本的：单条 `GET` 本身就是原子的，套一层脚本只会增加开销。

---

## 3. Acquire 的 oldHolder 语义

- **空串** = 期望这把锁当前无人持有（首次获取）。脚本把"key 不存在"归一化成 `''`
  再比较，因此"首次获取"和"上一次读到空"走的是同一条路径，调用方不需要分情况处理。
- **非空** = 期望据此接管（steal）：调用方把**刚刚读到的原始值**原样传回来。这样
  "读 holder → 判断能不能接管 → 写入"三步之间若有人抢先，CAS 会失败并让调用方回落，
  而不是覆盖别人的锁。

判断"能不能接管"完全是上层的事。锁这一层看到的只是两个字符串是否相等。

---

## 4. Release 的幂等性

**key 已不存在也返回 `pass=true`。** `Release` 的语义是"确保这个 holder 不再持有这把锁"，
锁已经消失（TTL 到期、被接管后又释放）时这个目标已经达成。如果这里返回 `false`，
调用方——特别是 [sweep_lock](../sweep_lock/README.md) 的后台重试——会把一件已经完成的事
当成失败，永远重试下去。

`pass=false` 只留给一种情况：key 存在，但值不是你的。锁已经易主，你没有权利删。

---

## 5. holder 在这一层是不透明字符串

`RedisLock` 只做整串的存取与相等比较，从不切分、从不生成。这条边界带来两个直接后果：

1. **格式可以自由演进。** holder 现在是 `{registerKey}_{createTimestamp}`；换成别的编码
   不需要动锁的实现，也不会出现两处解析逻辑对不上的经典故障。
2. **含下划线的 registerKey 也能原样存取。** 分隔逻辑集中在 `parseHolder` 一处，它用
   **最后一个**下划线切分；如果锁这层也自作聪明地解析一次，就会多出一处需要同步维护的
   约定，而它出错时的表现是"锁被误判为别人的"——极难排查。

---

## 6. pass=false 与 err 的区别

这是调用方最需要分清的一组返回值。

| 返回 | 含义 | 结果确定性 | 调用方反应 |
|------|------|------------|------------|
| `pass=false, err=nil` | 竞争输了 / 锁已易主 | **确定**：后端一切正常，只是条件不满足 | 让出：`Occupy` → `ErrWrongFlag`；`Refresh` → 记指标告警 |
| `err != nil` | 基础设施故障 | **不确定**：命令可能已经生效 | 重试或降级：`Occupy` → `ErrRetry`；`Release` → 交给 sweep_lock 后台重试 |

把两者压成一个 bool，调用方就无法区分"别人赢了"和"我不知道发生了什么"，而这两种情况
的正确反应恰好相反：前者应当立刻放弃并把请求路由走，后者必须保留重试的义务。

---

## 7. key 形态与两条硬约束

key 为 `{prefix}:{ns}:{objectKey}`。`prefix` 由 `New` 传入，用于在同一个 Redis 实例上
隔离不同集群或环境。

**TTL 按整秒下发。** `int64(expire.Seconds())` 会把亚秒级的 expire 截断成 0，而 0 在
Redis 里的两种含义都不是调用方想要的：`SET ... EX 0` 会被直接拒绝，`EXPIRE key 0` 则会
立即删除这把锁。锁 TTL 本来就是小时量级（dispatcher 默认 24h），这里不做额外兜底——
**调用方不要传亚秒级 TTL**。

**`DistributedLockI` 不接受 context**，实现内部一律使用 `context.Background()`。
超时必须由传入的 `redis.UniversalClient` 自带（拨号/读/写超时），否则一次后端不可用
会把调用方的 worker goroutine 无限期挂住。这条约束同时也是
[sweep_lock](../sweep_lock/README.md) 的 `Close` / `Flush` 无法取消在途调用的根因。
