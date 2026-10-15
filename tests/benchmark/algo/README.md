# algo 历史审计（不含 hashring）

审计日期：2026-10-15。被审计生产源码：`efe4c0a`。
环境：Apple M2 / darwin arm64 / Go 1.27.2；module 声明 Go 1.26。

五项修复与优化的实际状态见 [实际实现与验证](IMPLEMENTATION.md)。
KeyJob 最终采用整数/string 编译期约束，先前的运行时校验候选保留在
[设计讨论记录](DESIGN_OPTIONS.md) 中。
下文和 `results/` 中未带 `implemented-` 或 `lifecycle-` 前缀的记录保留审计时的结论；“当前实现”“原型”
均指 `efe4c0a` 基线及当时的测试原型，不代表后续修改后的源码。实验阶段冻结旧实现为
legacy 对照，并测量实际新实现；提交前已移除新增的审计测试和基准辅助代码。

本轮检查 `lru`、`concurrenthashmap`、`ringbuffer`、`keyjob`、`last`、`ch`、
`panicwrap`、`syncx` 八个包。主 agent 检查任务/同步工具及实际调用方，独立验证
subagent 设计并执行容器模型测试、内存实验和对照 benchmark，并复核 syncx 竞态。

**审计阶段没有修改生产实现。** 当时使用 `algo_audit` build tag 的临时测试，
其中缺陷断言在基线源码上失败，原始输出仍保留。临时测试现已删除；修复后的
syncx、Last、LRU 和字符串 hash 验证保留为正式回归，KeyJob 保留编译负例检查。
本文保存历史证据，当前可执行的验证命令见 [IMPLEMENTATION.md](IMPLEMENTATION.md)。

## 结论与优先级

| 优先级 | 组件 | 发现 | 性质与影响范围 |
|---|---|---|---|
| P1 | syncx | Done 使用过期的“计数归零”判断关闭完成信号 | 合法并发调用即可触发；Wait 提前成功，worker 正常清理路径可能提前 Destroy |
| P2 | keyjob | `K=any` 的合法 nil 键经过 list 装箱后断言失败 | Dispatch 成功后后台 panic，进程退出；仓库当前未发现生产调用方 |
| P2 | keyjob | NaN / 动态不可哈希 key 未在入口拒绝 | NaN 丢任务并卡住关闭；slice key 在调度器 panic；属于输入约束/防御缺口 |
| P2 | last / VipLast | 任务 Goexit 后 worker 标记不复位 | 后续任务永久不执行；需任务主动/间接调用 Goexit，未发现仓库现有生产触发路径 |
| P2 | syncx | End 在 Begin 前调用不封闭窗口 | 与 End API 承诺及 README 状态机不一致；之后 Begin/Inc 仍成功 |
| 优先优化 | concurrenthashmap | FNV 低位分片对大小写变体严重偏斜 | 不丢值，但分片并发退化；依赖 key 分布和桶数 |
| 优先优化 | lru | container/list 节点与 entry 分离分配 | typed-node 原型在保留严格 LRU/锁语义时节省内存和分配 |
| 按需增强 | keyjob | 入口有界、总积压无界；每任务链表/调度分配较多 | 文档已说明，不作为新发现的契约漏洞；慢任务下有资源耗尽风险 |

这里的 P1/P2 表示修复优先级，不是 CVSS 或已证实的外部安全漏洞等级。

## 1. ScopedWaitGroup：提前完成的逻辑竞态

位置：`algo/utils/syncx/waitgroup.go:173–190`。

最小交错：

1. 已接受任务 A；A 调用 Done，原子计数从 1 减到 0，随后在 `mu.Lock()` 前暂停。
2. 窗口仍开着，新任务 B 调用 Inc 成功，把计数加回 1。
3. 另一个调用方 End，然后 Wait 发现计数为 1，创建 `drained` 并等待。
4. A 的 Done 恢复，只检查 `drained != nil`，直接关闭它。
5. Wait 返回 nil，但 B 还没有 Done。

问题在于锁前观察到的 0 不代表锁内仍然为 0。所有字段访问本身有锁/原子保护，
因此 `-race` 不会自动指出这种逻辑竞态。

受控交错测试只利用内部 mutex 暂停 A，不修改任何生产状态；Inc、End、Wait、Done
全部通过公开方法执行。`-race -count=100` **100/100 次复现** Wait 返回 nil 且 pending=1，
没有 DATA RACE 报告。这是可发生交错的证明，不是线上触发概率的估计。

实际调用链：`standards/worker/manager.go` 的 TryExecute 使用 `bypass.Do`；
`standards/worker/worker.go` 的 cleanup 先 closeBypassAndWait，随后 destroyManaged。
因此可以出现仍有 bypass 业务代码执行时开始 Destroy。没有宣称已复现完整业务对象损坏。

最小修复方向：在持锁后再次检查当前 `pending.Load() == 0`，再关闭 drained。
另一种更简单的实现是将计数和完成信号统一放在 mutex 内，需要再评估热路径代价。

临时 Go overlay 中仅加入上述重新检查，并让 End 无条件进入 waitEnded；原生产文件未动。
两项 syncx 复现测试在 overlay 下 `-race -count=100` 通过，syncx 和 standards/worker
的完整现有 race 测试也通过。该实验支持修复方向，不等于已完成生产修复。

另外，零值直接 End 后，Wait 实际返回 ErrWaitNotEnded，后续 Begin/Inc 仍成功。
这违反 End 注释“返回后 Inc/Do 不再接受工作”和 README 的永久终态说明。

## 2. KeyJob：键类型边界与积压

### 键类型

位置：`keyjob.go:157` 的 map 查找、`:161/:176` 的 readyKeys 装箱、`:187` 的 `.(K)`。

| 调用 | 实测结果 |
|---|---|
| `New[any]().Dispatch(nil, fn)` | 先返回 nil；后台 `interface conversion: interface is nil, not interface {}` |
| `New[float64]().Dispatch(math.NaN(), fn)` | 先返回 nil；任务不执行，TaskCount=1，WaitClose 超时 |
| `New[any]().Dispatch([]int{1}, fn)` | 先返回 nil；后台 `hash of unhashable type: []int` |

nil 本身是合法、可反身比较的 interface map key；它的失败来自 list 的 interface 装箱，
不能仅靠补上“key 必须可哈希且自反”的文档消除。NaN 则不能被再次相等查找；
泛型 `comparable` 允许 any 作为实参，也不能保证其动态值可哈希。
后两点的语言依据见 [Go 类型约束与比较规则](https://go.dev/ref/spec#Satisfying_a_type_constraint)。

复现使用隔离子进程，避免后台 panic 终止整个审计或留下无法 drain 的 scheduler。
建议 ready queue 存 typed key/队列节点；在 Dispatch 入队前验证/拒绝不支持的 key，
使错误发生在提交边界。当前仓库没有使用 keyjob 的生产导入，影响首先是可复用库使用方。

### 总积压和分配

WithQueueSize 只控制 channel，不控制 scheduler 收走后放入链表的任务数。
测试将一个 key 的第一个任务阻塞，配置入口容量 1，随后提交 100,000 个同 key 空任务：

- 已接受未完成数达到 **100,001**，入口容量仍然是 1。
- 一次 GC 后的 heap 增量约 **6,401,784 B**，约 64 B/排队任务；这是队列和运行时开销，
  不含业务闭包所捕获的 payload，也不是 peak RSS。

这是已记录的设计边界，建议按场景增加独立的总 pending 上限和 per-key 上限，
不把入口缓冲误当成内存限额。可以进一步试验 typed FIFO/任务节点复用与 worker 复用，
但本轮没有证明这些重构的吞吐收益，不建议直接大改调度器。

## 3. Last/VipLast：Goexit 导致永久停摆

位置：`last.go:78–105`、`viplast.go:71–92`。

`runtime.Goexit()` 会执行 defer 并结束 goroutine，但 recover 返回 nil，不能恢复执行。
这是 [Go runtime 明确规定的行为](https://pkg.go.dev/runtime#Goexit)。
当前 work 只在正常的“队列为空”分支设置 worker=false；Goexit 绕过它，标记永久为 true。
后来的 Do/DoVip 只更新任务槽，不会创建新的 worker。

两种类型均已复现：前一个任务 Goexit，后一个任务未运行，worker=true 且 pending=true。
没有发现仓库生产回调调用 Goexit，因此它的优先级低于 syncx 的普通并发竞态。
建议工作 goroutine 加退出清理，异常退出时在同一锁内修复 worker 标记并处理剩余任务；
必须保留“最后一个任务必执行”和正常退出时不误启动第二个 worker 的不变量。
仅写 `defer worker=false` 会遗漏已有待处理任务，也需要避免与正常退出后的新 worker 交错。

## 4. ConcurrentHashMap：分片均匀性与哈希成本

位置：`container/concurrenthashmap/keys.go:13–16`、`hashmap.go:115–118`。

`StrKey.Hash` 使用 FNV-1a 32 位，路由是 `Hash % bucketCount`。固定长度 ASCII 字符串
只切换字母大小写时，每个字节仅第 5 位变化；FNV 低位无法充分扩散这些差异。
2 的幂桶数只取低位，结构化输入会集中到少量桶。

固定数据集：`abcdefghijklmnop` 的 16,384 个大小写变体。

| 桶数 | 原 FNV 使用桶数 | 最满桶/平均桶负载 |
|---|---:|---:|
| 64 | 2 | 32 |
| 256 | 8 | 32 |

加终混合或换 xxHash 后，同一数据集覆盖全部 64/256 桶；17 和 377 桶的原 FNV
在该样本上也无同样退化。当前 worker 默认 377 桶，hostmgr 为 17，streammgr 为 64；
不能把本例的 32 倍负载偏斜笼统套给所有业务流量。

桶内仍然使用 Go map 的键相等语义，测试验证所有值仍能正确读回。这个问题是锁竞争与
性能可预测性，不是 hashring 那种路由正确性问题。若 key 可由不可信输入控制，可评估
每实例随机种子 hash；xxHash 本身没有提供抗恶意构造保证。本轮未证明外部攻击路径。

## 5. LRU：保留语义的内存优化

位置：`cache/lru/lru.go:74–82, 124–125`。

当前每个新元素分配 `list.Element` 和独立 `entry[K,V]`，经 interface 连接。
测试中的泛型 intrusive 节点把 prev/next/key/value 放在一起，保留相同的 mutex、
严格访问顺序、Evict 回调持锁语义和 Reset 行为，并与生产实现一起通过固定种子模型测试。

10,000 条 string → *int 数据（预生成 key/value 的内存不计入且显式 KeepAlive，
GOMAXPROCS=1，GC 后 5 份实例均摊，不是中位数）：
原实现 **1,158,732 B**，原型 **916,868 B**，降低约 **20.9%**。
GC 扫描量 1,076,745 → 836,780 B，降低约 22.3%；未测量 GC 停顿或 CPU 收益。
`unsafe.Sizeof` 测得 Element=40 B、entry=24 B，字段合计 **64 B**，
原型节点为 **40 B**；分配器 size class 另计。每条新增记录的主要节点分配由 2 次变 1 次。

该优化不解决严格 LRU 的全局锁竞争。简单地把 Get 换成 RLock 会破坏链表修改的并发安全；
分片 LRU、近似 LRU 或 CLOCK 会改变全局淘汰语义，需要作为独立方案评估。

## 6. 其余包与已知边界

| 包 | 结果 |
|---|---|
| ringbuffer | 模型验证 Push/TryPush/Take/Iter/Commit、回绕索引、未来/旧 ACK、清零及并发无丢失；未发现契约内新缺陷 |
| ch | 现有测试/race/vet 通过；只用于 close-only 信号和已停生产者队列的边界已有明确约定 |
| panicwrap | 现有测试/race/vet 通过；Retry attempts≤0 返回 nil、无 ctx、重试需幂等已在文档说明；可改成显式参数错误/增加可取消 API，属于接口增强 |

ringbuffer 的 uint64 序号耗尽、Iter 持锁和 Take 每次分配是已知取舍；没有高优先级证据
支持替换成无锁队列。若 Take 在实际 profile 中热，可加 TakeInto 复用调用方缓冲，
同时保持快照拷贝、GC 清零和 ACK 语义。本轮没有量化其业务收益。

LRU 的无容量上限、回调禁止重入；ConcurrentHashMap 的逐桶弱快照、固定起点 Filter、
缺省 equalFunc 时 CAS 返回 false，均未作为新漏洞重复报告。

## 7. 对照 benchmark

所有耗时取 200ms × 3 次的中位数，GOMAXPROCS=4；基准顺序执行，未与本轮其他测试并跑。
这些是本机微基准，不能直接外推成业务 RPC 延迟或全服务吞吐收益。

| 场景 | 当前实现 | 对照原型 | 说明 |
|---|---:|---:|---|
| CHM：64 桶、4 并发、80% 读/20% 写 | 66.53 ns/op | 23.01 ns/op | 4,096 个大小写变体，FNV → xxHash |
| CHM：377 桶、同样工作负载 | 15.15 ns/op | 14.53 ns/op | 改善很小；不存在普遍 3 倍收益 |
| 36 字节字符串 hash | 18.28 ns/op | 4.891 ns/op | 单独 hash；均零分配 |
| 128 字节字符串 hash | 105.4 ns/op | 9.262 ns/op | 单独 hash；均零分配 |
| 512 字节字符串 hash | 551.6 ns/op | 32.26 ns/op | 单独 hash；均零分配 |
| LRU int→int，4,096 条，hit | 16.66 ns/op | 15.76 ns/op | 原型为 typed node；均零分配 |
| LRU int→int，4,096 条，插入+淘汰 | 73.72 ns/op，64 B，2 alloc | 62.22 ns/op，32 B，1 alloc | entry 周转，约 16% 耗时降低 |

KeyJob 另测包含启动和完整 drain 的 4,096 个空任务批次：

| 不同 key 数 | 每批耗时 | 摊销每任务耗时 | 每批分配 |
|---|---:|---:|---:|
| 1 | 2.275 ms | 555 ns | 约 689 KB / 16,398 alloc |
| 100 | 2.042 ms | 499 ns | 约 704 KB / 16,621 alloc |

这是分配/调度基线，没有对照队列重构，不宣称可获得某个固定倍数的提速。
原有 Dispatch benchmark 使用 b.Loop，循环结束后的 wg.Wait 不在自动停止的计时内
（参见 [testing.B.Loop](https://pkg.go.dev/testing#B.Loop)）；
本次 CompletedBatch 将每批的 WaitClose 放在循环体内，明确测量全部完成的代价。

## 历史验证记录

基线 `go test -short`、`go test -race -short`、`go vet ./algo/...` 全部通过，
但没有覆盖当时新增复现所证明的边界问题。下面的原始记录对应临时审计代码尚未移除时的运行；
当前源码不再包含那些专用复现与对照基准。

三个容器包的 make lint 已尝试执行；本机没有 `golangci-lint`，因此不能声称 lint 通过。
`go vet` 通过。没有运行外部服务集成，也没有修改依赖或生产配置。

原始证据：

- [现有测试](results/baseline-tests.txt)、[现有 race](results/baseline-race.txt)、[vet](results/vet.txt)。
- [同步/任务复现](results/job-sync-repro.txt)、[keyjob 键边界完整复现](results/key-validation-repro.txt)。
- [syncx 100 次失败](results/sync-race-repro-100.txt)、[未应用的最小原型补丁](results/sync-prototype.patch)、[原型 100 次通过](results/sync-prototype-100.txt)、[原型与 worker race](results/sync-prototype-integration.txt)。
- [容器模型与分布](results/container-tests.txt)、[容器 race/coverage](results/container-race-make.txt)、[lint 缺工具与 tagged vet](results/container-lint.txt)。
- [最终内存实验（显式保活输入）](results/container-memory-final.txt)。
- [容器基准原始数据](results/container-bench.txt)、[3 次中位数 JSON](results/container-bench.json)、[KeyJob 完成基准](results/job-bench.txt)。
