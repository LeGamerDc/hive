# algo 优化与修复落地

2026-10-15，基于 `efe4c0a`。审计的五项实现均已落地：字符串 hash、LRU 泛型节点、
syncx 统一 mutex、Last/VipLast 统一退出清理，以及 KeyJob 整数/string 编译期约束。
候选取舍保留在 [DESIGN_OPTIONS.md](DESIGN_OPTIONS.md)，最终行为以本文和包文档为准。

提交前已移除本轮新增的 7 个审计/旧实现基准测试文件及旧非法 key 源码归档，保留 5 个
正式回归测试文件。下文对照基准与 tagged 记录均为移除前实测；当前可运行的验证命令
只引用保留的正式测试，历史性能数据不代表仓库仍包含对应实验代码。

## 实现

### ScopedWaitGroup

pending 由 atomic.Int64 改为 int64，所有读写与 state、drained 一起受 mu 保护。
Done 在同一临界区递减计数、检查负数、判断归零并关闭已有完成信号。
End 从初始态也直接进入终态，之后 Begin 无法重新打开窗口。

用户函数继续在锁外执行，Wait 在锁外等待，保留 lazy channel 和可取消且不残留
辅助 goroutine 的行为。这个变更消除了“锁外归零后又接受新任务，旧 Done 提前通知完成”的交错。

### KeyJob

新增 `Key` 泛型约束，New、KeyJob 和内部 task 统一使用它：

```go
type Key interface {
    ~int | ~int8 | ~int16 | ~int32 | ~int64 |
        ~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64 | ~uintptr | ~string
}
```

支持 byte/rune 别名和 `type UserID int64` 这样的命名类型。不支持 any、float、bool、
指针、数组或结构体，相关调用在编译期失败。这是显式的源码兼容性变更。
没有加入 ErrInvalidKey、reflect 或每次 Dispatch 的运行时检查，现有队列结构与调度策略保持。
非法键导致的后台 panic/无法 drain 通过缩小输入类型集合规避。

### Last/VipLast

work 入口注册 workerExited defer；正常空槽退出不提前清零 worker。
workerExited 在同一把锁内交还 worker 标记、检查待执行槽，有任务则启动接替者。
因此与 Do/DoVip 的提交交错不会丢失最后一个任务，也不会覆盖新 worker 的标记。

Goexit 中断的任务不重跑；pending 任务恢复调度，VipLast 继续保持 vip 优先和
DoVip 覆盖 normal 的语义。普通 panic 沿用原来的恢复策略。

### ConcurrentHashMap

`StrKey.Hash()` 从 FNV-1a 32 位改为 `uint32(xxhash.Sum64String(string(key)))`。
复用仓库已有的直接依赖，不新增依赖；整数 Key 和自定义 Key 不变。
字符串路径保持零分配，Hash 接口仍为 uint32，但具体返回值和桶归属会改变。

目标是改善 2 的幂桶数下结构化字符串的低位分布，并降低长 key 的 hash 成本。
桶内完整 key 的比较、锁粒度和组合原子操作语义不变。

### LRU

把 `container/list.Element` 与独立 entry 合并成一个泛型节点：

```go
type entry[K comparable, V any] struct {
    prev, next *entry[K, V]
    key K
    value V
}
```

map 直接指向 entry；Cache 内嵌环形链表哨兵；MRU 命中跳过重复链接修改。
Get/Set、选择性 Evict、提前停止、回调持锁、单 Mutex、Reset 的 O(1) 行为均保留。
Remove/Evict 断开被删除节点的链接；Reset 替换 map 并恢复哨兵自环。

新节点每元素少一次分配，去除 interface 和 list 所属指针。哨兵也包含一份 K/V 零值，
这是每个 Cache 的固定开销；下面的内存收益针对有 10,000 个 string/*int 元素的缓存，
不代表每种 K/V、每种容量都有相同百分比收益。

## 验证方法

生产实现与验证由主 agent 和独立 subagent 分工完成。对照中的 FNV Key 是冻结实现；
旧 LRU 从 `git show efe4c0a:algo/cache/lru/lru.go` 冻结，保留原来的 container/list 布局。
tagged 基准同时测试 legacy、当前生产实现和上一轮 typed 原型，避免把两个新实现互相比较
却误标为“新旧对照”。原始审计结果未覆盖。

新增普通回归测试：

- 字符串大小写变体在 64/256 桶上的分布，含固定 namespace 前缀；所有 key 的值能正确读取。
- 空、二进制、Unicode、长字符串的 lookup 和 Hash 零分配。
- LRU 随机模型、双向链接/哨兵/map 一致性、删除断链、Reset 断开旧引用及重用。

验证结果：

- CHM/LRU 的 tagged Makefile test（race + coverage）通过，覆盖率分别 96.3%、100%。
- 两包不带 build tag 的普通测试通过，确认正式回归不依赖审计测试文件。
- worker、streammgr、hostmgr、balancer 四个调用方的 race 测试通过。
- 上述六包 tagged go vet 通过。
- Makefile lint 已尝试，缺少 golangci-lint，未完成 lint 检查。

### 生命周期与键约束验证

独立 subagent 将旧的失败复现升级为普通回归测试，并保留编译负例；用于性能对照的
旧实现基线在完成测量后移除：

- syncx 用锁作调度闸，通过 Context.Done 观测等待方已进入 select，再验证第二份接受的
  工作未完成时只能因取消返回。没有依赖 pending.Load，也没有用短 sleep 猜测是否已执行。
- 同一个新回归通过临时 overlay 放回 `efe4c0a` 的旧实现，首轮即失败；这是单独保存的
  预期失败证据，不混入当前实现的成功检查。
- End-before-Begin 的永久终态、多任务写入在 Wait 返回后可见均通过。
- Last/VipLast 覆盖 Goexit 前后排队、panic handler 内 Goexit、VIP 覆盖与优先级、
  提交与退出竞争不丢末次且回调不重叠，以及反复 Goexit 后 worker 退休。
- KeyJob 15 组整数/string/命名类型与边界值执行通过；9 组不支持类型用实际 Go 编译器
  实例化 `keyjob.New[T]`，确认因 Key 约束被拒绝。原始非法 key 运行时复现仅保留结果记录。

最终检查：普通 algo 9 包通过；完整 algo_audit Makefile test（race + coverage）9 包通过；
worker、balancer、hashring、naming 四个调用方 short/race 通过；tagged algo 与调用方 vet 通过。
本轮目标覆盖率：KeyJob 96.7%、Last 100%、syncx 97.6%。追加 race/count=20 通过，包含
2,000 次同步交错、5,120 轮 Last/VipLast 退出竞争。naming 的 etcd 依赖路径不可用时按既有
测试逻辑跳过，不作为真实 etcd 集成验证。golangci-lint 缺失的限制仍然存在。

## 本机实测：ConcurrentHashMap 与 LRU

Apple M2、darwin/arm64、Go 1.27.2。基准为 GOMAXPROCS=4、每组 200ms、3 次中位数，
共 29 组，顺序执行且未与其他本轮测试并跑。哈希表并发基准的 ns/op 是 RunParallel 的整体均摊耗时，
不能当成单请求尾延迟或业务服务吞吐增益。

### 哈希表

混合读写使用 4,096 个 key、80% 读/20% 写：

| 场景 | legacy FNV | 当前 xxHash |
|---|---:|---:|
| 64 桶，大小写变体 | 82.43 ns/op | 23.68 ns/op |
| 377 桶，大小写变体 | 14.68 ns/op | 13.95 ns/op |
| 64 桶，普通 game:object-N | 23.32 ns/op | 23.54 ns/op |

新实现消除了样本的分片偏斜：16,384 个大小写变体在 64/256 桶下，从仅占 2/8 桶
变成覆盖全部桶。普通顺序 key 场景基本持平，没有普遍提速的证据。

单独字符串 hash，均 0 B/op、0 allocs/op：

| key 长度 | legacy FNV | 当前 xxHash |
|---|---:|---:|
| 0 B | 1.888 ns | 2.600 ns |
| 4 B | 3.791 ns | 2.516 ns |
| 8 B | 4.685 ns | 2.334 ns |
| 16 B | 7.367 ns | 2.664 ns |
| 36 B | 20.42 ns | 5.277 ns |
| 128 B | 119.0 ns | 9.388 ns |
| 512 B | 682.8 ns | 35.60 ns |

空 key 单独 hash 增加 0.712 ns；其余测量长度改善。这是该实现的明确取舍，未专门为
空字符串增加分支；不存在所有输入都更快的承诺。

### LRU

固定维持 4,096 条 int/int 记录：

| 场景 | legacy container/list | 当前泛型节点 |
|---|---:|---:|
| 插入新项并淘汰最旧项 | 73.79 ns，64 B，2 alloc | 63.21 ns，32 B，1 alloc |
| 顺序 Get 命中 | 16.81 ns，0 alloc | 16.21 ns，0 alloc |
| 单一热点 Get 命中 | 14.49 ns，0 alloc | 14.63 ns，0 alloc |

主要收益在插入/淘汰的分配和内存；命中延迟基本持平。

内存实验单独使用 GOMAXPROCS=1，不启用 race。预生成 key/value 并显式 KeepAlive，
每种实现创建五份 10,000 条 string/*int 的缓存，强制 GC 后的增量除以 5：

| 每份缓存 | legacy | 当前生产实现 | 降幅 |
|---|---:|---:|---:|
| 常驻堆 | 1,158,732 B | 916,868 B | 20.9% |
| 构建累计分配 | 1,595,492 B | 1,353,601 B | 15.2% |
| GC 扫描量 | 1,076,745 B | 836,772 B | 22.3% |

这些内存值是五份实例的均摊增量，不是中位数，不含共享输入对象；不是 peak RSS，也未测量
GC pause 或 CPU 收益。

## 本机实测：生命周期

独立 subagent 将 `efe4c0a` 的旧同步/任务实现冻结在 tagged 测试中，只使用不会触发其
已知错误的工作负载比较性能。相同 Apple M2/Go 1.27.2，GOMAXPROCS=4，200ms × 3 次中位数，
共 12 组；在全部测试结束后单独运行。

| 场景 | 旧实现 | 当前实现 | 分配 |
|---|---:|---:|---|
| ScopedWaitGroup 串行空 Do，每次归零 | 33.57 ns/op | 24.33 ns/op | 均 0 |
| 同一组 4 goroutine 持续空 Do，始终有工作在途 | 109.1 ns/op | 214.5 ns/op | 均 0 |
| Last 活跃 worker 下只替换待执行任务 | 11.85 ns/op | 11.86 ns/op | 均 0 |
| Last 从空闲提交、任务完成到再次空闲 | 350.7 ns/op | 360.5 ns/op | 均 16 B / 1 alloc |
| VipLast 活跃 worker 下 DoVip 提交 | 11.82 ns/op | 11.89 ns/op | 均 0 |
| VipLast 完整执行与退出周期 | 355.3 ns/op | 359.5 ns/op | 均 16 B / 1 alloc |

统一 mutex 消除原子 RMW 后，串行路径降低约 27.5%；同一等待组持续高争用的并发场景
耗时约 1.97 倍，因为所有 Done 也要取得 mu。这是所选单一同步模型的实测取舍，不能
称为全面性能提升，也不能外推为业务 RPC 延迟翻倍。并发基准用一份持续在途的工作
固定避免归零，明确测量原 atomic 快路径与新锁路径的差异。

Last/VipLast 的 busy-submit 只测提交，不等于任务执行吞吐；完整周期包括投递、任务与
调用方之间的 channel 同步、等待 worker 退休，体现退出清理的端到端微基准代价。

## 当前验证命令与历史结果

```sh
# 全部 algo 正式测试、race 与静态检查
GOCACHE=/tmp/hive-algo-audit-go-build go test -short -count=1 ./algo/...
GOCACHE=/tmp/hive-algo-audit-go-build go test -race -short -count=1 ./algo/...
GOCACHE=/tmp/hive-algo-audit-go-build go vet ./algo/...

# 调用方与竞争回归
GOCACHE=/tmp/hive-algo-audit-go-build go test -race -short -count=1 -timeout=180s ./standards/worker ./standards/streammgr ./standards/hostmgr ./balancer ./hashring ./standards/naming
GOCACHE=/tmp/hive-algo-audit-go-build go test -race -count=20 -run 'Test(ScopedWaitGroupDoneRacingNewAcceptedWork|LastSubmissionRacesWorkerExit|LastRepeatedGoexitRetiresWorkers)$' ./algo/utils/syncx ./algo/job/last
```

移除审计辅助代码后，独立验证再次运行全部 algo 的 race/short 测试和 go vet，9 包均通过。
下面保留的是清理前已完成的实验与验证记录。

- [测试记录](results/implemented-tests.txt)
- [不带 build tag 的普通测试](results/implemented-normal-tests.txt)
- [race、coverage 和 vet](results/implemented-race-vet.txt)
- [benchmark 原始输出](results/implemented-bench.txt)
- [内存原始输出](results/implemented-memory.txt)
- [结构化结果](results/implemented-results.json)
- [lint 尝试记录](results/implemented-lint.txt)

生命周期与键约束的最终检查记录：

- [最终检查清单与命令](results/lifecycle-final-checks.txt)
- [全部 algo 普通测试](results/lifecycle-normal-algo.txt)
- [全部 algo tagged race/coverage](results/lifecycle-tagged-algo-race.txt)
- [调用方 race](results/lifecycle-callers-race.txt)
- [KeyJob 合法类型与编译负例](results/lifecycle-key-constraints.txt)
- [竞争回归重复检查](results/lifecycle-concurrency-stress.txt)
- [新同步回归在旧实现上的预期失败证据](results/lifecycle-legacy-regression-proof.txt)
- [vet 与 lint 尝试](results/lifecycle-lint-vet.txt)
- [生命周期基准](results/lifecycle-benchmark.txt)、[中位数 JSON](results/lifecycle-benchmark.json)

历史失败结果仍保留在审计目录中；当前回归测试验证修复后的语义，不再将这些问题视为
预期失败。KeyJob 的历史运行时非法 key 复现已由编译期负例替代。
