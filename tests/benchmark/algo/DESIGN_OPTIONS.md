# 设计讨论记录：syncx、KeyJob、Last

本文保留审计第 1、2、3 项的候选设计。最终用户选择并已实施：syncx 全部计数纳入 mutex；
Last/VipLast 统一退出清理；KeyJob 仅支持整数和 string，通过泛型约束在编译期拒绝非法类型。
下文 KeyJob 的运行时校验/keyState 是未采用候选，不是当前实现，也无需调用方照此改造。
最终行为与验证见 [IMPLEMENTATION.md](IMPLEMENTATION.md)。

## 1. ScopedWaitGroup：把 pending 的修改并入锁内

用户的理解正确。把 Done 的计数递减、归零判断和完成通知放进同一把 mutex，
与 Inc、End、Wait 统一排序，能直接消除审计中的 stale-zero 竞态。

建议将整个计数模型收敛成普通 `int64`，所有访问都在 `mu` 内；不再混用 atomic 和 mutex：

```go
// 设计示意：pending 的类型同时由 atomic.Int64 改为 int64。
func (w *ScopedWaitGroup) Done() {
    w.mu.Lock()
    defer w.mu.Unlock()

    w.pending--
    if w.pending < 0 {
        panic("syncx: negative ScopedWaitGroup counter")
    }
    if w.pending == 0 && w.drained != nil {
        close(w.drained)
        w.drained = nil
    }
}
```

相关方法必须一起对齐：

- Inc 在锁内检查 scope 后 `pending++`。
- Wait 在锁内检查 scope、读取 pending、按需创建 drained，出锁后 select 等待。
- End 在锁内无条件转入 waitEnded，包含从零值状态直接关闭；这个改动修复另一个边界错误。
- Do 中的用户函数仍在锁外执行，锁只保护生命周期状态和计数。

正确性来自同一个临界区：Done 观察到零并处理完成通知期间，新 Inc 无法插入。
若新 Inc 先成功，Done/Wait 就能看到它；若 End 先发生，新 Inc 就必须被拒绝。
保留 lazy drained，可以继续做到没有实际等待时不分配 channel、取消 Wait 不残留辅助 goroutine。

### 与“保留 atomic，在锁内复查”方案的比较

| 方案 | 正确性与维护 | 性能取舍 |
|---|---|---|
| 全部计数纳入 mutex（推荐） | 单一同步模型，容易证明和维护 | 每次 Done 都加锁；可以移除原子 RMW |
| 保留 atomic，Done 取得锁后重新检查 pending==0 | 也能修复已复现竞态，但需维护两种同步机制 | pending 仍大于 0 的 Done 保留无锁递减路径 |

不能仅凭“加了锁”断言一定更慢。原实现遇到归零时本来就会加锁；新增锁竞争主要来自
多个未完成任务并发 Done 的场景，且移除 atomic 也会改变成本。需要在实现后同时测量
串行 Do、并发 Inc/Done、End 与最后一批 Done 竞争，并验证完成后的可见性。

上一轮保存的 overlay 补丁验证的是第二种方案，不是这里推荐的全部 mutex 方案。
将 pending 改成普通整数后，也要替换旧审计测试里依赖 pending.Load 的白盒编排。

## 2. KeyJob：键入口校验与 ready 队列类型

目标：保持现有 `New[K comparable]`、Dispatch 返回 error、同 key FIFO、并发额度和
Close drain 语义；让非法键在提交入口被拒绝，合法 nil interface key 能正常运行。

### 推荐方案：入口校验 + ready 队列存 keyState 指针

1. 增加 `ErrInvalidKey`；Dispatch 在创建 task 和发送 channel 前验证键。
2. 接受可哈希且自反的 key，包括 `any(nil)` 和类型化 nil 指针。
3. 拒绝 NaN、包含 NaN 的数组/结构体，以及接口里不可比较的动态值。
4. 将 `activeKeys` 的值改成 `*keyState[K]`；keyState 持有 typed key 和该 key 的任务队列。
5. ready 队列放入非 nil 的 `*keyState[K]`，schedule 直接读取 state.key，不再把 K 本身装箱后 `.(K)`。

可以用以下小型 helper 覆盖泛型的运行时边界：

```go
func validKey[K comparable](key K) (ok bool) {
    defer func() {
        if recover() != nil { // interface 中存在不可比较的动态值
            ok = false
        }
    }()
    return key == key // 同时拒绝 NaN 与含 NaN 的结构
}
```

nil interface 与自身相等，因此被接受。该 recover 只包住一次键比较，不覆盖整个
Dispatch 或 scheduler，也不吞掉内部实现错误。已关闭检查可保留在最前面，使关闭后
所有 Dispatch 仍然稳定返回 ErrPoolClosed。拒绝非法 key 时不得增加 TaskCount 或占用额度。

这种 helper 的 defer/recover 有热路径成本，需要用 string/int 和复合 key 测量。
若需要进一步优化，可以按 K 的静态类型在 New 时选择校验策略；不建议未经测量就引入反射分支。

### 更小的修复与后续重构

| 选择 | 改动 | 取舍 |
|---|---|---|
| 最小修复 | 入口校验；readyKeys 的 Value 包一层 `keyBox[K]{key}` | 代码改动小，仍保留 interface 装箱和链表分配 |
| 推荐修复 | 入口校验；readyKeys 携带 `*keyState[K]` | 消除 nil 装箱歧义，调度器直接持有已找到的 per-key 状态 |
| 后续优化 | typed FIFO/侵入式任务链表、可选总 pending 与 per-key 限额 | 改动更大，需要独立验证公平性、内存上限和关闭行为 |

入口 channel 容量与总积压上限是不同语义。若新增总 pending 限额，需要在 Dispatch 的
准入过程先预留额度，发送失败回滚，任务完成释放；不能仅依赖当前采样用 TaskCount。
per-key 限额还需与关闭和 scheduler 并发协调，建议与键修复分开实施和测试。

验收用例：nil interface/类型化 nil、NaN/复合 NaN、动态 slice/map/func、正常 string/int；
非法键无副作用；拒绝后同一 pool 可继续工作；同 key FIFO、不同 key 并发、Close 与 Dispatch
竞争不丢已接受任务。后台 panic 测试继续放在隔离子进程中。

## 3. Last/VipLast：退出路径统一管理 worker 所有权

推荐保留现有串行执行、自动空闲退出、每种任务最多一个待执行槽的模型，给工作
goroutine 加统一退出清理。Goexit 无法被 recover 恢复，但退出时会运行 defer。
依据：[runtime.Goexit](https://pkg.go.dev/runtime#Goexit)。

核心规则：**worker 标记只由统一的退出 defer 交还，不再由循环的正常退出分支提前清零。**

```go
// 结构示意，不是已落地代码。
func (l *Last) work() {
    defer l.workerExited()
    for {
        l.mu.Lock()
        job := l.job
        l.job = nil
        l.mu.Unlock()
        if job == nil {
            return
        }
        runTask(job, l.opts.panicHandler)
    }
}

func (l *Last) workerExited() {
    l.mu.Lock()
    defer l.mu.Unlock()
    l.worker = false
    if l.job != nil {
        l.worker = true
        go l.work()
    }
}
```

VipLast 同理，退出时检查 `vip != nil || normal != nil`，新 worker 继续使用原先的 vip
优先规则；DoVip 清除 normal 的包含关系语义保持不变。

这个方案处理两个交错：

- Do 先于退出清理拿锁：它看到 worker=true，仅写入待执行槽；退出清理会发现槽非空并启动接替者。
- 退出清理先拿锁：若没有任务就将 worker=false；后来的 Do 自己启动 worker。

不能只在现有 work 外面补 `defer worker=false`，同时保留正常分支提前清零：
旧 worker 的 defer 可能覆盖后来新 worker 的标记，导致多个执行者或丢唤醒。

Goexit 中断的那个任务不重试，因为它可能已经部分修改业务状态；只保证后续待执行任务
重新获得执行者。已有 panic 恢复策略保持，panic handler 本身不能 panic 的约束也保持。

另一种可行方案是每个任务单独起 goroutine，worker 等任务退出通知，这样 Goexit 不会终止
调度 goroutine；但每次执行都增加 goroutine/同步成本。只需恢复意外退出时，统一退出清理
通常更适合当前 Last 的轻量设计。

验收用例：任务 Goexit 前/后提交下一项；Goexit 与多个 Do 同时发生；普通 panic 后继续；
最后一次提交必执行、业务回调不重叠；VipLast 的优先与覆盖规则；反复异常退出后无 goroutine 泄漏。
