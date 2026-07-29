# ch 设计

`ch` 是三个 channel 小工具的集合：汇总多个"我已退出"信号（`CheckChanClose` / `WaitChanClose`）
和排空缓冲队列里的残留数据（`DrainChan`）。

本文说明**为什么这么设计**，API 语义见代码注释（`go doc`）。

---

## 1. 边界：三个函数为什么在同一个包里

它们服务于同一条路径 —— **优雅停机**。停机时框架反复要做两件事：
广播退出信号后确认到底有几个组件真的退出了（`standards/streammgr`、`standards/hostmgr`
的 `Close` 都是这个形状），以及在关闭前把发送队列里剩下的消息取出来逐个回执
（`standards/streammgr` 关闭 `sendQ` 时给每条待发消息回一个错误）。

这条路径的性质决定了这几个函数的形状：**停机是尽力而为的**。等不到就该记日志、报指标，
然后继续往下走，而不是无限期挂着或直接 panic。

## 2. 为什么返回计数而不是 bool

`CheckChanClose` 与 `WaitChanClose` 都返回"已关闭的数量"。返回 bool 会把
"全退了"和"退了 7 个、还差 1 个"压成同一个值，而后者恰恰是停机日志里最该出现的信息。
调用方拿到 `n` 后自己决定：`n == len(chs)` 是干净退出，否则打一条带数量的告警。
把判定留给调用方，函数本身不预设"少一个算不算失败"。

## 3. 信号为什么是 `chan struct{}` 的关闭，而不是 `WaitGroup`

这是本包成立的前提。已关闭的 channel 是**持久状态**：可以重复读、随时读、非阻塞读，
读多少次都返回同一个答案。`sync.WaitGroup` 的计数归零是**一次性边沿**，
`Wait` 只能阻塞等待，无法"顺便问一句现在到了没"。

`CheckChanClose` 这种非阻塞快照因此只在 channel 方案下成立；
`WaitChanClose` 在 ctx 到期后还能补一次扫描、给出准确计数，靠的也是同一性质。

代价是这几个函数只适用于**纯信号 channel**：它们靠"能读出来"判定关闭，
若 channel 里真的发过数据，一次成功的接收会被误判成"已关闭"。

## 4. 顺序等待与并行等待等价

`WaitChanClose` 逐个 select 等待，没有用 `reflect.Select`，也没有为每个 channel 起 goroutine。
这不是偷懒 —— 在本包的语义下，顺序等待和并行等待的**返回时刻与返回值完全相同**：

```
   channels close at:      c0 --------X
                           c1 ----X
                           c2 ------------X          ctx deadline: |

   parallel wait: returns at max(c0,c1,c2) = X(c2)
   in-order wait: waits c0 -> already-closed c1 returns instantly -> c2
                  returns at max(c0,c1,c2) = X(c2)          <- same instant
```

全部关闭的情形：先关的 channel 轮到时立即返回，总耗时由**最晚关闭者**决定，与顺序无关。
ctx 到期的情形：函数对剩余 channel 补一次 `CheckChanClose`，因此计数仍是退出瞬间的真实值，
不会因为"卡在第 1 个上"而漏掉已经关闭的第 5 个。

于是顺序等待用 O(1) 额外空间、0 个辅助 goroutine、0 次反射，拿到了和并行方案一样的结果。
唯一的差别是**中途不可观测** —— 阻塞在第 1 个 channel 上时无法提前得知第 5 个已关闭。
停机场景只关心最终结果，这个差别不产生影响。

## 5. DrainChan 只做非阻塞排空

`DrainChan` 取走调用瞬间 channel 里已有的元素就返回，不等待后续写入。
这意味着它的正确使用有一个前提：**调用前所有生产者必须已经停止**，否则"排空"没有意义。

不提供阻塞版本是有意的。阻塞排空必须知道"不会再有新数据"，而这个信息只能由生产者
通过 `close(ch)` 表达 —— 那是生产者的职责，不是 drain 的职责。真需要等到 channel
关闭再收尾时，正确写法是 `for v := range ch`，本包不该重复造这个轮子。

`fn` 在调用方 goroutine 上同步执行：排空本身就发生在停机路径上，再派发 goroutine
只会让停机顺序更难推理。相应地，`fn` 里的 panic 会直接向上抛，剩余元素不再处理。

## 6. 复杂度与限制

| 函数 | 时间 | 额外空间 | 阻塞 |
|------|------|----------|------|
| `CheckChanClose` | O(n) | O(1) | 否 |
| `WaitChanClose` | O(n) + 等待 | O(1) | 是，受 ctx 约束 |
| `DrainChan` | O(k) | O(1) | 否 |

n 为 channel 个数，k 为排空的元素个数。三者都不分配内存、不额外起 goroutine。

已知限制：`nil` channel 会被跳过且**不计入返回值**，因此传入含 `nil` 的切片时
`n` 恒小于 `len(chs)`，不要据此判断超时；`WaitChanClose` 无法中途取消单个等待，
只能通过 ctx 整体退出。
