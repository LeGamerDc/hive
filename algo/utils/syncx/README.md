# syncx 设计

`syncx` 当前提供 `ScopedWaitGroup`：一个带显式提交窗口、不可复用的等待组。
它用于“先允许并发进入、再封闭入口、最后等待已进入者退出”的生命周期收尾场景。

本文说明设计边界；API 的精确定义以代码注释（`go doc`）为准。

---

## 1. 为什么不用 `sync.WaitGroup`

普通 `sync.WaitGroup` 只表达“还有多少工作”，不表达“是否还允许提交工作”。
计数已经为零时，`Add` 与 `Wait` 并发会破坏它的使用约束；生命周期代码却恰好需要先
原子地拒绝后续提交，再确认此前提交的工作全部完成。

`ScopedWaitGroup` 把这两个维度合成一个单向状态机：

```text
               Begin()
waitNone ----------------> waitRun
   |                          |
   | End()                    | End()
   +--------------------------+
                  |
                  v
              waitEnded
```

- `waitNone`：零值初始态，不接受工作，`Wait` 返回 `ErrWaitNotEnded`。
- `waitRun`：仅此状态下 `Inc` / `Do` 接受工作。
- `waitEnded`：永久终态，不再接受工作；`Wait` 等待已接受的工作归零。

`End` 可以直接把初始态封闭，因此 `End` 先于 `Begin` 时，后来的 `Begin` 也不能重新
打开窗口。`Begin`、`End` 都是幂等的，但整个对象不可复用，也没有 Reset。

## 2. 计数与完成信号

状态、未完成计数和完成 channel 全部由同一把 mutex 保护：

1. `Inc` 在锁内同时检查 `waitRun` 并增加计数，所以 `End` 返回后不可能再有成功提交。
2. `End` 发现计数已为零，或最后一个 `Done` 在终态把计数降为零时，关闭唯一的
   `done` channel。
3. 所有重复或并发的 `Wait` 共享这个 channel，不为每次等待创建辅助 goroutine。

因此 ctx 取消只让对应的 `Wait` 返回，不会取消任务，也不会留下阻塞在内部的 goroutine。
若调用 `Wait` 时工作已经完成，即使 ctx 同时已经取消，也稳定返回 `nil`。

## 3. 内存顺序

mutex 和 channel close 建立了生命周期代码需要的 happens-before 关系：

- 所有发生在 `Begin` 前的初始化，对随后成功的 `Inc` / `Do` 可见。
- 每个任务发生在 `Done` 前的写入，对最终返回 `nil` 的 `Wait` 可见。
- `End` 本身只封闭入口；必须等 `Wait` 返回 `nil` 后，才能安全销毁任务使用的资源。

## 4. 使用方式

```go
var group syncx.ScopedWaitGroup
group.Begin()

if group.Inc() {
	go func() {
		defer group.Done()
		run()
	}()
}

group.End()
if err := group.Wait(ctx); err != nil {
	// ctx 只取消本次等待；run 仍可能继续执行。
}
```

同步工作可用 `Do`。它只在窗口打开时执行函数，并用 defer 保证函数 panic 时内部计数
仍会释放；panic 本身继续向调用方传播。

每次返回 `true` 的 `Inc` 必须且只能对应一次 `Done`。无配对或重复的 `Done` 会 panic，
与 `sync.WaitGroup` 对负计数的处理一致。

## 5. 限制

- 零值可用，但工作只在 `Begin` 与 `End` 之间被接受。
- 对象首次使用后不可复制。
- `Wait` 只能在 `End` 后调用；提前调用不会暗中封闭窗口。
- ctx 取消不拥有任务的取消权；任务取消需要调用方另行传递信号。
- 这是生命周期原语，不是可循环复用的批任务栅栏。
