package svclife

// appState 是 App 的运行期状态（不含 initializing —— Init 在 New 内完成）。
type appState int

const (
	stateBuilt    appState = iota // New() 成功（含所有 init 已跑、hook 已收集）；零值即 built
	stateStarting                 // 正在执行 Start 阶段
	stateRunning                  // Start 成功，等待 stop 请求
	stateStopping                 // 正在执行 BeforeStop/Stop、等待 exit 或 AfterStop（含启动期回滚）
	stateStopped                  // 终态，不可再 Start
)

func (s appState) String() string {
	switch s {
	case stateBuilt:
		return "built"
	case stateStarting:
		return "starting"
	case stateRunning:
		return "running"
	case stateStopping:
		return "stopping"
	case stateStopped:
		return "stopped"
	default:
		return "unknown"
	}
}

// markStopping 把状态从 prev 推进到 stopping。单 goroutine 驱动：推进状态的责任唯一
// 归属控制 goroutine（启动失败/回滚的 Start 调用者，或运行期停止的 Stop 调用者）；外部请求
// Shutdown/signal 路径只更新 controller、不碰 state。prev 守卫仅作防御性断言：不符则不动。
func (a *App) markStopping(prev appState) {
	if a.state == prev {
		a.state = stateStopping
	}
}

// markStopped 先通过 controller 落定最终 mode，再发布 ExitReason 与 stopped，最后通知 OnAppDone。
// OnAppDone 在 close(stopped) 之后调用：不阻塞终态发布（Stopped() 关闭即可读 ExitReason），
// 但 Run() 仍会等其返回。故「Stopped() 已关闭」不保证 OnAppDone 已上报完成。
func (a *App) markStopped() {
	if a.state == stateStopped {
		return
	}
	mode := a.shutdown.finish()
	a.exitReason = a.resolveExitReason(mode)
	a.state = stateStopped
	close(a.stopped)
	a.fireAppDone(a.exitReason)
}
