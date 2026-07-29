package svclife

import "context"

// 测试专用导出：start/stop 在对外 API 中不导出（杜绝用户绕过 Run 直接驱动启停），
// 仅经此让本包的外部测试（svclife_test）单独调度启动 / 停止阶段做白盒级断言。
// 该文件仅在测试构建期编译进本包测试二进制；examples 等真实消费者只能用 Run，不经此入口。
func (a *App) Start(ctx context.Context) error { return a.start(ctx) }

func (a *App) Running() <-chan struct{} { return a.running }

func (a *App) Stop() error {
	// 测试直接驱动 Stop 时没有外部 exit 请求；放行 exit 以便完整执行 AfterStop。
	a.shutdown.forceExit()
	return a.stop()
}
