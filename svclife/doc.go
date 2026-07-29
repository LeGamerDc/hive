// Package svclife 是服务启停生命周期管理框架：把进程拆成若干 Component，声明它们之间的依赖，
// 框架按依赖的拓扑序编排启动与停止，并统一处理超时、回滚、信号与退出码。
//
// 核心规则只有一条 ——「依赖即顺序」：若 A 依赖 B，则 B 先于 A 启动，A 先于 B 停止。
// 为什么这么设计、有哪些不变量与取舍，见本包目录下的 README.md；本文档只讲怎么用。
//
// # 概念
//
//   - App：生命周期容器。New(opts...) 构造，Run() 驱动到进程退出。
//   - Component：最小生命周期单元，用 WithComponent(name, init, opts...) 注册。
//   - init：组件构造函数，由框架在 New() 内按拓扑序反射调用一次，只做校验 + 注册回调。
//   - Lifecycle：注入给 init 的句柄，用它注册 Start/BeforeStop/Stop/AfterStop 回调。
//   - 依赖：用 DependsOn("name") 显式声明，或由 DI 的类型匹配自动推导。
//   - LifecycleObserver：可选的 App 级横切观察者，见 WithLifecycleObserver。
//
// 阶段顺序：Init（拓扑序）→ Start（拓扑序）→ [运行] → BeforeStop（逆序）→ 全局屏障 →
// Stop（逆序）→ [等待 exit] → AfterStop（逆序）。
//
// # 最小可用示例
//
//	func main() {
//		app, err := svclife.New(
//			svclife.WithName("my-service"),
//
//			// db：被依赖方。init 内只构造对象 + 注册回调，连接放到 Start。
//			svclife.WithComponent("db", func(lc svclife.Lifecycle) error {
//				db := newDBClient() // 仅构造对象，尚未连接
//				lc.SetStart(func(ctx context.Context) error { return db.Connect(ctx) })
//				lc.SetStop(func(ctx context.Context) error { return db.Close() })
//				return nil
//			}),
//
//			// grpc-server：依赖 db ⇒ db 先 Start、server 先 Stop。
//			svclife.WithComponent("grpc-server", func(lc svclife.Lifecycle) error {
//				s := grpc.NewServer()
//				lc.SetStart(func(ctx context.Context) error {
//					lis, err := net.Listen("tcp", ":50051")
//					if err != nil {
//						return err // 已启动的 db 会被完整回滚
//					}
//					// Serve 阻塞，必须放到后台 goroutine，让 Start 立即返回。
//					go func() {
//						if e := s.Serve(lis); e != nil && !errors.Is(e, grpc.ErrServerStopped) {
//							logger.Error("grpc server stopped unexpectedly", zap.Error(e))
//							lc.Shutdown(svclife.QuitModeFault)
//						}
//					}()
//					return nil
//				})
//				lc.SetStop(func(ctx context.Context) error { s.GracefulStop(); return nil })
//				return nil
//			}, svclife.DependsOn("db")),
//		)
//		if err != nil {
//			logger.Error("svclife.New failed", zap.Error(err))
//			_ = logger.Sync()
//			os.Exit(1)
//		}
//
//		code := app.Run() // 阻塞直到进程该退出
//		_ = logger.Sync() // os.Exit 跳过 defer，必须显式 flush
//		os.Exit(code)
//	}
//
// Run 是唯一的驱动入口：启停阶段由框架内部驱动，不对外暴露可调用的方法。进程内任意位置用
// App.Shutdown / Lifecycle.Shutdown 请求停止，用 App.Quit / App.Stopped 观察
// 「应开始停止主流程」/「已停止」。
//
// # 组件的基本形态
//
// init 由框架反射调用，签名约定为 func(Lifecycle, dep...) (out..., error?)——槽 0 必须是
// Lifecycle，其后 0..n 个 DI 依赖入参；返回 0..n 个 DI 产出 + 末位可选 error。常见形态：
//
//	func(lc svclife.Lifecycle)
//	func(lc svclife.Lifecycle) error
//	func(lc svclife.Lifecycle) (Output, error)          // 产出 Output，供其它组件按类型注入
//	func(lc svclife.Lifecycle, dep *DB) error           // 注入 *DB 依赖
//	func(lc svclife.Lifecycle, dep *DB) (Output, error) // 既消费依赖、又产出
//
// 详细约束见 WithComponent；只提供值、不参与生命周期的对象见 WithProvider。
//
// # Init 三铁律
//
// 违反会导致资源泄漏或行为未定义：
//
//  1. 无副作用：init 只做配置校验、构造纯内存对象、注册回调。不要在 init 体内连接数据库、
//     起 goroutine、开文件、监听端口——这些一律放进 Start 回调。New() 失败不回滚，
//     init 里提前分配的资源会泄漏。
//  2. 资源对称：在 Start 分配的资源，在 Stop（或确需跨停止边界时的 AfterStop）释放；
//     BeforeStop 只做摘流、拒绝新工作等准备动作。
//  3. 注册同步完成：所有 SetStart/SetBeforeStop/SetStop/SetAfterStop 必须在 init 返回前
//     调用。init 返回后（例如在某个 goroutine 里）再调 Set* 属用户错误、行为未定义。
//
// 每个组件需「至少注册一个阶段，或至少产出一个 DI 值」，否则 New() 报 ErrComponentNoHook。
//
// 各阶段该放什么：
//
//	Init       拓扑序   校验配置、构造内存对象、Set* 注册回调
//	Start      拓扑序   真正分配资源：建连接、占端口、起后台 goroutine
//	BeforeStop 逆拓扑序 准备停止：摘流、拒绝新工作、置 draining
//	Stop       逆拓扑序 真正停止：关连接/server、等后台任务退出、释放资源
//	AfterStop  逆拓扑序 所有 Stop 完成后的收尾：解注册、关健康端点、最终清理
//
// # 模式一：阻塞型服务 / 后台任务
//
// 凡是「会一直运行」的逻辑（HTTP/gRPC Serve、消费循环、定时任务），都在 Start 里用 go 起后台
// goroutine 让 Start 立刻返回，并在 Stop 里协作式停止它：
//
//	svclife.WithComponent("worker", func(lc svclife.Lifecycle) error {
//		stop := make(chan struct{}) // 纯内存对象，可在 init 创建
//		done := make(chan struct{})
//		lc.SetStart(func(ctx context.Context) error {
//			go func() {
//				defer close(done)
//				ticker := time.NewTicker(time.Second)
//				defer ticker.Stop()
//				for {
//					select {
//					case <-stop:
//						return
//					case <-ticker.C:
//						doOneRound()
//					}
//				}
//			}()
//			return nil // Start 不阻塞
//		})
//		lc.SetStop(func(ctx context.Context) error {
//			close(stop)
//			select {
//			case <-done: // 等后台 goroutine 退出
//				return nil
//			case <-ctx.Done(): // 尊重 StopTimeout，避免无限等待
//				return ctx.Err()
//			}
//		})
//		return nil
//	})
//
// # 模式二：子服务退出即关闭整个 App
//
// 当某个 server 的 Serve 返回意味着「服务已不可用，应该关停进程」时，先记录业务错误，再请求 fault：
//
//	go func() {
//		err := s.Serve(lis) // 阻塞直到 server 退出
//		if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
//			logger.Error("server stopped unexpectedly", zap.Error(err))
//			lc.Shutdown(svclife.QuitModeFault)
//		}
//		// 仅忽略由 Stop/Shutdown 触发的预期返回（这里是 ErrServerStopped）。
//	}()
//
// 要点：只放过由 Stop 主动触发的预期返回；其它任何代表「服务已不可用」的返回都应记录错误并请求
// fault，否则 App 会继续挂起。启动期发生的 fault 仍按启动失败 ExitStartFail(1) 分类。
//
// # 模式三：跨停止边界协调（BeforeStop / AfterStop）
//
// BeforeStop 与 Stop 都按逆拓扑序执行，但二者之间有全局屏障：所有组件的 BeforeStop 完成后，
// 才开始任何 Stop。当某个清理动作还必须发生在「所有组件都 Stop 之后且 exit 闸门已打开」时，
// 用 AfterStop。典型是服务注册中心（naming，依赖 server）：
//
//	svclife.WithComponent("naming", func(lc svclife.Lifecycle) error {
//		lc.SetStart(func(ctx context.Context) error { return register(ctx) })
//		// server 仍在跑，先通知上游把流量迁走
//		lc.SetBeforeStop(func(ctx context.Context) error { return setMigrating(ctx) })
//		// server 已停，彻底解注册
//		lc.SetAfterStop(func(ctx context.Context) error { return deregister(ctx) })
//		return nil
//	}, svclife.DependsOn("grpc-server"))
//
// 时序：naming.BeforeStop → 全局屏障 → grpc-server.Stop → 等待 exit → naming.AfterStop。
// 更完整的可运行示例见 examples 子目录。
//
// # 模式四：超时与卡死防护
//
// 每个 hook 可设 per-hook 超时（WithHookTimeout）；App 级按阶段分别提供 WithStartTimeout /
// WithBeforeStopTimeout / WithStopTimeout / WithAfterStopTimeout。hook 实际拿到的 deadline 是
// 两者中更近的那个。超时后框架的动作由 TimeoutPolicy 决定：
//
//	// per-hook 超时，超时后框架同步等待（TimeoutWait 默认）：hook 必须自己尊重 ctx
//	lc.SetStart(connectDB, svclife.WithHookTimeout(5*time.Second))
//
//	// 宁可泄漏也不能挂住整个停止流程（解注册走远端、可能卡住）
//	lc.SetAfterStop(deregister, svclife.LeakOnTimeout(2*time.Second))
//
// 默认 TimeoutWait 下，不响应 ctx 的 hook 会永久挂住所在 phase——App 级超时也救不了。
// 要么让 hook 监听 ctx.Done()，要么对它显式用 LeakOnTimeout。
//
// # 停止请求与退出码
//
// Shutdown(mode) 非阻塞、并发安全，重复请求只会按 unset < maintain < quit < fault 升级：
// QuitModeMaintain 执行 BeforeStop 与 Stop 后停在 exit 闸门（等待后续终止请求或
// MaintainTimeout）；QuitModeQuit 执行完整停止并正常退出；QuitModeFault 执行完整停止并以
// ExitRuntimeError(7) 退出。SIGINT/SIGTERM 会打开 stop 与 exit 闸门，但不覆盖已有业务 mode。
//
// 退出码完全由框架按生命周期结果预定义，用户不可自定义数值，取值与落定优先级见 ExitCode。
//
// # 日志
//
// 框架日志走包级 github.com/legamerdc/hive/logger，缺省 JSON 输出（Info/Warn 走 stdout，
// Error 及以上走 stderr），无需初始化；如需替换后端在 main 里 logger.SetGlobalLogger(...) 即可。
package svclife
