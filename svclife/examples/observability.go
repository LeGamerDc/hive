package examples

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/legamerdc/hive/logger"
	"github.com/legamerdc/hive/svclife"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
)

// Observability 返回「可观测性端点」组件的 svclife init 函数，演示「在 Start 内同步占用端口、
// 失败即让 Start 返回 error（从而触发回滚）」的阻塞型服务接入模式。
//
// 它按需暴露两组 HTTP 路由（至少配置一组，否则 init 报错）：
//   - metrics：Prometheus 抓取端点 /metrics（WithMetrics）。
//   - pprof  ：运行时性能剖析端点 /debug/pprof/*（WithPprof）。
//
// **共用端口**：metrics 与 pprof 只是不同的 URL，二者指向**同一监听目标**（相同 addr 或相同
// listener）时会**合并到同一个 http.Server / ServeMux** 一起对外服务——这是最常见的用法
// （一个 debug 端口同时提供 /metrics 与 /debug/pprof/）。指向不同目标时才分别起两个 server
// （例如把仅内网的 pprof 与可被抓取的 metrics 拆到不同端口）。
//
// 本组件各阶段职责：
//   - Init  ：仅校验配置、注册回调，不占用任何端口（遵循「Init 无副作用」）。
//   - Start ：为每个监听目标**同步** net.Listen——端口被占用会立刻返回 error，让框架按
//     启动失败回滚已启动组件；全部监听成功后才用后台 goroutine Serve。
//   - Stop  ：对所有已启动 server 调用 Shutdown(ctx)（协作式响应 StopTimeout），错误聚合返回。
//
// 与 healthcheck 不同，metrics/pprof 属**非核心**辅助端点：后台 Serve 意外退出仅记日志，
// **不**调用 lc.Shutdown 关停 App（健康检查那种核心端点才会自杀式关停，见 healthcheck.go）。
//
// 用法（共用一个 debug 端口，最常见）：
//
//	app, _ := svclife.New(
//	    svclife.WithComponent("observability",
//	        examples.Observability(
//	            examples.WithMetrics("127.0.0.1:6060"),
//	            examples.WithPprof("127.0.0.1:6060"), // 同 addr ⇒ 与 metrics 合并到一个 server
//	        )),
//	    // ... 其它业务组件
//	)
//
// 也可拆分到不同端口：WithMetrics(":9090") + WithPprof("127.0.0.1:6060")。
// （pprof 暴露面大，生产环境务必仅绑内网/localhost 或加鉴权。）
//
// 测试时用 WithMetricsListener / WithPprofListener 注入已监听的 net.Listener，
// 既能拿到实际端口、又能避免「Listen→Close→重用 addr」的 TOCTOU 竞态（见 observability_test.go）。
func Observability(opts ...ObservabilityOption) func(svclife.Lifecycle) error {
	cfg := obsConfig{}
	for _, opt := range opts {
		opt(&cfg)
	}

	return func(lc svclife.Lifecycle) error {
		// —— Init：仅校验配置，不占端口 ——
		if !cfg.metrics.configured() && !cfg.pprof.configured() {
			return errors.New("observability: at least one of metrics/pprof must be configured")
		}
		// 把 metrics/pprof 按监听目标归并：同目标合并为一个 server，不同目标各起一个。
		groups := cfg.listenGroups()

		// 已启动 server 句柄，供 Stop 关闭。在 Start 内赋值、Stop 内读取，由框架串行驱动，无并发。
		var servers []*http.Server

		lc.SetStart(func(_ context.Context) error {
			// 半启动清理：任一目标监听失败，先关掉本组件已起的 server 再返回 error
			//（框架不会回滚「失败组件自身」的任何停止 hook，故必须在此自行清理，见 README「hook 失败语义」规则 2）。
			started := make([]*http.Server, 0, len(groups))
			cleanup := func() {
				for _, s := range started {
					_ = s.Close()
				}
			}

			for _, g := range groups {
				srv, err := serveGroup(g)
				if err != nil {
					cleanup()
					return err
				}
				started = append(started, srv)
			}

			servers = started
			return nil
		})

		lc.SetStop(func(ctx context.Context) error {
			var errs []error
			for _, srv := range servers {
				if err := srv.Shutdown(ctx); err != nil {
					errs = append(errs, fmt.Errorf("observability: shutdown: %w", err))
				}
			}
			return errors.Join(errs...)
		})

		return nil
	}
}

// obsEndpoint 描述一个 HTTP 端点：通过 addr 字符串（主用法）或注入的 listener（测试/高级用法）配置。
type obsEndpoint struct {
	addr string
	lis  net.Listener
}

func (e obsEndpoint) configured() bool { return e.addr != "" || e.lis != nil }

// sameTarget 判断两个端点是否监听同一个 socket：注入了 listener 则按 listener 同一性比较，
// 否则按非空 addr 字符串相等比较（混用 addr 与 listener 视为不同目标）。
func (e obsEndpoint) sameTarget(o obsEndpoint) bool {
	if e.lis != nil || o.lis != nil {
		return e.lis != nil && e.lis == o.lis
	}
	return e.addr != "" && e.addr == o.addr
}

type obsConfig struct {
	metrics obsEndpoint
	pprof   obsEndpoint
}

// route 是要注册到 ServeMux 的一条路由。
type route struct {
	pattern string
	handler http.Handler
}

// listenGroup 是「一个监听目标 + 挂在其上的若干路由」，对应一个 http.Server。
type listenGroup struct {
	target obsEndpoint
	routes []route
	name   string // 仅用于日志/错误标识
}

func metricsRoutes() []route {
	return []route{{pattern: "/metrics", handler: promhttp.Handler()}}
}

func pprofRoutes() []route {
	return []route{
		{pattern: "/debug/pprof/", handler: http.HandlerFunc(pprof.Index)},
		{pattern: "/debug/pprof/cmdline", handler: http.HandlerFunc(pprof.Cmdline)},
		{pattern: "/debug/pprof/profile", handler: http.HandlerFunc(pprof.Profile)},
		{pattern: "/debug/pprof/symbol", handler: http.HandlerFunc(pprof.Symbol)},
		{pattern: "/debug/pprof/trace", handler: http.HandlerFunc(pprof.Trace)},
	}
}

// listenGroups 按监听目标归并端点。前置条件：至少一个端点已配置（由 init 校验保证）。
func (c obsConfig) listenGroups() []listenGroup {
	mc, pc := c.metrics.configured(), c.pprof.configured()
	switch {
	case mc && pc && c.metrics.sameTarget(c.pprof):
		// 同目标：合并 metrics + pprof 路由到一个 server（最常见的「单 debug 端口」用法）。
		return []listenGroup{{
			target: c.metrics,
			routes: append(metricsRoutes(), pprofRoutes()...),
			name:   "metrics+pprof",
		}}
	case mc && pc:
		return []listenGroup{
			{target: c.metrics, routes: metricsRoutes(), name: "metrics"},
			{target: c.pprof, routes: pprofRoutes(), name: "pprof"},
		}
	case mc:
		return []listenGroup{{target: c.metrics, routes: metricsRoutes(), name: "metrics"}}
	default: // pc
		return []listenGroup{{target: c.pprof, routes: pprofRoutes(), name: "pprof"}}
	}
}

// ObservabilityOption 配置 Observability 组件。
type ObservabilityOption func(*obsConfig)

// WithMetrics 启用 Prometheus 指标端点，监听在 addr（如 ":9090"）。
// 与 WithPprof 配相同 addr 时，两者合并到同一个 server 一起服务。
func WithMetrics(addr string) ObservabilityOption {
	return func(c *obsConfig) { c.metrics.addr = addr }
}

// WithPprof 启用 pprof 调试端点，监听在 addr（如 "127.0.0.1:6060"）。
// 注意：pprof 暴露大量运行时信息，生产环境务必仅绑定内网/localhost 或加鉴权。
func WithPprof(addr string) ObservabilityOption {
	return func(c *obsConfig) { c.pprof.addr = addr }
}

// WithMetricsListener 直接提供已监听的 metrics listener（覆盖 WithMetrics 的 addr）。
// 高级/测试用：调用方负责在 App 从未 Start 时关闭它（Start 成功后由组件 Stop 关闭）。
// 若把同一个 listener 同时传给 WithPprofListener，两组路由合并到该 listener 上的一个 server。
func WithMetricsListener(lis net.Listener) ObservabilityOption {
	return func(c *obsConfig) { c.metrics.lis = lis }
}

// WithPprofListener 直接提供已监听的 pprof listener（覆盖 WithPprof 的 addr）。见 WithMetricsListener。
func WithPprofListener(lis net.Listener) ObservabilityOption {
	return func(c *obsConfig) { c.pprof.lis = lis }
}

// serveGroup 为一个监听目标构造 mux（注册其全部路由）+ http.Server，同步取得 listener
// （注入优先，否则 net.Listen），成功后用后台 goroutine Serve。同步监听使「端口被占用」
// 能在 Start 阶段被框架感知（返回 error → 回滚），而非沉默地在后台失败。
func serveGroup(g listenGroup) (*http.Server, error) {
	mux := http.NewServeMux()
	for _, rt := range g.routes {
		mux.Handle(rt.pattern, rt.handler)
	}

	lis := g.target.lis
	if lis == nil {
		var err error
		lis, err = net.Listen("tcp", g.target.addr)
		if err != nil {
			return nil, fmt.Errorf("observability: %s listen %q: %w", g.name, g.target.addr, err)
		}
	}

	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		// Serve 在 Shutdown/Close 后返回 ErrServerClosed（预期），其它错误才是异常。
		if err := srv.Serve(lis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("observability: server exited unexpectedly",
				zap.String("endpoint", g.name), zap.Error(err))
		}
	}()
	return srv, nil
}
