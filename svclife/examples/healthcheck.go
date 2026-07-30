package examples

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/legamerdc/hive/logger"
	"github.com/legamerdc/hive/svclife"
	"go.uber.org/zap"
)

// Checker 是单个就绪检查项的接口（如检查 DB 连接、缓存可达性）。
// 由调用方注入（WithChecker），便于测试用 fake 实现替换。
type Checker interface {
	// Name 返回检查项名称，出现在 /ready 响应体中。
	Name() string
	// Check 执行一次检查，返回 nil 表示健康。应尊重 ctx。
	Check(ctx context.Context) error
}

// HealthCheck 返回「HTTP 健康检查端点」组件的 svclife init 函数，演示两点：
//  1. 阻塞型 HTTP 服务的接入（Start 同步占端口 + 后台 Serve；端口冲突让 Start 失败并回滚）。
//  2. 用 BeforeStop/AfterStop 拆分实现「优雅摘流量」——它是一个 **drain coordinator**。
//
// 端点：
//   - liveness（默认 /health）：进程存活探针，**恒返回 200**，直到健康 server 真正关闭。
//   - readiness（默认 /ready）：就绪探针。ready=true 且所有 Checker 通过才 200，否则 503。
//
// 各阶段职责：
//   - Init     ：校验配置（path 合法、checker 非 nil）、注册回调，不占端口。
//   - Start    ：同步 net.Listen（失败即 Start error → 回滚），后台 Serve，置 ready=true。
//   - BeforeStop：置 ready=false——/ready 立即转 503，上游负载均衡据此把流量迁走（drain），
//     但 /health 仍 200、健康 server 仍在跑，避免编排器误判进程已死而提前 kill。
//   - AfterStop：所有组件 Stop 完成后才 Shutdown 健康 server（彻底关闭端点）。
//
// BeforeStop 与 Stop 之间有全局屏障，因此 readiness 一定先于任何组件的 Stop 转为 503。
// 若还要求 health 与业务 server 的 Start 或各自 BeforeStop 存在先后关系，应显式 DependsOn；
// 例如 health DependsOn server 时，server 先 Start，health 先 BeforeStop。
//
// 用法：
//
//	app, _ := svclife.New(
//	    svclife.WithComponent("grpc-server", initGrpcServer),
//	    svclife.WithComponent("health",
//	        examples.HealthCheck(":8080",
//	            examples.WithChecker(dbChecker),
//	            examples.WithReadinessPath("/readyz"),
//	        ),
//	        svclife.DependsOn("grpc-server"), // server 先 Start，health 先 BeforeStop
//	    ),
//	)
//
// 测试时用 WithHealthCheckListener 注入已监听的 listener（拿到实际端口、规避 TOCTOU，见 healthcheck_test.go）。
func HealthCheck(addr string, opts ...HealthCheckOption) func(svclife.Lifecycle) error {
	cfg := healthConfig{
		addr:          addr,
		livenessPath:  "/health",
		readinessPath: "/ready",
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	return func(lc svclife.Lifecycle) error {
		// —— Init：校验配置 ——
		if cfg.addr == "" && cfg.lis == nil {
			return errors.New("healthcheck: addr or listener is required")
		}
		if err := validatePath("liveness", cfg.livenessPath); err != nil {
			return err
		}
		if err := validatePath("readiness", cfg.readinessPath); err != nil {
			return err
		}
		if cfg.livenessPath == cfg.readinessPath {
			return fmt.Errorf("healthcheck: liveness and readiness path must differ (both %q)", cfg.livenessPath)
		}
		for _, c := range cfg.checkers {
			if c == nil {
				return errors.New("healthcheck: nil checker")
			}
		}

		var ready atomic.Bool
		var srv *http.Server

		lc.SetStart(func(_ context.Context) error {
			lis := cfg.lis
			if lis == nil {
				var err error
				lis, err = net.Listen("tcp", cfg.addr)
				if err != nil {
					return fmt.Errorf("healthcheck: listen %q: %w", cfg.addr, err)
				}
			}

			mux := http.NewServeMux()
			mux.HandleFunc(cfg.livenessPath, handleLiveness)
			mux.HandleFunc(cfg.readinessPath, newReadinessHandler(&ready, cfg.checkers))
			srv = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}

			// 先置 ready 再 Serve，避免首个请求在 ready 置位前命中 503。
			ready.Store(true)
			go func() {
				// 健康端点是**核心**能力：后台 Serve 意外退出（非 ErrServerClosed）意味着无法再上报
				// 健康状态，自杀式关停 App（区别于 observability 仅记日志）。
				if err := srv.Serve(lis); err != nil && !errors.Is(err, http.ErrServerClosed) {
					logger.Error("healthcheck server stopped unexpectedly",
						zap.Error(fmt.Errorf("healthcheck: serve: %w", err)))
					lc.Shutdown(svclife.QuitModeFault)
				}
			}()
			return nil
		})

		// BeforeStop：drain——置 not-ready，让 /ready 转 503；任何 Stop 都尚未开始。
		lc.SetBeforeStop(func(_ context.Context) error {
			ready.Store(false)
			return nil
		})

		// AfterStop：所有组件 Stop 完成后才关闭健康 server。
		lc.SetAfterStop(func(ctx context.Context) error {
			if srv != nil {
				return srv.Shutdown(ctx)
			}
			return nil
		})

		return nil
	}
}

type healthConfig struct {
	addr          string
	lis           net.Listener
	livenessPath  string
	readinessPath string
	checkers      []Checker
}

// HealthCheckOption 配置 HealthCheck 组件。
type HealthCheckOption func(*healthConfig)

// WithLivenessPath 设置存活探针路径（默认 /health）。
func WithLivenessPath(path string) HealthCheckOption {
	return func(c *healthConfig) { c.livenessPath = path }
}

// WithReadinessPath 设置就绪探针路径（默认 /ready）。
func WithReadinessPath(path string) HealthCheckOption {
	return func(c *healthConfig) { c.readinessPath = path }
}

// WithChecker 追加一个就绪检查项。/ready 在 ready=true 时会逐个调用，任一失败即整体 503。
func WithChecker(checker Checker) HealthCheckOption {
	return func(c *healthConfig) { c.checkers = append(c.checkers, checker) }
}

// WithHealthCheckListener 直接提供已监听的 listener（覆盖 addr）。高级/测试用，见 WithMetricsListener。
func WithHealthCheckListener(lis net.Listener) HealthCheckOption {
	return func(c *healthConfig) { c.lis = lis }
}

// checkResult 表示单个 Checker 的结果。
type checkResult struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

// readinessResponse 是 /ready 的响应体。
type readinessResponse struct {
	Status string        `json:"status"`
	Checks []checkResult `json:"checks,omitempty"`
}

func validatePath(kind, path string) error {
	if path == "" {
		return fmt.Errorf("healthcheck: %s path must not be empty", kind)
	}
	if !strings.HasPrefix(path, "/") {
		return fmt.Errorf("healthcheck: %s path %q must start with '/'", kind, path)
	}
	return nil
}

// handleLiveness 恒返回 200——只要进程在跑、健康 server 未关闭，存活探针就通过。
func handleLiveness(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	// map[string]string 恒可编码，唯一的错误来源是写 ResponseWriter；此时响应头已发出，无从补救。
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"}) //nolint:errchkjson // 见上

}

// newReadinessHandler 构造就绪探针 handler：ready=false 直接 503；否则逐个跑 Checker，
// 全通过 200("ready")，有失败 503("unhealthy")。
func newReadinessHandler(ready *atomic.Bool, checkers []Checker) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		if !ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(readinessResponse{Status: "not ready"})
			return
		}

		checks := make([]checkResult, 0, len(checkers))
		allHealthy := true
		for _, c := range checkers {
			res := checkResult{Name: c.Name(), Status: "pass"}
			if err := c.Check(r.Context()); err != nil {
				res.Status = "fail"
				res.Error = err.Error()
				allHealthy = false
			}
			checks = append(checks, res)
		}

		resp := readinessResponse{Status: "ready", Checks: checks}
		if allHealthy {
			w.WriteHeader(http.StatusOK)
		} else {
			resp.Status = "unhealthy"
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(resp)
	}
}
