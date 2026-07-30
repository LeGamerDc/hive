package examples_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/legamerdc/hive/svclife"
	"github.com/legamerdc/hive/svclife/examples"
)

// fakeChecker 是 examples.Checker 的测试实现，可在运行期安全切换返回的错误（-race 安全）。
type fakeChecker struct {
	name   string
	mu     sync.Mutex
	err    error
	called atomic.Bool
}

func newFakeChecker(name string) *fakeChecker { return &fakeChecker{name: name} }

func (c *fakeChecker) setError(err error) {
	c.mu.Lock()
	c.err = err
	c.mu.Unlock()
}

func (c *fakeChecker) Name() string { return c.name }

func (c *fakeChecker) Check(_ context.Context) error {
	c.called.Store(true)
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

// readinessStatus GET /ready 并解析响应体的 status 字段。
func readinessStatus(t *testing.T, client *http.Client, url string) (int, string) {
	t.Helper()
	status, body, err := httpGet(client, url)
	if err != nil {
		t.Fatalf("GET %s 失败: %v", url, err)
	}
	var resp map[string]any
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatalf("解析 %s 响应失败: %v (body=%s)", url, err, body)
	}
	s, _ := resp["status"].(string)
	return status, s
}

// TestHealthCheckLivenessReadiness 验证存活/就绪端点与 Checker 通过/失败的响应。
func TestHealthCheckLivenessReadiness(t *testing.T) {
	lis := mustListen(t)
	addr := lis.Addr().String()
	checker := newFakeChecker("db")

	app, err := svclife.New(
		svclife.WithComponent("health",
			examples.HealthCheck(addr,
				examples.WithHealthCheckListener(lis),
				examples.WithChecker(checker))),
	)
	if err != nil {
		t.Fatalf("svclife.New 失败: %v", err)
	}
	done := runApp(app)
	client := newTestHTTPClient()
	waitReachable(t, client, "http://"+addr+"/health")

	// liveness 恒 200
	if status, _, err := httpGet(client, "http://"+addr+"/health"); err != nil || status != http.StatusOK {
		t.Errorf("/health 期望 200, got status=%d err=%v", status, err)
	}

	// checker 通过 ⇒ readiness 200 "ready"
	if status, s := readinessStatus(t, client, "http://"+addr+"/ready"); status != http.StatusOK || s != "ready" {
		t.Errorf("checker 通过时 /ready 期望 200/ready, got status=%d status_field=%q", status, s)
	}
	if !checker.called.Load() {
		t.Error("checker 应被 /ready 调用")
	}

	// checker 失败 ⇒ readiness 503 "unhealthy"
	checker.setError(errors.New("db connection refused"))
	if status, s := readinessStatus(t, client, "http://"+addr+"/ready"); status != http.StatusServiceUnavailable || s != "unhealthy" {
		t.Errorf("checker 失败时 /ready 期望 503/unhealthy, got status=%d status_field=%q", status, s)
	}

	app.Shutdown(svclife.QuitModeQuit)
	<-done
	assertEventuallyUnreachable(t, client, "http://"+addr+"/health")
}

// TestHealthCheckDrainBeforeDependencyStop 验证 drain 语义：
// health.BeforeStop 置 not-ready，BeforeStop 全局屏障保证它先于 server.Stop，
// 且 health.AfterStop(关端口) 在所有 Stop 完成后才执行。
// 用一个「阻塞的 server.Stop」捕获 drain 窗口：此刻 /ready=503 而 /health 仍 200、端口仍开。
func TestHealthCheckDrainBeforeDependencyStop(t *testing.T) {
	lis := mustListen(t)
	addr := lis.Addr().String()
	checker := newFakeChecker("db")

	stopEntered := make(chan struct{})
	releaseStop := make(chan struct{})

	app, err := svclife.New(
		svclife.WithComponent("server", func(lc svclife.Lifecycle) error {
			lc.SetStart(func(_ context.Context) error { return nil })
			lc.SetStop(func(ctx context.Context) error {
				close(stopEntered)
				select {
				case <-releaseStop:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			return nil
		}),
		svclife.WithComponent("health",
			examples.HealthCheck(addr,
				examples.WithHealthCheckListener(lis),
				examples.WithChecker(checker)),
			svclife.DependsOn("server")),
	)
	if err != nil {
		t.Fatalf("svclife.New 失败: %v", err)
	}
	done := runApp(app)
	client := newTestHTTPClient()
	waitReachable(t, client, "http://"+addr+"/ready")
	if status, s := readinessStatus(t, client, "http://"+addr+"/ready"); status != http.StatusOK || s != "ready" {
		t.Fatalf("运行期 /ready 期望 200/ready, got status=%d status_field=%q", status, s)
	}

	// 触发优雅停止：先执行 health.BeforeStop(drain)，跨过全局屏障后再跑阻塞的 server.Stop。
	app.Shutdown(svclife.QuitModeQuit)

	// 等 server.Stop 进入 ⇒ 所有 BeforeStop 已完成、health.AfterStop 尚未执行。
	select {
	case <-stopEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("server.Stop 未在预期时间内进入")
	}

	// drain 窗口：readiness 转 503（not ready），liveness 仍 200、端口仍开。
	if status, s := readinessStatus(t, client, "http://"+addr+"/ready"); status != http.StatusServiceUnavailable || s != "not ready" {
		t.Errorf("drain 期间 /ready 期望 503/not ready, got status=%d status_field=%q", status, s)
	}
	if status, _, err := httpGet(client, "http://"+addr+"/health"); err != nil || status != http.StatusOK {
		t.Errorf("drain 期间 /health 期望 200, got status=%d err=%v", status, err)
	}

	close(releaseStop)
	if code := <-done; code != int(svclife.ExitSuccess) {
		t.Fatalf("退出码 = %d，期望 ExitSuccess(%d)", code, svclife.ExitSuccess)
	}

	// AfterStop 已执行 ⇒ 健康端口关闭。
	assertEventuallyUnreachable(t, client, "http://"+addr+"/health")
}

// TestHealthCheckCustomPaths 验证自定义 liveness/readiness 路径生效。
func TestHealthCheckCustomPaths(t *testing.T) {
	lis := mustListen(t)
	addr := lis.Addr().String()

	app, err := svclife.New(
		svclife.WithComponent("health",
			examples.HealthCheck(addr,
				examples.WithHealthCheckListener(lis),
				examples.WithLivenessPath("/livez"),
				examples.WithReadinessPath("/readyz"))),
	)
	if err != nil {
		t.Fatalf("svclife.New 失败: %v", err)
	}
	done := runApp(app)
	defer func() { app.Shutdown(svclife.QuitModeQuit); <-done }()

	client := newTestHTTPClient()
	waitReachable(t, client, "http://"+addr+"/livez")
	if status, _, err := httpGet(client, "http://"+addr+"/livez"); err != nil || status != http.StatusOK {
		t.Errorf("/livez 期望 200, got status=%d err=%v", status, err)
	}
	if status, s := readinessStatus(t, client, "http://"+addr+"/readyz"); status != http.StatusOK || s != "ready" {
		t.Errorf("/readyz 期望 200/ready, got status=%d status_field=%q", status, s)
	}
}

// TestHealthCheckConfigValidation 验证非法配置在 New(init) 阶段即报错。
func TestHealthCheckConfigValidation(t *testing.T) {
	cases := []struct {
		name string
		init func(svclife.Lifecycle) error
	}{
		{"no addr", examples.HealthCheck("")},
		{"liveness no slash", examples.HealthCheck(":0", examples.WithLivenessPath("health"))},
		{"empty readiness", examples.HealthCheck(":0", examples.WithReadinessPath(""))},
		{"same path", examples.HealthCheck(":0",
			examples.WithLivenessPath("/x"), examples.WithReadinessPath("/x"))},
		{"nil checker", examples.HealthCheck(":0", examples.WithChecker(nil))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := svclife.New(svclife.WithComponent("health", tc.init))
			if err == nil {
				t.Fatalf("非法配置 %q 时 New 应返回错误", tc.name)
			}
			if _, ok := errors.AsType[*svclife.InitError](err); !ok {
				t.Errorf("期望 *svclife.InitError，实际 %T: %v", err, err)
			}
		})
	}
}
