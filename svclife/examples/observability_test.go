package examples_test

import (
	"errors"
	"net/http"
	"testing"

	"github.com/legamerdc/hive/svclife"
	"github.com/legamerdc/hive/svclife/examples"
)

// TestObservabilityMetrics 验证 metrics 端点在 Start 后可访问、Stop 后关闭。
func TestObservabilityMetrics(t *testing.T) {
	lis := mustListen(t)
	addr := lis.Addr().String()

	app, err := svclife.New(
		svclife.WithComponent("observability",
			examples.Observability(examples.WithMetricsListener(lis))),
	)
	if err != nil {
		t.Fatalf("svclife.New 失败: %v", err)
	}

	done := runApp(app)
	client := newTestHTTPClient()
	waitReachable(t, client, "http://"+addr+"/metrics")

	status, body, err := httpGet(client, "http://"+addr+"/metrics")
	if err != nil {
		t.Fatalf("GET /metrics 失败: %v", err)
	}
	if status != http.StatusOK {
		t.Errorf("/metrics 状态码 = %d，期望 200", status)
	}
	if body == "" {
		t.Error("/metrics 响应体为空，期望含 Prometheus 指标")
	}

	app.Shutdown(svclife.QuitModeQuit)
	<-done
	assertEventuallyUnreachable(t, client, "http://"+addr+"/metrics")
}

// TestObservabilityPprof 验证 pprof 端点在 Start 后可访问。
func TestObservabilityPprof(t *testing.T) {
	lis := mustListen(t)
	addr := lis.Addr().String()

	app, err := svclife.New(
		svclife.WithComponent("observability",
			examples.Observability(examples.WithPprofListener(lis))),
	)
	if err != nil {
		t.Fatalf("svclife.New 失败: %v", err)
	}
	done := runApp(app)
	defer func() { app.Shutdown(svclife.QuitModeQuit); <-done }()

	client := newTestHTTPClient()
	waitReachable(t, client, "http://"+addr+"/debug/pprof/")
	for _, path := range []string{"/debug/pprof/", "/debug/pprof/cmdline", "/debug/pprof/symbol"} {
		status, _, err := httpGet(client, "http://"+addr+path)
		if err != nil {
			t.Fatalf("GET %s 失败: %v", path, err)
		}
		if status != http.StatusOK {
			t.Errorf("GET %s 状态码 = %d，期望 200", path, status)
		}
	}
}

// TestObservabilityRequiresEndpoint 验证未配置任何端点时 New 报错（init 校验）。
func TestObservabilityRequiresEndpoint(t *testing.T) {
	_, err := svclife.New(
		svclife.WithComponent("observability", examples.Observability()),
	)
	if err == nil {
		t.Fatal("未配置端点时 New 应返回错误")
	}
	if _, ok := errors.AsType[*svclife.InitError](err); !ok {
		t.Errorf("期望 *svclife.InitError，实际 %T: %v", err, err)
	}
}

// TestObservabilitySharedTarget 验证 metrics 与 pprof 指向同一监听目标时，
// 合并到同一个 server 上、两组路由都可访问（最常见的「单 debug 端口」用法）。
func TestObservabilitySharedTarget(t *testing.T) {
	lis := mustListen(t)
	addr := lis.Addr().String()

	// 同一个 listener 同时用作 metrics 与 pprof ⇒ 合并为一个 server。
	app, err := svclife.New(
		svclife.WithComponent("observability",
			examples.Observability(
				examples.WithMetricsListener(lis),
				examples.WithPprofListener(lis),
			)),
	)
	if err != nil {
		t.Fatalf("svclife.New 失败: %v", err)
	}
	done := runApp(app)
	defer func() { app.Shutdown(svclife.QuitModeQuit); <-done }()

	client := newTestHTTPClient()
	waitReachable(t, client, "http://"+addr+"/metrics")
	// 同一端口上 /metrics 与 /debug/pprof/ 都应路由正确、返回 200。
	for _, path := range []string{"/metrics", "/debug/pprof/", "/debug/pprof/cmdline"} {
		status, _, err := httpGet(client, "http://"+addr+path)
		if err != nil {
			t.Fatalf("GET %s 失败: %v", path, err)
		}
		if status != http.StatusOK {
			t.Errorf("GET %s 状态码 = %d，期望 200", path, status)
		}
	}
}

// TestObservabilityHalfStartCleanup 验证 Start 中途失败（pprof 端口被占用）时，
// 已启动的 metrics server 被清理（框架不回滚失败组件自身的任何停止 hook）。
func TestObservabilityHalfStartCleanup(t *testing.T) {
	metricsLis := mustListen(t)
	metricsAddr := metricsLis.Addr().String()

	// 占用一个端口，作为 pprof 的 addr 让 net.Listen 失败。
	occupied := mustListen(t)
	occupiedAddr := occupied.Addr().String()

	app, err := svclife.New(
		svclife.WithComponent("observability",
			examples.Observability(
				examples.WithMetricsListener(metricsLis),
				examples.WithPprof(occupiedAddr),
			)),
	)
	if err != nil {
		t.Fatalf("svclife.New 失败: %v", err)
	}

	// Run 驱动：pprof 端口被占用 ⇒ Start 失败，Run 立即返回 ExitStartFail。
	if code := app.Run(); code != int(svclife.ExitStartFail) {
		t.Fatalf("退出码 = %d，期望 ExitStartFail(%d)", code, svclife.ExitStartFail)
	}
	var startErr *svclife.StartError
	if reason := app.ExitReason(); !errors.As(reason.Err, &startErr) {
		t.Errorf("期望 ExitReason.Err 为 *svclife.StartError，实际 %T: %v", reason.Err, reason.Err)
	}

	// metrics server 应已被半启动清理关闭（其端口不再可访问）。
	assertEventuallyUnreachable(t, newTestHTTPClient(), "http://"+metricsAddr+"/metrics")
}
