package examples_test

import (
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/legamerdc/hive/svclife"
)

// runApp 在后台用唯一对外入口 Run 驱动 App，返回退出码 channel。真实消费者只能经 Run 启停，
// 故测试也照此驱动：在「运行中」做断言，再用 Shutdown 触发优雅停止、<-done 等 Run 返回。
func runApp(app *svclife.App) <-chan int {
	done := make(chan int, 1)
	go func() { done <- app.Run() }()
	return done
}

// waitReachable 轮询 url 直到返回 200（视作 Start 完成、服务就绪），或超时报错。
func waitReachable(t *testing.T, client *http.Client, url string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if status, _, err := httpGet(client, url); err == nil && status == http.StatusOK {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("expected %s to become reachable after start", url)
}

// waitFor 轮询 cond 直到为真，或超时报错（用于无 HTTP 端点时判定 Start 完成）。
func waitFor(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("超时等待条件: %s", msg)
}

// mustListen 在 127.0.0.1 上分配一个空闲端口的 listener，并注册 Cleanup 关闭。
// 把已监听的 listener 注入组件（WithMetricsListener / WithHealthCheckListener 等），既能拿到实际端口，
// 又规避「Listen→Close→重用同一 addr」的 TOCTOU 竞态（见各组件 doc）。
func mustListen(t *testing.T) net.Listener {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	return lis
}

// newTestHTTPClient 返回带超时的 HTTP client，避免 server 关闭后测试死等。
func newTestHTTPClient() *http.Client {
	return &http.Client{Timeout: 2 * time.Second}
}

// httpGet 执行 GET，返回状态码与响应体。
func httpGet(client *http.Client, url string) (int, string, error) {
	resp, err := client.Get(url)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, "", err
	}
	return resp.StatusCode, string(body), nil
}

// assertEventuallyUnreachable 轮询直到对 url 的请求失败（server 已关闭），或超时报错。
func assertEventuallyUnreachable(t *testing.T, client *http.Client, url string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, _, err := httpGet(client, url); err != nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Errorf("expected %s to become unreachable after stop", url)
}
