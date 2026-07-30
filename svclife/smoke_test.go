package svclife_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	svclife "github.com/legamerdc/hive/svclife"
)

// 端到端冒烟：验证依赖拓扑序的 Start/BeforeStop/Stop/AfterStop 顺序、Shutdown 触发、Run 退出码。
func TestSmokeOrderAndShutdown(t *testing.T) {
	var mu sync.Mutex
	var events []string
	record := func(e string) { mu.Lock(); events = append(events, e); mu.Unlock() }

	app, err := svclife.New(
		svclife.WithName("smoke"),
		svclife.WithComponent("db", func(lc svclife.Lifecycle) error {
			lc.SetStart(func(ctx context.Context) error { record("db.start"); return nil })
			lc.SetBeforeStop(func(ctx context.Context) error { record("db.beforestop"); return nil })
			lc.SetStop(func(ctx context.Context) error { record("db.stop"); return nil })
			return nil
		}),
		svclife.WithComponent("server", func(lc svclife.Lifecycle) error {
			lc.SetStart(func(ctx context.Context) error { record("server.start"); return nil })
			lc.SetBeforeStop(func(ctx context.Context) error { record("server.beforestop"); return nil })
			lc.SetStop(func(ctx context.Context) error { record("server.stop"); return nil })
			lc.SetAfterStop(func(ctx context.Context) error { record("server.afterstop"); return nil })
			return nil
		}, svclife.DependsOn("db")),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	app.Shutdown(svclife.QuitModeFault)
	select {
	case <-app.Quit():
	case <-time.After(time.Second):
		t.Fatal("Done not closed after Shutdown")
	}

	if err := app.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	want := []string{
		"db.start", "server.start",
		"server.beforestop", "db.beforestop",
		"server.stop", "db.stop", "server.afterstop",
	}
	mu.Lock()
	got := append([]string(nil), events...)
	mu.Unlock()
	if len(got) != len(want) {
		t.Fatalf("event count mismatch: got %v want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("event[%d]=%q want %q (full: %v)", i, got[i], want[i], got)
		}
	}

	if r := app.ExitReason(); r.Code != svclife.ExitRuntimeError || r.Err != nil {
		t.Fatalf("ExitReason={Code:%d Err:%v} want {ExitRuntimeError, nil}", r.Code, r.Err)
	}
}

// New 校验：环依赖应报 ErrCyclicDependency。
func TestSmokeCycleDetected(t *testing.T) {
	_, err := svclife.New(
		svclife.WithComponent("a", func(lc svclife.Lifecycle) { lc.SetStart(func(context.Context) error { return nil }) }, svclife.DependsOn("b")),
		svclife.WithComponent("b", func(lc svclife.Lifecycle) { lc.SetStart(func(context.Context) error { return nil }) }, svclife.DependsOn("a")),
	)
	if !errors.Is(err, svclife.ErrCyclicDependency) {
		t.Fatalf("want ErrCyclicDependency, got %v", err)
	}
}

// Start 失败回滚：server.start 报错，应回滚已 Start 的 db。
func TestSmokeStartRollback(t *testing.T) {
	var mu sync.Mutex
	var events []string
	record := func(e string) { mu.Lock(); events = append(events, e); mu.Unlock() }
	boom := errors.New("start boom")

	app, err := svclife.New(
		svclife.WithComponent("db", func(lc svclife.Lifecycle) error {
			lc.SetStart(func(ctx context.Context) error { record("db.start"); return nil })
			lc.SetBeforeStop(func(ctx context.Context) error { record("db.beforestop"); return nil })
			lc.SetStop(func(ctx context.Context) error { record("db.stop"); return nil })
			return nil
		}),
		svclife.WithComponent("server", func(lc svclife.Lifecycle) error {
			lc.SetStart(func(ctx context.Context) error { record("server.start"); return boom })
			lc.SetStop(func(ctx context.Context) error { record("server.stop"); return nil })
			return nil
		}, svclife.DependsOn("db")),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	err = app.Start(context.Background())
	if err == nil {
		t.Fatal("expected Start to fail")
	}
	if _, ok := errors.AsType[*svclife.StartError](err); !ok {
		t.Fatalf("want *StartError, got %T: %v", err, err)
	}
	if r := app.ExitReason(); r.Code != svclife.ExitStartFail {
		t.Fatalf("ExitReason.Code=%d want %d", r.Code, svclife.ExitStartFail)
	}
	// db 已 Start 应走完整回滚；server.start 失败，其停止 hook 不应执行（未计入 started）。
	want := []string{"db.start", "server.start", "db.beforestop", "db.stop"}
	mu.Lock()
	got := append([]string(nil), events...)
	mu.Unlock()
	if len(got) != len(want) {
		t.Fatalf("event mismatch: got %v want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("event[%d]=%q want %q (full %v)", i, got[i], want[i], got)
		}
	}
}
