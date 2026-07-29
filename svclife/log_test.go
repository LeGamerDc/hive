package svclife_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/legamerdc/hive/logger"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	svclife "github.com/legamerdc/hive/svclife"
)

const svclifeLogPrefix = "[svclife] "

func assertSvclifeLogPrefix(t *testing.T, logs *observer.ObservedLogs) {
	t.Helper()
	for _, entry := range logs.All() {
		if !strings.HasPrefix(entry.Message, svclifeLogPrefix) {
			t.Errorf("log message %q missing prefix %q", entry.Message, svclifeLogPrefix)
		}
	}
}

// Stop 阶段整体超时后，被跳过的 Stop hook 必须逐个打 "[svclife] phase skipped" 日志。
// 通过把全局 logger 临时替换为 zap observer 直接断言日志内容（而非仅 Skipped 计数）。
func TestStopTimeoutLogsSkippedHooks(t *testing.T) {
	core, logs := observer.New(zapcore.InfoLevel)
	prev := logger.Default()
	logger.SetGlobalLogger(logger.WrapZapLogger(zap.New(core)))
	t.Cleanup(func() { logger.SetGlobalLogger(prev) })

	app, err := svclife.New(
		svclife.WithStopTimeout(30*time.Millisecond),
		svclife.WithComponent("a", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetStop(func(context.Context) error { return nil })
			lc.SetAfterStop(func(context.Context) error { return nil })
		}),
		svclife.WithComponent("b", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetStop(func(ctx context.Context) error {
				<-ctx.Done() // 消耗整个停止预算
				return nil
			})
		}, svclife.DependsOn("a")),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if err := app.Stop(); err == nil {
		t.Fatalf("Stop error=nil want *StopError (timed out)")
	}

	// 收集所有 "[svclife] phase skipped" 日志的 component/phase。
	skipped := map[string]bool{}
	for _, e := range logs.FilterMessage(svclifeLogPrefix + "phase skipped").All() {
		m := e.ContextMap()
		comp, _ := m["component"].(string)
		phase, _ := m["phase"].(string)
		skipped[comp+"/"+phase] = true
	}

	// b.stop 耗尽 Stop 预算后，a.stop 被跳过；AfterStop 使用独立预算，不应被跳过。
	if !skipped["a/stop"] {
		t.Fatalf("missing 'phase skipped' log for a/stop; got skipped=%v", skipped)
	}
	if skipped["a/after_stop"] {
		t.Fatalf("a/after_stop should use independent budget; got skipped=%v", skipped)
	}
	// b.stop 实际执行（被预算截断），不应出现在跳过列表。
	if skipped["b/stop"] {
		t.Fatalf("b/stop should have executed, not skipped; got skipped=%v", skipped)
	}
	assertSvclifeLogPrefix(t, logs)
}

func TestMaintainTimeoutLogsWarning(t *testing.T) {
	core, logs := observer.New(zapcore.InfoLevel)
	prev := logger.Default()
	logger.SetGlobalLogger(logger.WrapZapLogger(zap.New(core)))
	t.Cleanup(func() { logger.SetGlobalLogger(prev) })

	app, err := svclife.New(
		svclife.WithMaintainTimeout(20*time.Millisecond),
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	runCode := make(chan int, 1)
	go func() { runCode <- app.Run() }()
	waitClosed(t, app.Running(), time.Second, "running commit")
	app.Shutdown(svclife.QuitModeMaintain)
	if code := waitValue(t, runCode, time.Second, "Run return"); code != int(svclife.ExitSuccess) {
		t.Fatalf("Run code=%d want ExitSuccess", code)
	}

	entries := logs.FilterMessage(svclifeLogPrefix + "app maintain wait timed out").All()
	if len(entries) != 1 {
		t.Fatalf("maintain timeout warning count=%d want 1", len(entries))
	}
	if got := entries[0].ContextMap()["maintain_timeout"]; got != 20*time.Millisecond {
		t.Fatalf("maintain_timeout field=%v want %v", got, 20*time.Millisecond)
	}
	assertSvclifeLogPrefix(t, logs)
}
