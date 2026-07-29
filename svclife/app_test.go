package svclife_test

import (
	"context"
	"errors"
	"testing"
	"time"

	svclife "github.com/legamerdc/hive/svclife"
)

func TestAppStateTransitionsNormalStartStop(t *testing.T) {
	var rec eventRecorder
	app, err := svclife.New(
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { rec.record("start"); return nil })
			lc.SetStop(func(context.Context) error { rec.record("stop"); return nil })
			lc.SetAfterStop(func(context.Context) error { rec.record("after_stop"); return nil })
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	requireNotClosed(t, app.Quit(), "Quit after Start without signal")
	requireNotClosed(t, app.Stopped(), "Stopped while running")

	if err := app.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	requireNotClosed(t, app.Quit(), "Quit after manual Stop without signal")
	waitClosed(t, app.Stopped(), time.Second, "Stopped after manual Stop")
	rec.require(t, []string{"start", "stop", "after_stop"})

	if err := app.Start(context.Background()); !errors.Is(err, svclife.ErrAlreadyStopped) {
		t.Fatalf("Start after stopped error=%v want ErrAlreadyStopped", err)
	}
	if err := app.Stop(); !errors.Is(err, svclife.ErrAlreadyStopped) {
		t.Fatalf("Stop after stopped error=%v want ErrAlreadyStopped", err)
	}
}

// 启动失败回滚后落到 stopped 终态：Stopped() 必被 close；Quit() 因非信号触发而不 close。
func TestStoppedClosesOnStartFailure(t *testing.T) {
	startErr := errors.New("boom")
	app, err := svclife.New(
		svclife.WithComponent("bad", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return startErr })
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := app.Start(context.Background()); err == nil {
		t.Fatalf("Start error=nil want start failure")
	}
	waitClosed(t, app.Stopped(), time.Second, "Stopped after start failure")
	requireNotClosed(t, app.Quit(), "Quit after non-signal start failure")
}

func TestAppStopBeforeStartInvalidState(t *testing.T) {
	app, err := svclife.New(
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	if err := app.Stop(); !errors.Is(err, svclife.ErrInvalidState) {
		t.Fatalf("Stop before Start error=%v want ErrInvalidState", err)
	}
}

// 注：原 TestAppStopWhileStoppingIsIdempotent（并发两 goroutine 调 Stop）已删除——
// 并发 Start/Stop 违反单 goroutine 驱动契约。顺序幂等
// （stopped 后 Stop 得 ErrAlreadyStopped）已由 TestAppStateTransitionsNormalStartStop 覆盖。
