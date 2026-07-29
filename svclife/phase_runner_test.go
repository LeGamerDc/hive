package svclife_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	svclife "github.com/legamerdc/hive/svclife"
)

func TestStartFailureRollsBackStartedComponentsOnly(t *testing.T) {
	var rec eventRecorder
	boom := errors.New("server start failed")

	app, err := svclife.New(
		svclife.WithComponent("db", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { rec.record("db.start"); return nil })
			lc.SetBeforeStop(func(context.Context) error { rec.record("db.before_stop"); return nil })
			lc.SetStop(func(context.Context) error { rec.record("db.stop"); return nil })
			lc.SetAfterStop(func(context.Context) error { rec.record("db.after_stop"); return nil })
		}),
		svclife.WithComponent("cache", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { rec.record("cache.start"); return nil })
			lc.SetBeforeStop(func(context.Context) error { rec.record("cache.before_stop"); return nil })
			lc.SetStop(func(context.Context) error { rec.record("cache.stop"); return nil })
			lc.SetAfterStop(func(context.Context) error { rec.record("cache.after_stop"); return nil })
		}),
		svclife.WithComponent("server", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { rec.record("server.start"); return boom })
			lc.SetBeforeStop(func(context.Context) error { rec.record("server.before_stop"); return nil })
			lc.SetStop(func(context.Context) error { rec.record("server.stop"); return nil })
			lc.SetAfterStop(func(context.Context) error { rec.record("server.after_stop"); return nil })
		}, svclife.DependsOn("db", "cache")),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	err = app.Start(context.Background())
	var startErr *svclife.StartError
	if !errors.As(err, &startErr) {
		t.Fatalf("Start error=%T %v want *StartError", err, err)
	}
	if startErr.RollbackErr != nil {
		t.Fatalf("RollbackErr=(%T) %v want nil", startErr.RollbackErr, startErr.RollbackErr)
	}
	var phaseErr *svclife.PhaseError
	if !errors.As(err, &phaseErr) {
		t.Fatalf("Start error=%v want *PhaseError in chain", err)
	}
	if phaseErr.Component != "server" || phaseErr.Phase != svclife.PhaseStart {
		t.Fatalf("PhaseError=(component=%q phase=%v) want server/start", phaseErr.Component, phaseErr.Phase)
	}
	if !errors.Is(err, boom) {
		t.Fatalf("Start error=%v want to wrap start cause", err)
	}
	if r := app.ExitReason(); r.Code != svclife.ExitStartFail {
		t.Fatalf("ExitReason.Code=%d want %d", r.Code, svclife.ExitStartFail)
	}
	rec.require(t, []string{
		"db.start", "cache.start", "server.start",
		"cache.before_stop", "db.before_stop",
		"cache.stop", "db.stop",
		"cache.after_stop", "db.after_stop",
	})
}

func TestStartFailureAggregatesBeforeStopRollbackError(t *testing.T) {
	startBoom := errors.New("start boom")
	rollbackBoom := errors.New("before stop rollback boom")
	app, err := svclife.New(
		svclife.WithComponent("db", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetBeforeStop(func(context.Context) error { return rollbackBoom })
			lc.SetStop(func(context.Context) error { return nil })
		}),
		svclife.WithComponent("server", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return startBoom })
		}, svclife.DependsOn("db")),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	err = app.Start(context.Background())
	var startErr *svclife.StartError
	if !errors.As(err, &startErr) {
		t.Fatalf("Start error=%T %v want *StartError", err, err)
	}
	if startErr.RollbackErr == nil || !errors.Is(startErr.RollbackErr, rollbackBoom) {
		t.Fatalf("RollbackErr=%v want BeforeStop rollback error", startErr.RollbackErr)
	}
	if !errors.Is(err, startBoom) || !errors.Is(err, rollbackBoom) {
		t.Fatalf("Start error=%v want both start and rollback causes", err)
	}
	if r := app.ExitReason(); r.Code != svclife.ExitStartFail {
		t.Fatalf("ExitReason.Code=%d want ExitStartFail", r.Code)
	}
}

func TestStartPanicRollsBackAndReturnsPanicError(t *testing.T) {
	var rec eventRecorder
	app, err := svclife.New(
		svclife.WithComponent("db", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { rec.record("db.start"); return nil })
			lc.SetStop(func(context.Context) error { rec.record("db.stop"); return nil })
		}),
		svclife.WithComponent("server", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error {
				rec.record("server.start")
				panic("start panic")
			})
			lc.SetStop(func(context.Context) error { rec.record("server.stop"); return nil })
		}, svclife.DependsOn("db")),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	err = app.Start(context.Background())
	var panicErr *svclife.PanicError
	if !errors.As(err, &panicErr) {
		t.Fatalf("Start error=%v want *PanicError in chain", err)
	}
	if panicErr.Component != "server" || panicErr.Phase != svclife.PhaseStart {
		t.Fatalf("PanicError=(component=%q phase=%v) want server/start", panicErr.Component, panicErr.Phase)
	}
	// 启动阶段 panic → 专属退出码 ExitStartPanic（区别于普通 ExitStartFail）。
	if r := app.ExitReason(); r.Code != svclife.ExitStartPanic {
		t.Fatalf("ExitReason.Code=%d want %d (ExitStartPanic)", r.Code, svclife.ExitStartPanic)
	}
	rec.require(t, []string{"db.start", "server.start", "db.stop"})
}

func TestStartPerHookTimeout(t *testing.T) {
	started := make(chan struct{})
	app, err := svclife.New(
		svclife.WithStartTimeout(0),
		svclife.WithComponent("slow", func(lc svclife.Lifecycle) {
			lc.SetStart(func(ctx context.Context) error {
				close(started)
				<-ctx.Done()
				return nil
			}, svclife.WithHookTimeout(20*time.Millisecond))
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	err = app.Start(context.Background())
	waitClosed(t, started, time.Second, "slow Start hook")
	var startErr *svclife.StartError
	if !errors.As(err, &startErr) {
		t.Fatalf("Start error=%T %v want *StartError", err, err)
	}
	var timeoutErr *svclife.TimeoutError
	if !errors.As(err, &timeoutErr) {
		t.Fatalf("Start error=%v want *TimeoutError in chain", err)
	}
	// per-hook 超时 → 专属退出码 ExitStartTimeout。
	if r := app.ExitReason(); r.Code != svclife.ExitStartTimeout {
		t.Fatalf("ExitReason.Code=%d want %d (ExitStartTimeout)", r.Code, svclife.ExitStartTimeout)
	}
}

func TestStartPerHookTimeoutReturningCtxErrIsStructured(t *testing.T) {
	app, err := svclife.New(
		svclife.WithStartTimeout(0),
		svclife.WithComponent("slow", func(lc svclife.Lifecycle) {
			lc.SetStart(func(ctx context.Context) error {
				<-ctx.Done()
				return ctx.Err()
			}, svclife.WithHookTimeout(20*time.Millisecond))
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	err = app.Start(context.Background())
	var timeoutErr *svclife.TimeoutError
	if !errors.As(err, &timeoutErr) {
		t.Fatalf("Start error=%v want *TimeoutError in chain", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Start error=%v want context.DeadlineExceeded in chain", err)
	}
	if r := app.ExitReason(); r.Code != svclife.ExitStartTimeout {
		t.Fatalf("ExitReason.Code=%d want %d (ExitStartTimeout)", r.Code, svclife.ExitStartTimeout)
	}
}

func TestAppStartTimeoutRollsBack(t *testing.T) {
	var rec eventRecorder
	app, err := svclife.New(
		svclife.WithStartTimeout(20*time.Millisecond),
		svclife.WithComponent("db", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { rec.record("db.start"); return nil })
			lc.SetStop(func(context.Context) error { rec.record("db.stop"); return nil })
		}),
		svclife.WithComponent("slow", func(lc svclife.Lifecycle) {
			lc.SetStart(func(ctx context.Context) error {
				rec.record("slow.start")
				<-ctx.Done()
				return nil
			})
			lc.SetStop(func(context.Context) error { rec.record("slow.stop"); return nil })
		}, svclife.DependsOn("db")),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	err = app.Start(context.Background())
	var startErr *svclife.StartError
	if !errors.As(err, &startErr) {
		t.Fatalf("Start error=%T %v want *StartError", err, err)
	}
	var canceledErr *svclife.CanceledError
	if !errors.As(err, &canceledErr) {
		t.Fatalf("Start error=%v want *CanceledError in chain", err)
	}
	// App 级 StartTimeout 到期（CanceledError 链上含 context.DeadlineExceeded）→ ExitStartTimeout。
	if r := app.ExitReason(); r.Code != svclife.ExitStartTimeout {
		t.Fatalf("ExitReason.Code=%d want %d (ExitStartTimeout)", r.Code, svclife.ExitStartTimeout)
	}
	rec.require(t, []string{"db.start", "slow.start", "db.stop"})
}

func TestAppStartTimeoutReturningWrappedCtxErrIsStructured(t *testing.T) {
	app, err := svclife.New(
		svclife.WithStartTimeout(20*time.Millisecond),
		svclife.WithComponent("slow", func(lc svclife.Lifecycle) {
			lc.SetStart(func(ctx context.Context) error {
				<-ctx.Done()
				return fmt.Errorf("dial db: %w", ctx.Err())
			})
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	err = app.Start(context.Background())
	var canceledErr *svclife.CanceledError
	if !errors.As(err, &canceledErr) {
		t.Fatalf("Start error=%v want *CanceledError in chain", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Start error=%v want context.DeadlineExceeded in chain", err)
	}
	var timeoutErr *svclife.TimeoutError
	if errors.As(err, &timeoutErr) {
		t.Fatalf("Start error=%v should be App-level *CanceledError, not per-hook *TimeoutError", err)
	}
	if r := app.ExitReason(); r.Code != svclife.ExitStartTimeout {
		t.Fatalf("ExitReason.Code=%d want %d (ExitStartTimeout)", r.Code, svclife.ExitStartTimeout)
	}
}

func TestStopTimeoutSetsExitReason(t *testing.T) {
	app, err := svclife.New(
		svclife.WithStopTimeout(20*time.Millisecond),
		svclife.WithComponent("slow-stop", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetStop(func(ctx context.Context) error {
				<-ctx.Done()
				return nil
			})
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	err = app.Stop()
	var stopErr *svclife.StopError
	if !errors.As(err, &stopErr) {
		t.Fatalf("Stop error=%T %v want *StopError", err, err)
	}
	if !stopErr.TimedOut {
		t.Fatalf("StopError.TimedOut=false want true")
	}
	if r := app.ExitReason(); r.Code != svclife.ExitStopTimeout {
		t.Fatalf("ExitReason.Code=%d want %d", r.Code, svclife.ExitStopTimeout)
	}
}

// BeforeStop 返回错误不应阻断同阶段的后续 hook，也不应阻断 Stop；错误以
// PhaseBeforeStop 包装后汇入最终 StopError。
func TestBeforeStopErrorIsBestEffortAndAggregated(t *testing.T) {
	var rec eventRecorder
	boom := errors.New("before stop boom")
	app, err := svclife.New(
		svclife.WithComponent("base", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetBeforeStop(func(context.Context) error {
				rec.record("base.before_stop")
				return nil
			})
			lc.SetStop(func(context.Context) error { rec.record("base.stop"); return nil })
		}),
		svclife.WithComponent("server", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetBeforeStop(func(context.Context) error {
				rec.record("server.before_stop")
				return boom
			})
			lc.SetStop(func(context.Context) error { rec.record("server.stop"); return nil })
		}, svclife.DependsOn("base")),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	err = app.Stop()
	var stopErr *svclife.StopError
	if !errors.As(err, &stopErr) {
		t.Fatalf("Stop error=%T %v want *StopError", err, err)
	}
	if !errors.Is(err, boom) {
		t.Fatalf("Stop error=%v want before-stop cause in chain", err)
	}
	var phaseErr *svclife.PhaseError
	if !errors.As(err, &phaseErr) {
		t.Fatalf("Stop error=%v want *PhaseError in chain", err)
	}
	if phaseErr.Component != "server" || phaseErr.Phase != svclife.PhaseBeforeStop {
		t.Fatalf("PhaseError=(component=%q phase=%v) want server/before_stop", phaseErr.Component, phaseErr.Phase)
	}
	if r := app.ExitReason(); r.Code != svclife.ExitStopFail {
		t.Fatalf("ExitReason.Code=%d want %d (ExitStopFail)", r.Code, svclife.ExitStopFail)
	}
	rec.require(t, []string{
		"server.before_stop", "base.before_stop",
		"server.stop", "base.stop",
	})
}

// 点 1：App 不打断正在执行的 hook，即使已超时也等待其完成。
// 用一个故意忽略 ctx 的 hook（睡过 per-hook 预算后才返回真实 error）验证：
//   - completed 为 true ⇒ 框架等待了 hook 完成（未在超时点放弃）；
//   - 返回的是 hook 的真实 error（保留诊断价值），未被重归因为 TimeoutError；退出码 ExitStartFail。
func TestStartWaitsForHookCompletionPastTimeout(t *testing.T) {
	boom := errors.New("late boom")
	var completed bool
	app, err := svclife.New(
		svclife.WithStartTimeout(0),
		svclife.WithComponent("stubborn", func(lc svclife.Lifecycle) {
			lc.SetStart(func(ctx context.Context) error {
				time.Sleep(60 * time.Millisecond) // 故意不响应 ctx
				completed = true
				return boom
			}, svclife.WithHookTimeout(20*time.Millisecond))
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	err = app.Start(context.Background())
	if !completed {
		t.Fatalf("hook 未被等待至完成（App 打断了正在执行的 hook）")
	}
	var startErr *svclife.StartError
	if !errors.As(err, &startErr) {
		t.Fatalf("Start error=%T %v want *StartError", err, err)
	}
	if !errors.Is(err, boom) {
		t.Fatalf("Start error=%v want 保留 hook 真实 error（不被超时归因覆盖）", err)
	}
	var timeoutErr *svclife.TimeoutError
	if errors.As(err, &timeoutErr) {
		t.Fatalf("Start error=%v 不应被归因为 TimeoutError", err)
	}
	if r := app.ExitReason(); r.Code != svclife.ExitStartFail {
		t.Fatalf("ExitReason.Code=%d want %d (ExitStartFail)", r.Code, svclife.ExitStartFail)
	}
}

// BeforeStop 与 Stop 使用独立预算：b.before_stop 耗尽 BeforeStopTimeout 后跳过
// a.before_stop，但 Stop 使用全新的预算，两个 Stop hook 都执行。
func TestBeforeStopTimeoutDoesNotConsumeStopTimeout(t *testing.T) {
	var rec eventRecorder
	app, err := svclife.New(
		svclife.WithBeforeStopTimeout(30*time.Millisecond),
		svclife.WithStopTimeout(250*time.Millisecond),
		svclife.WithComponent("a", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetBeforeStop(func(context.Context) error { rec.record("a.before_stop"); return nil })
			lc.SetStop(func(context.Context) error { rec.record("a.stop"); return nil })
		}),
		svclife.WithComponent("b", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetBeforeStop(func(ctx context.Context) error {
				rec.record("b.before_stop")
				<-ctx.Done()
				return nil
			})
			lc.SetStop(func(ctx context.Context) error {
				if err := ctx.Err(); err != nil {
					return fmt.Errorf("b Stop started with expired context: %w", err)
				}
				rec.record("b.stop")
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

	err = app.Stop()
	var stopErr *svclife.StopError
	if !errors.As(err, &stopErr) {
		t.Fatalf("Stop error=%T %v want *StopError", err, err)
	}
	if !stopErr.TimedOut || stopErr.Skipped != 1 {
		t.Fatalf("StopError={TimedOut:%v Skipped:%d} want {true, 1}", stopErr.TimedOut, stopErr.Skipped)
	}
	if r := app.ExitReason(); r.Code != svclife.ExitStopTimeout {
		t.Fatalf("ExitReason.Code=%d want %d (ExitStopTimeout)", r.Code, svclife.ExitStopTimeout)
	}
	rec.require(t, []string{"b.before_stop", "b.stop", "a.stop"})
}

// Stop 与 AfterStop 使用独立预算：b.stop 耗尽 StopTimeout 后跳过 a.stop，
// 但 AfterStop 使用全新的预算，a.after_stop 仍执行。
func TestStopTimeoutDoesNotConsumeAfterStopTimeout(t *testing.T) {
	var rec eventRecorder
	app, err := svclife.New(
		svclife.WithStopTimeout(30*time.Millisecond),
		svclife.WithComponent("a", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetStop(func(context.Context) error { rec.record("a.stop"); return nil })
			lc.SetAfterStop(func(context.Context) error { rec.record("a.after_stop"); return nil })
		}),
		svclife.WithComponent("b", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetStop(func(ctx context.Context) error {
				rec.record("b.stop")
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

	err = app.Stop()
	var stopErr *svclife.StopError
	if !errors.As(err, &stopErr) {
		t.Fatalf("Stop error=%T %v want *StopError", err, err)
	}
	if !stopErr.TimedOut {
		t.Fatalf("StopError.TimedOut=false want true")
	}
	if stopErr.Skipped != 1 {
		t.Fatalf("StopError.Skipped=%d want 1 (a.stop)", stopErr.Skipped)
	}
	if r := app.ExitReason(); r.Code != svclife.ExitStopTimeout {
		t.Fatalf("ExitReason.Code=%d want %d (ExitStopTimeout)", r.Code, svclife.ExitStopTimeout)
	}
	rec.require(t, []string{"b.stop", "a.after_stop"})
}

func TestAfterStopTimeoutSkipsSubsequentAfterStopHooks(t *testing.T) {
	var rec eventRecorder
	app, err := svclife.New(
		svclife.WithAfterStopTimeout(30*time.Millisecond),
		svclife.WithComponent("a", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetAfterStop(func(context.Context) error { rec.record("a.after_stop"); return nil })
		}),
		svclife.WithComponent("b", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetAfterStop(func(ctx context.Context) error {
				rec.record("b.after_stop")
				<-ctx.Done()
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

	err = app.Stop()
	var stopErr *svclife.StopError
	if !errors.As(err, &stopErr) {
		t.Fatalf("Stop error=%T %v want *StopError", err, err)
	}
	if !stopErr.TimedOut || stopErr.Skipped != 1 {
		t.Fatalf("StopError={TimedOut:%v Skipped:%d} want {true, 1}", stopErr.TimedOut, stopErr.Skipped)
	}
	if r := app.ExitReason(); r.Code != svclife.ExitStopTimeout {
		t.Fatalf("ExitReason.Code=%d want ExitStopTimeout", r.Code)
	}
	rec.require(t, []string{"b.after_stop"})
}

func TestBeforeStopStopAndAfterStopPanicAreBestEffort(t *testing.T) {
	var rec eventRecorder
	app, err := svclife.New(
		svclife.WithComponent("base", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { rec.record("base.start"); return nil })
			lc.SetBeforeStop(func(context.Context) error { rec.record("base.before_stop"); return nil })
			lc.SetStop(func(context.Context) error { rec.record("base.stop"); return nil })
			lc.SetAfterStop(func(context.Context) error { rec.record("base.after_stop"); return nil })
		}),
		svclife.WithComponent("panic-stop", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { rec.record("panic.start"); return nil })
			lc.SetBeforeStop(func(context.Context) error {
				rec.record("panic.before_stop")
				panic("before stop panic")
			})
			lc.SetStop(func(context.Context) error {
				rec.record("panic.stop")
				panic("stop panic")
			})
			lc.SetAfterStop(func(context.Context) error {
				rec.record("panic.after_stop")
				panic("after stop panic")
			})
		}, svclife.DependsOn("base")),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	err = app.Stop()
	var stopErr *svclife.StopError
	if !errors.As(err, &stopErr) {
		t.Fatalf("Stop error=%T %v want *StopError", err, err)
	}
	var panicErr *svclife.PanicError
	if !errors.As(err, &panicErr) {
		t.Fatalf("Stop error=%v want *PanicError in chain", err)
	}
	if panicErr.Component != "panic-stop" || panicErr.Phase != svclife.PhaseBeforeStop {
		t.Fatalf("PanicError=(component=%q phase=%v) want panic-stop/before_stop", panicErr.Component, panicErr.Phase)
	}
	// 停止阶段有 hook panic（无整体超时）→ 专属退出码 ExitStopPanic（区别于普通 ExitStopFail）。
	if r := app.ExitReason(); r.Code != svclife.ExitStopPanic {
		t.Fatalf("ExitReason.Code=%d want %d (ExitStopPanic)", r.Code, svclife.ExitStopPanic)
	}
	rec.require(t, []string{
		"base.start", "panic.start",
		"panic.before_stop", "base.before_stop",
		"panic.stop", "base.stop",
		"panic.after_stop", "base.after_stop",
	})
}

// Start hook 选 TimeoutLeak 且无视 ctx —— 框架在 per-hook 预算到期后**放弃等待（泄漏其
// goroutine）**、立即进回滚，不挂死。该组件 Start 未成功 ⇒ 不在 started ⇒ 回滚不调其 Stop。
// 退出码 ExitStartTimeout。
func TestStartLeakAbandonsStuckHookAndRollsBack(t *testing.T) {
	release := make(chan struct{})
	defer close(release) // 释放被泄漏的 hook goroutine，避免测试残留
	stuckStarted := make(chan struct{})
	var rec eventRecorder
	app, err := svclife.New(
		svclife.WithStartTimeout(0),
		svclife.WithComponent("db", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { rec.record("db.start"); return nil })
			lc.SetStop(func(context.Context) error { rec.record("db.stop"); return nil })
		}),
		svclife.WithComponent("stuck", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error {
				close(stuckStarted)
				<-release // 故意无视 ctx，永不响应
				return nil
			}, svclife.LeakOnTimeout(20*time.Millisecond))
			lc.SetStop(func(context.Context) error { rec.record("stuck.stop"); return nil })
		}, svclife.DependsOn("db")),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	startDone := make(chan error, 1)
	go func() { startDone <- app.Start(context.Background()) }()
	waitClosed(t, stuckStarted, time.Second, "stuck Start hook 执行")
	startErr := waitValue(t, startDone, time.Second, "Start 在 leak 放弃后返回（未挂死）")

	var se *svclife.StartError
	if !errors.As(startErr, &se) {
		t.Fatalf("Start error=%T %v want *StartError", startErr, startErr)
	}
	var te *svclife.TimeoutError
	if !errors.As(startErr, &te) {
		t.Fatalf("Start error=%v want *TimeoutError in chain（per-hook leak 超时）", startErr)
	}
	if r := app.ExitReason(); r.Code != svclife.ExitStartTimeout {
		t.Fatalf("ExitReason.Code=%d want %d (ExitStartTimeout)", r.Code, svclife.ExitStartTimeout)
	}
	// 回滚只调已 started 的 db.stop；stuck 未进 started ⇒ 无 stuck.stop。
	rec.require(t, []string{"db.start", "db.stop"})
}

// BeforeStop 选择 TimeoutLeak 后，超时会把全局强屏障显式降级为弱屏障：框架继续进入 Stop，
// 而被放弃的 BeforeStop hook 仍可在后台运行。per-hook 超时不标记 App 级 TimedOut。
func TestBeforeStopLeakContinuesIntoStop(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	beforeStarted := make(chan struct{})
	beforeReturned := make(chan struct{})
	stopRan := make(chan struct{})
	app, err := svclife.New(
		svclife.WithBeforeStopTimeout(0),
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetBeforeStop(func(context.Context) error {
				close(beforeStarted)
				<-release
				close(beforeReturned)
				return nil
			}, svclife.LeakOnTimeout(20*time.Millisecond))
			lc.SetStop(func(context.Context) error {
				close(stopRan)
				return nil
			})
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	stopDone := make(chan error, 1)
	go func() { stopDone <- app.Stop() }()
	waitClosed(t, beforeStarted, time.Second, "BeforeStop hook")
	stopErr := waitValue(t, stopDone, time.Second, "Stop after leaked BeforeStop")
	waitClosed(t, stopRan, time.Second, "Stop hook")
	requireNotClosed(t, beforeReturned, "leaked BeforeStop hook before release")

	var se *svclife.StopError
	if !errors.As(stopErr, &se) {
		t.Fatalf("Stop error=%T %v want *StopError", stopErr, stopErr)
	}
	if se.TimedOut {
		t.Fatal("StopError.TimedOut=true want false for per-hook timeout")
	}
	var timeoutErr *svclife.TimeoutError
	if !errors.As(stopErr, &timeoutErr) {
		t.Fatalf("Stop error=%v want *TimeoutError", stopErr)
	}
	var phaseErr *svclife.PhaseError
	if !errors.As(stopErr, &phaseErr) || phaseErr.Phase != svclife.PhaseBeforeStop {
		t.Fatalf("Stop error=%v want PhaseBeforeStop error", stopErr)
	}
	if r := app.ExitReason(); r.Code != svclife.ExitStopFail {
		t.Fatalf("ExitReason.Code=%d want ExitStopFail", r.Code)
	}

	close(release)
	waitClosed(t, beforeReturned, time.Second, "leaked BeforeStop return")
}

// Stop hook 选 TimeoutLeak 且无视 ctx —— 框架在 per-hook 预算到期后放弃该 hook、**继续执行
// 后续逆序 Stop**（best-effort）。WithStopTimeout(0)：Stop 无 App 级预算 ⇒ 仅 per-hook leak 生效、不触发
// 整体超时跳过。per-hook leak 超时（非 App 级整体超时）⇒ TimedOut=false ⇒ ExitStopFail。
func TestStopLeakContinuesSubsequentHooks(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	bStopStarted := make(chan struct{})
	var rec eventRecorder
	app, err := svclife.New(
		svclife.WithStopTimeout(0),
		svclife.WithComponent("a", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetStop(func(context.Context) error { rec.record("a.stop"); return nil })
		}),
		svclife.WithComponent("b", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetStop(func(context.Context) error {
				close(bStopStarted)
				<-release // 故意无视 ctx，永不响应
				return nil
			}, svclife.LeakOnTimeout(20*time.Millisecond))
		}, svclife.DependsOn("a")),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	stopDone := make(chan error, 1)
	go func() { stopDone <- app.Stop() }()
	waitClosed(t, bStopStarted, time.Second, "b Stop hook 执行")
	stopErr := waitValue(t, stopDone, time.Second, "Stop 在 leak 放弃后返回（未挂死）")

	var se *svclife.StopError
	if !errors.As(stopErr, &se) {
		t.Fatalf("Stop error=%T %v want *StopError", stopErr, stopErr)
	}
	var te *svclife.TimeoutError
	if !errors.As(stopErr, &te) {
		t.Fatalf("Stop error=%v want *TimeoutError in chain（b.stop leak 超时）", stopErr)
	}
	if se.TimedOut {
		t.Fatalf("StopError.TimedOut=true want false（per-hook leak，非 App 级预算耗尽）")
	}
	if r := app.ExitReason(); r.Code != svclife.ExitStopFail {
		t.Fatalf("ExitReason.Code=%d want %d (ExitStopFail)", r.Code, svclife.ExitStopFail)
	}
	// b.stop 被放弃（leak）后继续执行逆序的 a.stop。
	rec.require(t, []string{"a.stop"})
}
