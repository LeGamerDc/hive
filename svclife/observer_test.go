package svclife_test

import (
	"context"
	"errors"
	"testing"
	"time"

	svclife "github.com/legamerdc/hive/svclife"
)

// okOrErr / normalOrRollback 把 observer 入参压成稳定字符串，便于 eventRecorder 断言。
func okOrErr(err error) string {
	if err != nil {
		return "err"
	}
	return "ok"
}

func normalOrRollback(cause error) string {
	if cause != nil {
		return "rollback"
	}
	return "normal"
}

// recordingObserver 返回一个把全部六个点位记录进 rec 的 LifecycleObserver。
func recordingObserver(rec *eventRecorder) svclife.LifecycleObserver {
	return svclife.LifecycleObserver{
		OnInitDone:  func(_ context.Context, err error) { rec.record("init_done:" + okOrErr(err)) },
		OnStartDone: func(_ context.Context, err error) { rec.record("start_done:" + okOrErr(err)) },
		OnStopBegin: func(_ context.Context, mode svclife.QuitMode, cause error) {
			rec.record("stop_begin:" + mode.String() + ":" + normalOrRollback(cause))
		},
		OnStopDone:       func(_ context.Context, err error) { rec.record("stop_done:" + okOrErr(err)) },
		OnAfterStopBegin: func(_ context.Context) { rec.record("after_stop_begin") },
		OnAppDone:        func(_ context.Context, reason svclife.ExitReason) { rec.record("app_done:" + reason.Code.String()) },
	}
}

func noopStartStop(lc svclife.Lifecycle) error {
	lc.SetStart(func(context.Context) error { return nil })
	lc.SetBeforeStop(func(context.Context) error { return nil })
	lc.SetStop(func(context.Context) error { return nil })
	return nil
}

// 正常 quit 全流程：六个点位按生命周期边界顺序、各带正确入参触发一次。
func TestObserverHappyPathOrder(t *testing.T) {
	rec := &eventRecorder{}
	app, err := svclife.New(
		svclife.WithName("obs"),
		svclife.WithLifecycleObserver(recordingObserver(rec)),
		svclife.WithComponent("c", noopStartStop),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	// New 返回前应已触发 OnInitDone(ok)。
	rec.require(t, []string{"init_done:ok"})

	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	app.Shutdown(svclife.QuitModeQuit)
	waitClosed(t, app.Quit(), time.Second, "Quit")
	if err := app.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	rec.require(t, []string{
		"init_done:ok",
		"start_done:ok",
		"stop_begin:quit:normal",
		"stop_done:ok",
		"after_stop_begin",
		"app_done:success",
	})
}

// maintain 模式：OnStopBegin 应携带 mode=maintain；最终干净退出 success。
func TestObserverStopBeginCarriesMode(t *testing.T) {
	rec := &eventRecorder{}
	app, err := svclife.New(
		svclife.WithLifecycleObserver(recordingObserver(rec)),
		svclife.WithComponent("c", noopStartStop),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	app.Shutdown(svclife.QuitModeMaintain)
	waitClosed(t, app.Quit(), time.Second, "Quit")
	if err := app.Stop(); err != nil { // Stop 内 forceExit 放行 maintain 等待
		t.Fatalf("Stop failed: %v", err)
	}

	rec.require(t, []string{
		"init_done:ok",
		"start_done:ok",
		"stop_begin:maintain:normal",
		"stop_done:ok",
		"after_stop_begin",
		"app_done:success",
	})
}

// 构造失败（组件 init 返回 error）：只触发 OnInitDone(err)，无后续点位、无 OnAppDone。
func TestObserverInitFailureOnlyFiresInitDone(t *testing.T) {
	rec := &eventRecorder{}
	_, err := svclife.New(
		svclife.WithLifecycleObserver(recordingObserver(rec)),
		svclife.WithComponent("bad", func(svclife.Lifecycle) error { return errors.New("init boom") }),
	)
	if err == nil {
		t.Fatal("expected New to fail")
	}
	rec.require(t, []string{"init_done:err"})
}

// 结构性校验失败（环依赖）同样在 New 返回前触发一次 OnInitDone(err)。
func TestObserverInitDoneFiresOnValidationFailure(t *testing.T) {
	rec := &eventRecorder{}
	_, err := svclife.New(
		svclife.WithLifecycleObserver(recordingObserver(rec)),
		svclife.WithComponent("a", noopStartStop, svclife.DependsOn("b")),
		svclife.WithComponent("b", noopStartStop, svclife.DependsOn("a")),
	)
	if !errors.Is(err, svclife.ErrCyclicDependency) {
		t.Fatalf("want ErrCyclicDependency, got %v", err)
	}
	rec.require(t, []string{"init_done:err"})
}

// 启动失败回滚：start_done(err) 先于回滚；OnStopBegin 携带 cause(rollback)、mode 可为 unset；
// 终态 OnAppDone(start_fail)。
func TestObserverStartFailureRollbackPath(t *testing.T) {
	rec := &eventRecorder{}
	boom := errors.New("start boom")
	app, err := svclife.New(
		svclife.WithLifecycleObserver(recordingObserver(rec)),
		svclife.WithComponent("db", noopStartStop),
		svclife.WithComponent("server", func(lc svclife.Lifecycle) error {
			lc.SetStart(func(context.Context) error { return boom })
			lc.SetStop(func(context.Context) error { return nil })
			return nil
		}, svclife.DependsOn("db")),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := app.Start(context.Background()); err == nil {
		t.Fatal("expected Start to fail")
	}

	rec.require(t, []string{
		"init_done:ok",
		"start_done:err",
		"stop_begin:unset:rollback",
		"stop_done:ok",
		"after_stop_begin",
		"app_done:start_fail",
	})
}

// fault 模式：OnStopBegin 携带 mode=fault；OnAppDone 为 runtime_error。
func TestObserverFaultMode(t *testing.T) {
	rec := &eventRecorder{}
	app, err := svclife.New(
		svclife.WithLifecycleObserver(recordingObserver(rec)),
		svclife.WithComponent("c", noopStartStop),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	app.Shutdown(svclife.QuitModeFault)
	waitClosed(t, app.Quit(), time.Second, "Quit")
	if err := app.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	rec.require(t, []string{
		"init_done:ok",
		"start_done:ok",
		"stop_begin:fault:normal",
		"stop_done:ok",
		"after_stop_begin",
		"app_done:runtime_error",
	})
}

// observer 回调 panic 被 recover，不影响生命周期：后续点位照常触发、退出码正常。
func TestObserverPanicDoesNotBreakLifecycle(t *testing.T) {
	rec := &eventRecorder{}
	obs := recordingObserver(rec)
	userStartDone := obs.OnStartDone
	obs.OnStartDone = func(ctx context.Context, err error) {
		userStartDone(ctx, err)
		panic("observer boom")
	}

	app, err := svclife.New(
		svclife.WithLifecycleObserver(obs),
		svclife.WithComponent("c", noopStartStop),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start should succeed despite observer panic: %v", err)
	}
	app.Shutdown(svclife.QuitModeQuit)
	waitClosed(t, app.Quit(), time.Second, "Quit")
	if err := app.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if r := app.ExitReason(); r.Code != svclife.ExitSuccess {
		t.Fatalf("observer panic must not change exit code: got %v", r.Code)
	}

	rec.require(t, []string{
		"init_done:ok",
		"start_done:ok",
		"stop_begin:quit:normal",
		"stop_done:ok",
		"after_stop_begin",
		"app_done:success",
	})
}

// 多次注册 last-wins：仅最后一个 observer 生效。
func TestObserverLastWins(t *testing.T) {
	rec := &eventRecorder{}
	first := svclife.LifecycleObserver{
		OnInitDone: func(context.Context, error) { rec.record("FIRST") },
	}
	app, err := svclife.New(
		svclife.WithLifecycleObserver(first),
		svclife.WithLifecycleObserver(recordingObserver(rec)), // 覆盖 first
		svclife.WithComponent("c", noopStartStop),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	_ = app
	rec.require(t, []string{"init_done:ok"}) // 不含 FIRST
}

// 锁定回调相对终态的时序：OnStartDone(nil) 时 Running() 已关闭；OnAppDone 时 Stopped() 已关闭。
func TestObserverCallbackOrderingVsGates(t *testing.T) {
	rec := &eventRecorder{}
	var appRef *svclife.App
	obs := svclife.LifecycleObserver{
		OnStartDone: func(_ context.Context, err error) {
			if err != nil {
				t.Errorf("unexpected start err: %v", err)
			}
			select {
			case <-appRef.Running():
			default:
				t.Error("Running() not closed at OnStartDone(nil)")
			}
			rec.record("start_done:ok")
		},
		OnAppDone: func(_ context.Context, _ svclife.ExitReason) {
			select {
			case <-appRef.Stopped():
			default:
				t.Error("Stopped() not closed at OnAppDone")
			}
			rec.record("app_done")
		},
	}
	app, err := svclife.New(
		svclife.WithLifecycleObserver(obs),
		svclife.WithComponent("c", noopStartStop),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	appRef = app

	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	app.Shutdown(svclife.QuitModeQuit)
	waitClosed(t, app.Quit(), time.Second, "Quit")
	if err := app.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	rec.require(t, []string{"start_done:ok", "app_done"})
}

// 启动期收到 Shutdown(quit) 触发回滚：OnStopBegin 携带 mode=quit 且 cause=rollback。
func TestObserverStartAbortByShutdownCarriesMode(t *testing.T) {
	rec := &eventRecorder{}
	app, err := svclife.New(
		svclife.WithLifecycleObserver(recordingObserver(rec)),
		svclife.WithComponent("c", noopStartStop),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	// 在 Start 之前请求 quit：Start 首个检查即应中断并按 quit 回滚。
	app.Shutdown(svclife.QuitModeQuit)
	if err := app.Start(context.Background()); err == nil {
		t.Fatal("expected Start to abort")
	}
	rec.require(t, []string{
		"init_done:ok",
		"start_done:err",
		"stop_begin:quit:rollback",
		"stop_done:ok",
		"after_stop_begin",
		"app_done:start_fail",
	})
}

// provider 取值失败：New 失败，只触发 OnInitDone(err)。
func TestObserverProviderFailureOnlyFiresInitDone(t *testing.T) {
	rec := &eventRecorder{}
	_, err := svclife.New(
		svclife.WithLifecycleObserver(recordingObserver(rec)),
		svclife.WithProvider(func() (int, error) { return 0, errors.New("provider boom") }),
		svclife.WithComponent("c", func(lc svclife.Lifecycle, _ int) error {
			lc.SetStart(func(context.Context) error { return nil })
			return nil
		}),
	)
	if err == nil {
		t.Fatal("expected New to fail")
	}
	rec.require(t, []string{"init_done:err"})
}

// OnStopBegin 在 BeforeStop 之前；OnStopDone 在 Stop 之后，携带 BeforeStop+Stop 的聚合错误，
// 但不含尚未执行的 AfterStop 错误。最终 Stop 返回值应同时包含两个阶段的错误。
func TestObserverStopBoundariesIncludeBeforeStopAndExcludeAfterStopError(t *testing.T) {
	rec := &eventRecorder{}
	beforeStopBoom := errors.New("before stop boom")
	afterStopBoom := errors.New("after stop boom")
	obs := svclife.LifecycleObserver{
		OnStopBegin: func(context.Context, svclife.QuitMode, error) {
			rec.record("stop_begin")
		},
		OnStopDone: func(_ context.Context, err error) {
			var stopErr *svclife.StopError
			if !errors.As(err, &stopErr) {
				t.Errorf("OnStopDone err=%T %v want *StopError", err, err)
			}
			if !errors.Is(err, beforeStopBoom) {
				t.Errorf("OnStopDone err=%v want BeforeStop error", err)
			}
			if errors.Is(err, afterStopBoom) {
				t.Errorf("OnStopDone err=%v must not include AfterStop error", err)
			}
			rec.record("stop_done")
		},
		OnAfterStopBegin: func(context.Context) { rec.record("after_stop_begin") },
		OnAppDone: func(_ context.Context, reason svclife.ExitReason) {
			if reason.Code != svclife.ExitStopFail ||
				!errors.Is(reason.Err, beforeStopBoom) || !errors.Is(reason.Err, afterStopBoom) {
				t.Errorf("OnAppDone reason={Code:%v Err:%v} want both stopping errors", reason.Code, reason.Err)
			}
			rec.record("app_done")
		},
	}
	app, err := svclife.New(
		svclife.WithLifecycleObserver(obs),
		svclife.WithComponent("c", func(lc svclife.Lifecycle) error {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetBeforeStop(func(context.Context) error {
				rec.record("before_stop")
				return beforeStopBoom
			})
			lc.SetStop(func(context.Context) error { rec.record("stop"); return nil })
			lc.SetAfterStop(func(context.Context) error {
				rec.record("after_stop")
				return afterStopBoom
			})
			return nil
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	app.Shutdown(svclife.QuitModeQuit)
	waitClosed(t, app.Quit(), time.Second, "Quit")
	err = app.Stop()
	if !errors.Is(err, beforeStopBoom) || !errors.Is(err, afterStopBoom) {
		t.Fatalf("Stop error=%v want both BeforeStop and AfterStop errors", err)
	}

	rec.require(t, []string{
		"stop_begin",
		"before_stop",
		"stop",
		"stop_done",
		"after_stop_begin",
		"after_stop",
		"app_done",
	})
}

// OnInitDone 回调 panic 不掩盖 New 的原始错误。
func TestObserverInitDonePanicDoesNotMaskError(t *testing.T) {
	obs := svclife.LifecycleObserver{
		OnInitDone: func(context.Context, error) { panic("observer init boom") },
	}
	_, err := svclife.New(
		svclife.WithLifecycleObserver(obs),
		svclife.WithComponent("bad", func(svclife.Lifecycle) error { return errors.New("init boom") }),
	)
	if err == nil {
		t.Fatal("expected New to return the original init error despite observer panic")
	}
	var ie *svclife.InitError
	if !errors.As(err, &ie) {
		t.Fatalf("want *InitError, got %T: %v", err, err)
	}
}

// 部分字段为 nil：未设的点位 no-op，只有已设字段触发。
func TestObserverPartialFieldsNoop(t *testing.T) {
	rec := &eventRecorder{}
	obs := svclife.LifecycleObserver{
		OnAppDone: func(_ context.Context, reason svclife.ExitReason) { rec.record("app_done:" + reason.Code.String()) },
	}
	app, err := svclife.New(
		svclife.WithLifecycleObserver(obs),
		svclife.WithComponent("c", noopStartStop),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	app.Shutdown(svclife.QuitModeQuit)
	waitClosed(t, app.Quit(), time.Second, "Quit")
	if err := app.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	rec.require(t, []string{"app_done:success"})
}
