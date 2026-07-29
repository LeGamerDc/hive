package svclife_test

import (
	"context"
	"errors"
	"sync"
	"syscall"
	"testing"
	"time"

	svclife "github.com/legamerdc/hive/svclife"
)

func TestRunQuitStopsAndExitsSuccess(t *testing.T) {
	var rec eventRecorder
	started := make(chan struct{})
	app, err := svclife.New(
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			if got := lc.QuitMode(); got != svclife.QuitModeUnset {
				t.Fatalf("QuitMode during init=%v want unset", got)
			}
			lc.SetStart(func(context.Context) error {
				close(started)
				rec.record("start")
				return nil
			})
			lc.SetStop(func(context.Context) error {
				rec.record("stop:" + lc.QuitMode().String())
				return nil
			})
			lc.SetAfterStop(func(context.Context) error {
				rec.record("after:" + lc.QuitMode().String())
				return nil
			})
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	runCode := make(chan int, 1)
	go func() { runCode <- app.Run() }()
	waitClosed(t, started, time.Second, "Start hook")
	waitClosed(t, app.Running(), time.Second, "running commit")
	app.Shutdown(svclife.QuitModeQuit)

	if code := waitValue(t, runCode, time.Second, "Run return"); code != int(svclife.ExitSuccess) {
		t.Fatalf("Run code=%d want ExitSuccess", code)
	}
	rec.require(t, []string{"start", "stop:quit", "after:quit"})
}

func TestMaintainStopsThenWaitsForQuit(t *testing.T) {
	stopDone := make(chan struct{})
	afterDone := make(chan struct{})
	started := make(chan struct{})
	app, err := svclife.New(
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { close(started); return nil })
			lc.SetStop(func(context.Context) error {
				if got := lc.QuitMode(); got != svclife.QuitModeMaintain {
					t.Errorf("QuitMode in Stop=%v want maintain", got)
				}
				close(stopDone)
				return nil
			})
			lc.SetAfterStop(func(context.Context) error {
				if got := lc.QuitMode(); got != svclife.QuitModeQuit {
					t.Errorf("QuitMode in AfterStop=%v want quit", got)
				}
				close(afterDone)
				return nil
			})
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	runCode := make(chan int, 1)
	go func() { runCode <- app.Run() }()
	waitClosed(t, started, time.Second, "Start hook")
	waitClosed(t, app.Running(), time.Second, "running commit")

	app.Shutdown(svclife.QuitModeMaintain)
	waitClosed(t, app.Quit(), time.Second, "Quit after maintain")
	waitClosed(t, stopDone, time.Second, "Stop after maintain")
	requireNotClosed(t, afterDone, "AfterStop while maintain waits")
	select {
	case code := <-runCode:
		t.Fatalf("Run returned early with code %d", code)
	default:
	}

	app.Shutdown(svclife.QuitModeQuit)
	waitClosed(t, afterDone, time.Second, "AfterStop after quit")
	if code := waitValue(t, runCode, time.Second, "Run return"); code != int(svclife.ExitSuccess) {
		t.Fatalf("Run code=%d want ExitSuccess", code)
	}
}

func TestMaintainThenSIGTERMPreservesMode(t *testing.T) {
	if testing.Short() {
		t.Skip("skip OS signal test in short mode")
	}
	stopDone := make(chan struct{})
	afterMode := make(chan svclife.QuitMode, 1)
	app, err := svclife.New(
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetStop(func(context.Context) error { close(stopDone); return nil })
			lc.SetAfterStop(func(context.Context) error { afterMode <- lc.QuitMode(); return nil })
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	runCode := make(chan int, 1)
	go func() { runCode <- app.Run() }()
	waitClosed(t, app.Running(), time.Second, "running commit")
	app.Shutdown(svclife.QuitModeMaintain)
	waitClosed(t, stopDone, time.Second, "Stop after maintain")

	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}
	if mode := waitValue(t, afterMode, time.Second, "AfterStop mode"); mode != svclife.QuitModeMaintain {
		t.Fatalf("AfterStop mode=%v want maintain", mode)
	}
	if code := waitValue(t, runCode, time.Second, "Run return"); code != int(svclife.ExitSuccess) {
		t.Fatalf("Run code=%d want ExitSuccess", code)
	}
}

func TestFaultDoesNotDowngradeAndOverridesStopFailure(t *testing.T) {
	stopEntered := make(chan struct{})
	releaseStop := make(chan struct{})
	afterMode := make(chan svclife.QuitMode, 1)
	stopBoom := errors.New("stop boom")
	app, err := svclife.New(
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetStop(func(context.Context) error {
				close(stopEntered)
				<-releaseStop
				return stopBoom
			})
			lc.SetAfterStop(func(context.Context) error { afterMode <- lc.QuitMode(); return nil })
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	runCode := make(chan int, 1)
	go func() { runCode <- app.Run() }()
	waitClosed(t, app.Running(), time.Second, "running commit")
	app.Shutdown(svclife.QuitModeFault)
	waitClosed(t, stopEntered, time.Second, "Stop hook")
	app.Shutdown(svclife.QuitModeQuit)
	close(releaseStop)

	if mode := waitValue(t, afterMode, time.Second, "AfterStop mode"); mode != svclife.QuitModeFault {
		t.Fatalf("AfterStop mode=%v want fault", mode)
	}
	if code := waitValue(t, runCode, time.Second, "Run return"); code != int(svclife.ExitRuntimeError) {
		t.Fatalf("Run code=%d want ExitRuntimeError", code)
	}
	var stopErr *svclife.StopError
	if r := app.ExitReason(); r.Code != svclife.ExitRuntimeError || !errors.As(r.Err, &stopErr) || !errors.Is(r.Err, stopBoom) {
		t.Fatalf("ExitReason={Code:%d Err:%v} want fault code wrapping StopError", r.Code, r.Err)
	}
}

func TestShutdownBeforeStartCausesStartFailure(t *testing.T) {
	var rec eventRecorder
	app, err := svclife.New(
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { rec.record("start"); return nil })
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	app.Shutdown(svclife.QuitModeQuit)
	waitClosed(t, app.Quit(), time.Second, "Quit before Start")
	err = app.Start(context.Background())
	var startErr *svclife.StartError
	if !errors.As(err, &startErr) {
		t.Fatalf("Start error=%T %v want *StartError", err, err)
	}
	waitClosed(t, app.Stopped(), time.Second, "Stopped after startup shutdown")
	if r := app.ExitReason(); r.Code != svclife.ExitStartFail {
		t.Fatalf("ExitReason.Code=%d want ExitStartFail", r.Code)
	}
	rec.require(t, nil)
}

func TestMaintainDuringInitStopsAfterStartCompletes(t *testing.T) {
	startDone := make(chan struct{})
	stopDone := make(chan struct{})
	afterDone := make(chan struct{})
	app, err := svclife.New(
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.Shutdown(svclife.QuitModeMaintain)
			lc.SetStart(func(context.Context) error { close(startDone); return nil })
			lc.SetStop(func(context.Context) error { close(stopDone); return nil })
			lc.SetAfterStop(func(context.Context) error { close(afterDone); return nil })
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	waitClosed(t, app.Quit(), time.Second, "Quit from init maintain")

	runCode := make(chan int, 1)
	go func() { runCode <- app.Run() }()
	waitClosed(t, startDone, time.Second, "Start after init maintain")
	waitClosed(t, stopDone, time.Second, "Stop after init maintain")
	requireNotClosed(t, afterDone, "AfterStop while init maintain waits")
	app.Shutdown(svclife.QuitModeQuit)
	waitClosed(t, afterDone, time.Second, "AfterStop after quit")
	if code := waitValue(t, runCode, time.Second, "Run return"); code != int(svclife.ExitSuccess) {
		t.Fatalf("Run code=%d want ExitSuccess", code)
	}
	if r := app.ExitReason(); r.Code != svclife.ExitSuccess || r.Err != nil {
		t.Fatalf("ExitReason={Code:%d Err:%v} want success", r.Code, r.Err)
	}
}

func TestMaintainDuringStartStopsAfterStartCompletes(t *testing.T) {
	var rec eventRecorder
	secondEntered := make(chan struct{})
	releaseSecond := make(chan struct{})
	stopDone := make(chan struct{})
	afterDone := make(chan struct{})
	app, err := svclife.New(
		svclife.WithComponent("first", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { rec.record("first.start"); return nil })
			lc.SetStop(func(context.Context) error { rec.record("first.stop"); return nil })
			lc.SetAfterStop(func(context.Context) error { rec.record("first.after"); close(afterDone); return nil })
		}),
		svclife.WithComponent("second", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error {
				close(secondEntered)
				<-releaseSecond
				rec.record("second.start")
				return nil
			})
			lc.SetStop(func(context.Context) error { rec.record("second.stop"); close(stopDone); return nil })
			lc.SetAfterStop(func(context.Context) error { rec.record("second.after"); return nil })
		}, svclife.DependsOn("first")),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	runCode := make(chan int, 1)
	go func() { runCode <- app.Run() }()
	waitClosed(t, secondEntered, time.Second, "second Start hook")
	app.Shutdown(svclife.QuitModeMaintain)
	waitClosed(t, app.Quit(), time.Second, "Quit during Start maintain")
	requireNotClosed(t, stopDone, "Stop before Start hook completes")
	close(releaseSecond)
	waitClosed(t, app.Running(), time.Second, "running commit after maintain")
	waitClosed(t, stopDone, time.Second, "Stop after Start completes")
	requireNotClosed(t, afterDone, "AfterStop while maintain waits")

	app.Shutdown(svclife.QuitModeQuit)
	waitClosed(t, afterDone, time.Second, "AfterStop after quit")
	if code := waitValue(t, runCode, time.Second, "Run return"); code != int(svclife.ExitSuccess) {
		t.Fatalf("Run code=%d want ExitSuccess", code)
	}
	rec.require(t, []string{
		"first.start", "second.start",
		"second.stop", "first.stop",
		"second.after", "first.after",
	})
}

func TestFrameworkStartFailureForcesExitDespiteMaintain(t *testing.T) {
	hookEntered := make(chan struct{})
	releaseHook := make(chan struct{})
	boom := errors.New("start boom")
	app, err := svclife.New(
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error {
				close(hookEntered)
				<-releaseHook
				return boom
			})
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	startErrCh := make(chan error, 1)
	go func() { startErrCh <- app.Start(context.Background()) }()
	waitClosed(t, hookEntered, time.Second, "Start hook")
	app.Shutdown(svclife.QuitModeMaintain)
	close(releaseHook)

	err = waitValue(t, startErrCh, time.Second, "Start return")
	if !errors.Is(err, boom) {
		t.Fatalf("Start error=%v want start boom", err)
	}
	if r := app.ExitReason(); r.Code != svclife.ExitStartFail {
		t.Fatalf("ExitReason.Code=%d want ExitStartFail", r.Code)
	}
}

func TestCanceledStartContextWinsOverPendingMaintain(t *testing.T) {
	app, err := svclife.New(
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	app.Shutdown(svclife.QuitModeMaintain)

	startErrCh := make(chan error, 1)
	go func() { startErrCh <- app.Start(ctx) }()
	err = waitValue(t, startErrCh, time.Second, "Start return")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error=%v want context.Canceled", err)
	}
	if r := app.ExitReason(); r.Code != svclife.ExitStartFail {
		t.Fatalf("ExitReason.Code=%d want ExitStartFail", r.Code)
	}
}

func TestMaintainWaitDoesNotConsumeAfterStopTimeout(t *testing.T) {
	stopDone := make(chan struct{})
	afterRemaining := make(chan time.Duration, 1)
	app, err := svclife.New(
		svclife.WithAfterStopTimeout(150*time.Millisecond),
		svclife.WithMaintainTimeout(time.Second),
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetStop(func(context.Context) error {
				time.Sleep(30 * time.Millisecond)
				close(stopDone)
				return nil
			})
			lc.SetAfterStop(func(ctx context.Context) error {
				deadline, ok := ctx.Deadline()
				if !ok {
					t.Error("AfterStop context has no deadline")
					afterRemaining <- 0
					return nil
				}
				afterRemaining <- time.Until(deadline)
				return nil
			})
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	runCode := make(chan int, 1)
	go func() { runCode <- app.Run() }()
	waitClosed(t, app.Running(), time.Second, "running commit")
	app.Shutdown(svclife.QuitModeMaintain)
	waitClosed(t, stopDone, time.Second, "Stop hook")
	time.Sleep(180 * time.Millisecond)
	app.Shutdown(svclife.QuitModeQuit)

	if remaining := waitValue(t, afterRemaining, time.Second, "AfterStop remaining budget"); remaining < 80*time.Millisecond {
		t.Fatalf("AfterStop remaining budget=%s want at least 80ms", remaining)
	}
	if code := waitValue(t, runCode, time.Second, "Run return"); code != int(svclife.ExitSuccess) {
		t.Fatalf("Run code=%d want ExitSuccess", code)
	}
}

func TestMaintainTimeoutReleasesAfterStopAndExitsSuccess(t *testing.T) {
	stopDone := make(chan struct{})
	afterMode := make(chan svclife.QuitMode, 1)
	app, err := svclife.New(
		svclife.WithMaintainTimeout(30*time.Millisecond),
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetStop(func(context.Context) error { close(stopDone); return nil })
			lc.SetAfterStop(func(context.Context) error {
				afterMode <- lc.QuitMode()
				return nil
			})
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	runCode := make(chan int, 1)
	go func() { runCode <- app.Run() }()
	waitClosed(t, app.Running(), time.Second, "running commit")

	startedAt := time.Now()
	app.Shutdown(svclife.QuitModeMaintain)
	waitClosed(t, stopDone, time.Second, "Stop hook")
	if mode := waitValue(t, afterMode, time.Second, "AfterStop after maintain timeout"); mode != svclife.QuitModeMaintain {
		t.Fatalf("AfterStop mode=%v want maintain", mode)
	}
	if elapsed := time.Since(startedAt); elapsed < 20*time.Millisecond {
		t.Fatalf("maintain wait released too early after %s", elapsed)
	}
	if code := waitValue(t, runCode, time.Second, "Run return"); code != int(svclife.ExitSuccess) {
		t.Fatalf("Run code=%d want ExitSuccess", code)
	}
	if r := app.ExitReason(); r.Err != nil {
		t.Fatalf("ExitReason.Err=%v want nil", r.Err)
	}
}

func TestMaintainTimeoutStartsAfterStopCompletes(t *testing.T) {
	stopFinishedAt := make(chan time.Time, 1)
	afterStartedAt := make(chan time.Time, 1)
	app, err := svclife.New(
		svclife.WithMaintainTimeout(40*time.Millisecond),
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetStop(func(context.Context) error {
				time.Sleep(50 * time.Millisecond)
				stopFinishedAt <- time.Now()
				return nil
			})
			lc.SetAfterStop(func(context.Context) error {
				afterStartedAt <- time.Now()
				return nil
			})
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	runCode := make(chan int, 1)
	go func() { runCode <- app.Run() }()
	waitClosed(t, app.Running(), time.Second, "running commit")
	app.Shutdown(svclife.QuitModeMaintain)

	stopFinished := waitValue(t, stopFinishedAt, time.Second, "Stop finish time")
	afterStarted := waitValue(t, afterStartedAt, time.Second, "AfterStop start time")
	if waited := afterStarted.Sub(stopFinished); waited < 25*time.Millisecond {
		t.Fatalf("maintain wait after Stop=%s want at least 25ms", waited)
	}
	if code := waitValue(t, runCode, time.Second, "Run return"); code != int(svclife.ExitSuccess) {
		t.Fatalf("Run code=%d want ExitSuccess", code)
	}
}

func TestMaintainTimeoutZeroWaitsForExplicitExit(t *testing.T) {
	stopDone := make(chan struct{})
	afterDone := make(chan struct{})
	app, err := svclife.New(
		svclife.WithMaintainTimeout(0),
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetStop(func(context.Context) error { close(stopDone); return nil })
			lc.SetAfterStop(func(context.Context) error { close(afterDone); return nil })
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	runCode := make(chan int, 1)
	go func() { runCode <- app.Run() }()
	waitClosed(t, app.Running(), time.Second, "running commit")
	app.Shutdown(svclife.QuitModeMaintain)
	waitClosed(t, stopDone, time.Second, "Stop hook")
	time.Sleep(50 * time.Millisecond)
	requireNotClosed(t, afterDone, "AfterStop with disabled maintain timeout")

	app.Shutdown(svclife.QuitModeQuit)
	waitClosed(t, afterDone, time.Second, "AfterStop after quit")
	if code := waitValue(t, runCode, time.Second, "Run return"); code != int(svclife.ExitSuccess) {
		t.Fatalf("Run code=%d want ExitSuccess", code)
	}
}

func TestMaintainTimeoutReleasesStartTriggeredMaintain(t *testing.T) {
	stopDone := make(chan struct{})
	afterDone := make(chan struct{})
	app, err := svclife.New(
		svclife.WithMaintainTimeout(30*time.Millisecond),
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error {
				lc.Shutdown(svclife.QuitModeMaintain)
				return nil
			})
			lc.SetStop(func(context.Context) error { close(stopDone); return nil })
			lc.SetAfterStop(func(context.Context) error { close(afterDone); return nil })
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	runCode := make(chan int, 1)
	go func() { runCode <- app.Run() }()
	waitClosed(t, stopDone, time.Second, "Stop after Start-triggered maintain")
	waitClosed(t, afterDone, time.Second, "AfterStop after maintain timeout")
	if code := waitValue(t, runCode, time.Second, "Run return"); code != int(svclife.ExitSuccess) {
		t.Fatalf("Run code=%d want ExitSuccess", code)
	}
	if r := app.ExitReason(); r.Code != svclife.ExitSuccess || r.Err != nil {
		t.Fatalf("ExitReason={Code:%d Err:%v} want success", r.Code, r.Err)
	}
}

func TestConcurrentShutdownFaultWins(t *testing.T) {
	stopEntered := make(chan struct{})
	releaseStop := make(chan struct{})
	app, err := svclife.New(
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetStop(func(context.Context) error {
				close(stopEntered)
				<-releaseStop
				return nil
			})
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	runCode := make(chan int, 1)
	go func() { runCode <- app.Run() }()
	waitClosed(t, app.Running(), time.Second, "running commit")

	var wg sync.WaitGroup
	modes := []svclife.QuitMode{svclife.QuitModeMaintain, svclife.QuitModeQuit, svclife.QuitModeFault}
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func(mode svclife.QuitMode) {
			defer wg.Done()
			app.Shutdown(mode)
		}(modes[i%len(modes)])
	}
	wg.Wait()
	waitClosed(t, stopEntered, time.Second, "Stop hook")
	close(releaseStop)

	if code := waitValue(t, runCode, time.Second, "Run return"); code != int(svclife.ExitRuntimeError) {
		t.Fatalf("Run code=%d want ExitRuntimeError", code)
	}
}

func TestShutdownAfterStoppedIsIgnored(t *testing.T) {
	app, err := svclife.New(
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
	app.Shutdown(svclife.QuitModeQuit)
	if code := waitValue(t, runCode, time.Second, "Run return"); code != int(svclife.ExitSuccess) {
		t.Fatalf("Run code=%d want ExitSuccess", code)
	}

	app.Shutdown(svclife.QuitModeFault)
	if r := app.ExitReason(); r.Code != svclife.ExitSuccess || r.Err != nil {
		t.Fatalf("late fault changed ExitReason to {Code:%d Err:%v}", r.Code, r.Err)
	}
}

func TestFaultDuringAfterStopAffectsFinalExitReason(t *testing.T) {
	afterEntered := make(chan struct{})
	releaseAfter := make(chan struct{})
	app, err := svclife.New(
		svclife.WithComponent("worker", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			lc.SetAfterStop(func(context.Context) error {
				close(afterEntered)
				<-releaseAfter
				return nil
			})
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	runCode := make(chan int, 1)
	go func() { runCode <- app.Run() }()
	waitClosed(t, app.Running(), time.Second, "running commit")
	app.Shutdown(svclife.QuitModeQuit)
	waitClosed(t, afterEntered, time.Second, "AfterStop hook")
	app.Shutdown(svclife.QuitModeFault)
	close(releaseAfter)

	if code := waitValue(t, runCode, time.Second, "Run return"); code != int(svclife.ExitRuntimeError) {
		t.Fatalf("Run code=%d want ExitRuntimeError", code)
	}
}

func TestInvalidShutdownModeTreatedAsFault(t *testing.T) {
	app, err := svclife.New(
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
	app.Shutdown(svclife.QuitMode(255))
	if code := waitValue(t, runCode, time.Second, "Run return"); code != int(svclife.ExitRuntimeError) {
		t.Fatalf("Run code=%d want ExitRuntimeError", code)
	}
}
