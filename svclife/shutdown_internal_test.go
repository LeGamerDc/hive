package svclife

import (
	"sync"
	"testing"
	"time"
)

func TestDefaultShutdownTimeouts(t *testing.T) {
	cfg := newDefaultConfig()
	if cfg.beforeStopTimeout != 15*time.Second {
		t.Fatalf("beforeStopTimeout=%s want 15s", cfg.beforeStopTimeout)
	}
	if cfg.stopTimeout != 15*time.Second {
		t.Fatalf("stopTimeout=%s want 15s", cfg.stopTimeout)
	}
	if cfg.afterStopTimeout != 15*time.Second {
		t.Fatalf("afterStopTimeout=%s want 15s", cfg.afterStopTimeout)
	}
	if cfg.maintainTimeout != 90*time.Minute {
		t.Fatalf("maintainTimeout=%s want 90m", cfg.maintainTimeout)
	}
}

func TestShutdownControllerSignalPreservesMaintain(t *testing.T) {
	c := newShutdownController()
	c.requestMode(QuitModeMaintain)

	select {
	case <-c.stopCh:
	default:
		t.Fatal("maintain did not close stopCh")
	}
	select {
	case <-c.exitCh:
		t.Fatal("maintain unexpectedly closed exitCh")
	default:
	}

	c.requestSignal()
	select {
	case <-c.exitCh:
	default:
		t.Fatal("signal did not close exitCh")
	}
	if got := c.mode(); got != QuitModeMaintain {
		t.Fatalf("mode after signal=%v want maintain", got)
	}
}

func TestShutdownControllerSignalBeforeMaintainKeepsQuit(t *testing.T) {
	c := newShutdownController()
	c.requestSignal()
	c.requestMode(QuitModeMaintain)

	if got := c.mode(); got != QuitModeQuit {
		t.Fatalf("mode=%v want quit", got)
	}
}

func TestShutdownControllerForceExitDoesNotCloseStop(t *testing.T) {
	c := newShutdownController()
	c.forceExit()

	select {
	case <-c.stopCh:
		t.Fatal("forceExit unexpectedly closed stopCh")
	default:
	}
	select {
	case <-c.exitCh:
	default:
		t.Fatal("forceExit did not close exitCh")
	}
	if got := c.mode(); got != QuitModeUnset {
		t.Fatalf("mode=%v want unset", got)
	}
}

func TestShutdownControllerRepeatedRequestIsIdempotent(t *testing.T) {
	c := newShutdownController()

	first := c.requestMode(QuitModeMaintain)
	if first.before == first.after {
		t.Fatal("first request did not change shutdown state")
	}
	second := c.requestMode(QuitModeMaintain)
	if second.before != second.after {
		t.Fatal("repeated request changed shutdown state")
	}

	select {
	case <-c.stopCh:
	default:
		t.Fatal("maintain did not close stopCh")
	}
	select {
	case <-c.exitCh:
		t.Fatal("maintain unexpectedly closed exitCh")
	default:
	}
}

func TestShutdownControllerConcurrentFaultWins(t *testing.T) {
	c := newShutdownController()
	modes := []QuitMode{QuitModeMaintain, QuitModeQuit, QuitModeFault}
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(mode QuitMode) {
			defer wg.Done()
			c.requestMode(mode)
		}(modes[i%len(modes)])
	}
	wg.Wait()

	if mode := c.finish(); mode != QuitModeFault {
		t.Fatalf("finished mode=%v want fault", mode)
	}
	if result := c.requestMode(QuitModeMaintain); !result.finished {
		t.Fatal("request after finish was not ignored")
	}
	if mode := c.mode(); mode != QuitModeFault {
		t.Fatalf("mode after late request=%v want fault", mode)
	}
}
