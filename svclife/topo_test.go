package svclife_test

import (
	"context"
	"errors"
	"testing"

	svclife "github.com/legamerdc/hive/svclife"
)

func TestPhaseIdentityFollowsLifecycleOrder(t *testing.T) {
	if got := svclife.PhaseBeforeStop.String(); got != "before_stop" {
		t.Fatalf("PhaseBeforeStop.String()=%q want before_stop", got)
	}
	if svclife.PhaseBeforeStop != svclife.Phase(3) {
		t.Fatalf("PhaseBeforeStop=%d want 3", svclife.PhaseBeforeStop)
	}
	if svclife.PhaseStop != svclife.Phase(4) {
		t.Fatalf("PhaseStop=%d want 4", svclife.PhaseStop)
	}
	if svclife.PhaseAfterStop != svclife.Phase(5) {
		t.Fatalf("PhaseAfterStop=%d want 5", svclife.PhaseAfterStop)
	}
}

func TestTopoOrderStartBeforeStopStopAfterStopDeterministic(t *testing.T) {
	var rec eventRecorder
	mk := func(name string) func(svclife.Lifecycle) {
		return func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { rec.record(name + ".start"); return nil })
			lc.SetBeforeStop(func(context.Context) error { rec.record(name + ".before_stop"); return nil })
			lc.SetStop(func(context.Context) error { rec.record(name + ".stop"); return nil })
			lc.SetAfterStop(func(context.Context) error { rec.record(name + ".after_stop"); return nil })
		}
	}

	app, err := svclife.New(
		svclife.WithComponent("db", mk("db")),
		svclife.WithComponent("cache", mk("cache")),
		svclife.WithComponent("metrics", mk("metrics")),
		svclife.WithComponent("server", mk("server"), svclife.DependsOn("db")),
		svclife.WithComponent("naming", mk("naming"), svclife.DependsOn("server")),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if err := app.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	rec.require(t, []string{
		"db.start", "cache.start", "metrics.start", "server.start", "naming.start",
		"naming.before_stop", "server.before_stop", "metrics.before_stop", "cache.before_stop", "db.before_stop",
		"naming.stop", "server.stop", "metrics.stop", "cache.stop", "db.stop",
		"naming.after_stop", "server.after_stop", "metrics.after_stop", "cache.after_stop", "db.after_stop",
	})
}

func TestTopoValidationCycle(t *testing.T) {
	_, err := svclife.New(
		svclife.WithComponent("a", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
		}, svclife.DependsOn("b")),
		svclife.WithComponent("b", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
		}, svclife.DependsOn("a")),
	)
	if !errors.Is(err, svclife.ErrCyclicDependency) {
		t.Fatalf("New error=%v want ErrCyclicDependency", err)
	}
}

func TestTopoValidationUnknownDependency(t *testing.T) {
	_, err := svclife.New(
		svclife.WithComponent("server", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
		}, svclife.DependsOn("db", "cache")),
	)
	if !errors.Is(err, svclife.ErrUnknownDependency) {
		t.Fatalf("New error=%v want ErrUnknownDependency", err)
	}
}

func TestTopoValidationEmptyName(t *testing.T) {
	_, err := svclife.New(
		svclife.WithComponent("", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
		}),
	)
	if !errors.Is(err, svclife.ErrEmptyComponentName) {
		t.Fatalf("New error=%v want ErrEmptyComponentName", err)
	}
}

func TestTopoValidationDuplicateName(t *testing.T) {
	init := func(lc svclife.Lifecycle) {
		lc.SetStart(func(context.Context) error { return nil })
	}
	_, err := svclife.New(
		svclife.WithComponent("dup", init),
		svclife.WithComponent("dup", init),
	)
	if !errors.Is(err, svclife.ErrDuplicateComponent) {
		t.Fatalf("New error=%v want ErrDuplicateComponent", err)
	}
}

func TestTopoValidationCombinesNodeLevelErrors(t *testing.T) {
	init := func(lc svclife.Lifecycle) {
		lc.SetStart(func(context.Context) error { return nil })
	}
	_, err := svclife.New(
		svclife.WithComponent("", 123),
		svclife.WithComponent("dup", init),
		svclife.WithComponent("dup", init),
		svclife.WithComponent("bad-signature", func() {}),
	)
	for _, want := range []error{
		svclife.ErrEmptyComponentName,
		svclife.ErrUnsupportedInitSignature,
		svclife.ErrDuplicateComponent,
	} {
		if !errors.Is(err, want) {
			t.Fatalf("New error=%v want errors.Is(..., %v)", err, want)
		}
	}
}
