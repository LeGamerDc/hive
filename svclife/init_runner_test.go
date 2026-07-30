package svclife_test

import (
	"context"
	"errors"
	"testing"

	svclife "github.com/legamerdc/hive/svclife"
)

type initOutput struct{ value string }

// initOutput2 与 initOutput 区分类型：DI 后「全局唯一产出者」禁止两个产出者覆盖同一类型（B1），
// 故合法形态用例里的两个产出者必须产出不同类型。
type initOutput2 struct{ value string }

type typedNilInitErr struct{}

func (*typedNilInitErr) Error() string { return "typed nil init error" }

// 4 种合法 init 形态：无返回 / error / 单产出 / 单产出+error（两个产出者产出不同类型，避免 B1 重复产出）。
func TestInitSignatureLegalForms(t *testing.T) {
	_, err := svclife.New(
		svclife.WithComponent("no-return", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
		}),
		svclife.WithComponent("error-return", func(lc svclife.Lifecycle) error {
			lc.SetStart(func(context.Context) error { return nil })
			return nil
		}),
		svclife.WithComponent("output-return", func(lc svclife.Lifecycle) initOutput {
			lc.SetStart(func(context.Context) error { return nil })
			return initOutput{value: "ok"}
		}),
		svclife.WithComponent("output-error-return", func(lc svclife.Lifecycle) (initOutput2, error) {
			lc.SetStart(func(context.Context) error { return nil })
			return initOutput2{value: "ok"}, nil
		}),
	)
	if err != nil {
		t.Fatalf("New failed for legal init signatures: %v", err)
	}
}

// 仍非法的 component 签名形态（DI 后依旧报 ErrUnsupportedInitSignature）。
func TestInitSignatureInvalidForms(t *testing.T) {
	tests := []struct {
		name string
		init any
	}{
		{name: "non-function", init: 123},
		{name: "no-lifecycle-input", init: func() {}},
		// 槽 1+ 再次出现 Lifecycle：Lifecycle 只能在槽 0（john 评审补强）。
		{name: "lifecycle-in-dep-slot", init: func(svclife.Lifecycle, svclife.Lifecycle) {}},
		// 依赖入参类型重复：注入歧义。
		{name: "duplicate-input-type", init: func(svclife.Lifecycle, *initOutput, *initOutput) {}},
		// 非末位出参实现 error：error 是失败信号，不可作 DI 产出。
		//nolint:staticcheck // ST1008: 故意把 error 放在非末位，验证会被拒绝
		{name: "non-trailing-error-output", init: func(svclife.Lifecycle) (error, int) { return nil, 0 }},
		// 产出类型重复。
		{name: "duplicate-output-type", init: func(svclife.Lifecycle) (initOutput, initOutput) { return initOutput{}, initOutput{} }},
		// 产出 Lifecycle：控制句柄不可由用户产出。
		{name: "produce-lifecycle", init: func(svclife.Lifecycle) svclife.Lifecycle { return nil }},
		// variadic 不接受。
		{name: "variadic", init: func(svclife.Lifecycle, ...int) {}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := svclife.New(svclife.WithComponent(tt.name, tt.init))
			if !errors.Is(err, svclife.ErrUnsupportedInitSignature) {
				t.Fatalf("New error=%v want ErrUnsupportedInitSignature", err)
			}
		})
	}
}

// C1：DI 落地后无效签名的错误分类迁移。
//   - extra-input：消费无产出者的类型 ⇒ 图级 ErrUnsatisfiedDependency；
//   - too-many-returns / second-return-not-error：多产出 + 0-hook 放宽 ⇒ 直接合法、New 成功。
func TestC1SignatureReclassification(t *testing.T) {
	t.Run("extra-input-unsatisfied", func(t *testing.T) {
		_, err := svclife.New(svclife.WithComponent("extra-input", func(svclife.Lifecycle, string) {}))
		if !errors.Is(err, svclife.ErrUnsatisfiedDependency) {
			t.Fatalf("New error=%v want ErrUnsatisfiedDependency", err)
		}
	})
	t.Run("too-many-returns-legal", func(t *testing.T) {
		_, err := svclife.New(svclife.WithComponent("multi", func(svclife.Lifecycle) (int, string, error) { return 0, "", nil }))
		if err != nil {
			t.Fatalf("New error=%v want success (multi-output 0-hook producer is legal)", err)
		}
	})
	t.Run("second-return-not-error-legal", func(t *testing.T) {
		_, err := svclife.New(svclife.WithComponent("two-out", func(svclife.Lifecycle) (int, string) { return 0, "" }))
		if err != nil {
			t.Fatalf("New error=%v want success (two non-error outputs is legal)", err)
		}
	})
}

// typed-nil 函数值（接口非 nil、底层 func 为 nil）应在 New 的结构性校验阶段提前归为
// ErrUnsupportedInitSignature，而不是放行到反射调用 panic 成 InitError/PanicError。
func TestInitNilFuncValueRejected(t *testing.T) {
	var nilInit func(svclife.Lifecycle) // typed-nil func value
	_, err := svclife.New(svclife.WithComponent("nil-func", nilInit))
	if !errors.Is(err, svclife.ErrUnsupportedInitSignature) {
		t.Fatalf("New error=%T %v want ErrUnsupportedInitSignature", err, err)
	}
	// 必须是签名错误，而非 init 执行期 panic（不应被归类为 InitError/PanicError）。
	if _, ok := errors.AsType[*svclife.InitError](err); ok {
		t.Fatalf("New error=%v should not be *InitError (nil func is a signature error, not an init panic)", err)
	}
	if _, ok := errors.AsType[*svclife.PanicError](err); ok {
		t.Fatalf("New error=%v should not be *PanicError (nil func must be rejected before reflect call)", err)
	}
}

func TestInitTypedNilErrorReturnIsSuccess(t *testing.T) {
	_, err := svclife.New(
		svclife.WithComponent("typed-nil", func(lc svclife.Lifecycle) *typedNilInitErr {
			lc.SetStart(func(context.Context) error { return nil })
			return nil
		}),
	)
	if err != nil {
		t.Fatalf("New failed for typed nil error return: %v", err)
	}
}

func TestNewInitReturnError(t *testing.T) {
	boom := errors.New("init boom")
	_, err := svclife.New(
		svclife.WithComponent("bad", func(lc svclife.Lifecycle) error {
			lc.SetStart(func(context.Context) error { return nil })
			return boom
		}),
	)
	var initErr *svclife.InitError
	if !errors.As(err, &initErr) {
		t.Fatalf("New error=%T %v want *InitError", err, err)
	}
	if initErr.Component != "bad" {
		t.Fatalf("InitError.Component=%q want bad", initErr.Component)
	}
	if !errors.Is(err, boom) {
		t.Fatalf("New error=%v want to wrap init cause", err)
	}
}

func TestNewInitPanic(t *testing.T) {
	_, err := svclife.New(
		svclife.WithComponent("panic-init", func(lc svclife.Lifecycle) {
			lc.SetStart(func(context.Context) error { return nil })
			panic("init panic")
		}),
	)
	var initErr *svclife.InitError
	if !errors.As(err, &initErr) {
		t.Fatalf("New error=%T %v want *InitError", err, err)
	}
	if initErr.Component != "panic-init" {
		t.Fatalf("InitError.Component=%q want panic-init", initErr.Component)
	}
	var panicErr *svclife.PanicError
	if !errors.As(err, &panicErr) {
		t.Fatalf("New error=%v want *PanicError in chain", err)
	}
	if panicErr.Component != "panic-init" || panicErr.Phase != svclife.PhaseInit {
		t.Fatalf("PanicError=(component=%q phase=%v) want panic-init/init", panicErr.Component, panicErr.Phase)
	}
}

func TestNewDuplicateHook(t *testing.T) {
	tests := []struct {
		name     string
		register func(svclife.Lifecycle)
	}{
		{
			name: "start",
			register: func(lc svclife.Lifecycle) {
				lc.SetStart(func(context.Context) error { return nil })
				lc.SetStart(func(context.Context) error { return nil })
			},
		},
		{
			name: "before-stop",
			register: func(lc svclife.Lifecycle) {
				lc.SetBeforeStop(func(context.Context) error { return nil })
				lc.SetBeforeStop(func(context.Context) error { return nil })
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := svclife.New(svclife.WithComponent("dup-hook", tt.register))
			if !errors.Is(err, svclife.ErrDuplicateHook) {
				t.Fatalf("New error=%v want ErrDuplicateHook", err)
			}
		})
	}
}

func TestNewComponentNoHook(t *testing.T) {
	_, err := svclife.New(
		svclife.WithComponent("empty", func(svclife.Lifecycle) {}),
	)
	if !errors.Is(err, svclife.ErrComponentNoHook) {
		t.Fatalf("New error=%v want ErrComponentNoHook", err)
	}
}

func TestNewBeforeStopOnlyComponentIsValid(t *testing.T) {
	called := false
	app, err := svclife.New(
		svclife.WithComponent("before-stop-only", func(lc svclife.Lifecycle) {
			lc.SetBeforeStop(func(context.Context) error {
				called = true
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
	if err := app.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if !called {
		t.Fatal("BeforeStop hook was not called")
	}
}
