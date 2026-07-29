package svclife_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	svclife "github.com/legamerdc/hive/svclife"
)

// DI 测试用类型。
type diDB struct{ id int }
type diCache struct{ id int }
type diConfig struct{ name string }
type diY struct{ from int }

type greeter interface{ greet() string }
type greeterImpl struct{}

func (greeterImpl) greet() string { return "hi" }

// startStop 注册一对记录到 rec 的 Start/Stop 回调。
func startStop(lc svclife.Lifecycle, rec *eventRecorder, name string) {
	lc.SetStart(func(context.Context) error { rec.record(name + ".start"); return nil })
	lc.SetStop(func(context.Context) error { rec.record(name + ".stop"); return nil })
}

func runLifecycle(t *testing.T, app *svclife.App) {
	t.Helper()
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := app.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

// 1. 基本注入：A 产出 *diDB、B(lc,*diDB) 消费 ⇒ 推导 A→B（即使 B 注册在前），Start A 先 B 后、Stop 逆序，
// 且 B 拿到 A 产出的实例。
func TestDIBasicInjection(t *testing.T) {
	var rec eventRecorder
	db := &diDB{id: 42}
	var got *diDB

	app, err := svclife.New(
		// server 先注册（regIndex 小）：若无 DI 边，tie-break 会让它先 Start；DI 边强制 db 先行。
		svclife.WithComponent("server", func(lc svclife.Lifecycle, d *diDB) error {
			lc.SetStart(func(context.Context) error { rec.record("server.start"); got = d; return nil })
			lc.SetStop(func(context.Context) error { rec.record("server.stop"); return nil })
			return nil
		}),
		svclife.WithComponent("db", func(lc svclife.Lifecycle) *diDB {
			startStop(lc, &rec, "db")
			return db
		}),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	runLifecycle(t, app)
	rec.require(t, []string{"db.start", "server.start", "server.stop", "db.stop"})
	if got != db {
		t.Fatalf("injected *diDB=%v want %v", got, db)
	}
}

// 2. DI 边 + DependsOn 合并/重复：二者并存且重复（DependsOn 也声明 db），全序确定、去重不误报环。
func TestDIEdgeMergesWithDependsOn(t *testing.T) {
	var rec eventRecorder
	app, err := svclife.New(
		svclife.WithComponent("db", func(lc svclife.Lifecycle) *diDB {
			startStop(lc, &rec, "db")
			return &diDB{}
		}),
		// 同时通过 DI 入参与 DependsOn 依赖 db（重复边）：入度只算一次，不应误报环。
		svclife.WithComponent("server", func(lc svclife.Lifecycle, _ *diDB) error {
			startStop(lc, &rec, "server")
			return nil
		}, svclife.DependsOn("db")),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	runLifecycle(t, app)
	rec.require(t, []string{"db.start", "server.start", "server.stop", "db.stop"})
}

// 3. DI 边参与拓扑序 + regIndex 同层 tie-break：无依赖的同层组件按注册序，DI 边改变层次后仍确定。
func TestDITopoOrderWithRegIndexTieBreak(t *testing.T) {
	var rec eventRecorder
	app, err := svclife.New(
		svclife.WithComponent("cfg", func(lc svclife.Lifecycle) *diConfig {
			startStop(lc, &rec, "cfg")
			return &diConfig{}
		}),
		svclife.WithComponent("a", func(lc svclife.Lifecycle) { startStop(lc, &rec, "a") }),
		svclife.WithComponent("b", func(lc svclife.Lifecycle, _ *diConfig) { startStop(lc, &rec, "b") }),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	runLifecycle(t, app)
	// cfg、a 同层（入度 0）：按 regIndex cfg 先 a 后；b 依赖 cfg，排在两者之后。
	rec.require(t, []string{
		"cfg.start", "a.start", "b.start",
		"b.stop", "a.stop", "cfg.stop",
	})
}

// 4. 可满足性失败：消费无产出者的类型 ⇒ ErrUnsatisfiedDependency（指明节点 + 类型）。
func TestDIUnsatisfiedDependency(t *testing.T) {
	_, err := svclife.New(
		svclife.WithComponent("server", func(lc svclife.Lifecycle, _ *diDB) error {
			lc.SetStart(func(context.Context) error { return nil })
			return nil
		}),
	)
	if !errors.Is(err, svclife.ErrUnsatisfiedDependency) {
		t.Fatalf("New error=%v want ErrUnsatisfiedDependency", err)
	}
	// 诊断须同时指明消费者节点与缺失类型。
	if !strings.Contains(err.Error(), "server") || !strings.Contains(err.Error(), "diDB") {
		t.Fatalf("error %q should mention consumer node and missing type", err.Error())
	}
}

// requireCycle 断言 err 为 ErrCyclicDependency 且报文含期望的环路径（如 "[a b a]"），
// 防止 findCycle 退化成空/错路径仍被 errors.Is 放过（john 评审）。
func requireCycle(t *testing.T, err error, wantPath string) {
	t.Helper()
	if !errors.Is(err, svclife.ErrCyclicDependency) {
		t.Fatalf("New error=%v want ErrCyclicDependency", err)
	}
	if !strings.Contains(err.Error(), wantPath) {
		t.Fatalf("cycle error %q should contain path %q", err.Error(), wantPath)
	}
}

// 5. 精确匹配反向用例：产出具体类型 *bytes.Buffer 不满足入参接口 io.Reader（不做 assignability）。
func TestDIExactMatchNoAssignability(t *testing.T) {
	_, err := svclife.New(
		svclife.WithComponent("buf", func(lc svclife.Lifecycle) *bytes.Buffer {
			startStopNoop(lc)
			return &bytes.Buffer{}
		}),
		svclife.WithComponent("reader", func(lc svclife.Lifecycle, _ io.Reader) {
			startStopNoop(lc)
		}),
	)
	if !errors.Is(err, svclife.ErrUnsatisfiedDependency) {
		t.Fatalf("New error=%v want ErrUnsatisfiedDependency (concrete must not satisfy interface)", err)
	}
}

// 5b. 把产出类型声明为接口即可按接口注入（component 返回 io.Reader / provider 返回 io.Reader）。
func TestDIInterfaceProducerSatisfiesInterfaceConsumer(t *testing.T) {
	var rec eventRecorder
	app, err := svclife.New(
		svclife.WithComponent("src", func(lc svclife.Lifecycle) io.Reader {
			startStop(lc, &rec, "src")
			return bytes.NewBufferString("x")
		}),
		svclife.WithComponent("sink", func(lc svclife.Lifecycle, r io.Reader) {
			lc.SetStart(func(context.Context) error {
				rec.record("sink.start")
				if r == nil {
					t.Errorf("io.Reader injected as nil")
				}
				return nil
			})
		}),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	_ = app.Stop()
}

// 6 / 13. B1 全局重复产出：两个产出者覆盖同一类型 ⇒ ErrDuplicateProvider（component×component、
// provider×component、同一 WithProvider 内多个 ctor）。
func TestDIDuplicateProvider(t *testing.T) {
	t.Run("component-vs-component", func(t *testing.T) {
		_, err := svclife.New(
			svclife.WithComponent("a", func(lc svclife.Lifecycle) *diDB { startStopNoop(lc); return &diDB{} }),
			svclife.WithComponent("b", func(lc svclife.Lifecycle) *diDB { startStopNoop(lc); return &diDB{} }),
		)
		if !errors.Is(err, svclife.ErrDuplicateProvider) {
			t.Fatalf("New error=%v want ErrDuplicateProvider", err)
		}
	})
	t.Run("provider-vs-component-first-producer-stable", func(t *testing.T) {
		// provider regIndex 0 先于 component regIndex 1：报文「首个产出者」应为 provider#0。
		_, err := svclife.New(
			svclife.WithProvider(func() *diDB { return &diDB{} }),
			svclife.WithComponent("db", func(lc svclife.Lifecycle) *diDB { startStopNoop(lc); return &diDB{} }),
		)
		if !errors.Is(err, svclife.ErrDuplicateProvider) {
			t.Fatalf("New error=%v want ErrDuplicateProvider", err)
		}
		msg := err.Error()
		if !strings.Contains(msg, "provider#0") || !strings.Contains(msg, `"db"`) {
			t.Fatalf("error %q should mention both producers (provider#0 and db)", msg)
		}
	})
	t.Run("same-withprovider-multiple-ctors", func(t *testing.T) {
		_, err := svclife.New(
			svclife.WithProvider(
				func() *diDB { return &diDB{} },
				func() *diDB { return &diDB{} },
			),
		)
		if !errors.Is(err, svclife.ErrDuplicateProvider) {
			t.Fatalf("New error=%v want ErrDuplicateProvider", err)
		}
	})
}

// 7. DI 环 / 混合环：纯 DI 环、DI+DependsOn 混合环 ⇒ ErrCyclicDependency，且报文给出具体环路径。
func TestDICycle(t *testing.T) {
	t.Run("pure-di-cycle", func(t *testing.T) {
		// a 产出 *diDB 消费 *diCache；b 产出 *diCache 消费 *diDB ⇒ a→b、b→a。
		_, err := svclife.New(
			svclife.WithComponent("a", func(lc svclife.Lifecycle, _ *diCache) *diDB {
				startStopNoop(lc)
				return &diDB{}
			}),
			svclife.WithComponent("b", func(lc svclife.Lifecycle, _ *diDB) *diCache {
				startStopNoop(lc)
				return &diCache{}
			}),
		)
		requireCycle(t, err, "[a b a]")
	})
	t.Run("mixed-di-dependson-cycle", func(t *testing.T) {
		// a DI 依赖 b 的产出（b→a）；b DependsOn a（a→b）。findCycle 须沿合并边集合遍历才能提取该混合环。
		_, err := svclife.New(
			svclife.WithComponent("a", func(lc svclife.Lifecycle, _ *diCache) {
				startStopNoop(lc)
			}),
			svclife.WithComponent("b", func(lc svclife.Lifecycle) *diCache {
				startStopNoop(lc)
				return &diCache{}
			}, svclife.DependsOn("a")),
		)
		requireCycle(t, err, "[a b a]")
	})
}

// 8. B2 自依赖：DI 自环（产出 T 且入参 T）与 DependsOn 自指 ⇒ 均 ErrCyclicDependency，路径为自环。
func TestDISelfDependency(t *testing.T) {
	t.Run("di-self-loop", func(t *testing.T) {
		_, err := svclife.New(
			svclife.WithComponent("a", func(lc svclife.Lifecycle, _ *diDB) *diDB {
				startStopNoop(lc)
				return &diDB{}
			}),
		)
		requireCycle(t, err, "[a a]")
	})
	t.Run("dependson-self", func(t *testing.T) {
		_, err := svclife.New(
			svclife.WithComponent("a", func(lc svclife.Lifecycle) { startStopNoop(lc) }, svclife.DependsOn("a")),
		)
		requireCycle(t, err, "[a a]")
	})
}

// 9. 错误优先级：重复产出 / 缺产出者 / 未知依赖 与「环」同时存在时，先报前者、不报不可信的环。
func TestDIErrorPriorityGraphIncompleteBeforeCycle(t *testing.T) {
	noCycle := func(t *testing.T, err error) {
		t.Helper()
		if errors.Is(err, svclife.ErrCyclicDependency) {
			t.Fatalf("error should NOT report cycle when graph is incomplete: %v", err)
		}
	}
	t.Run("unsatisfied-before-cycle", func(t *testing.T) {
		// a、b 互相 DI 依赖（潜在环），但 a 还消费一个无产出者的 *diConfig。
		_, err := svclife.New(
			svclife.WithComponent("a", func(lc svclife.Lifecycle, _ *diCache, _ *diConfig) *diDB {
				startStopNoop(lc)
				return &diDB{}
			}),
			svclife.WithComponent("b", func(lc svclife.Lifecycle, _ *diDB) *diCache {
				startStopNoop(lc)
				return &diCache{}
			}),
		)
		if !errors.Is(err, svclife.ErrUnsatisfiedDependency) {
			t.Fatalf("New error=%v want ErrUnsatisfiedDependency", err)
		}
		noCycle(t, err)
	})
	t.Run("duplicate-before-cycle", func(t *testing.T) {
		// a、b 都产出 *diDB（重复产出），且 DependsOn 互指构成环。
		_, err := svclife.New(
			svclife.WithComponent("a", func(lc svclife.Lifecycle) *diDB { startStopNoop(lc); return &diDB{} }, svclife.DependsOn("b")),
			svclife.WithComponent("b", func(lc svclife.Lifecycle) *diDB { startStopNoop(lc); return &diDB{} }, svclife.DependsOn("a")),
		)
		if !errors.Is(err, svclife.ErrDuplicateProvider) {
			t.Fatalf("New error=%v want ErrDuplicateProvider", err)
		}
		noCycle(t, err)
	})
	t.Run("unknown-before-cycle", func(t *testing.T) {
		// a 消费 *diDB（b 产出）⇒ b→a；b DependsOn a ⇒ a→b 构成环；a 还 DependsOn 未知 ghost。
		_, err := svclife.New(
			svclife.WithComponent("a", func(lc svclife.Lifecycle, _ *diDB) {}, svclife.DependsOn("ghost")),
			svclife.WithComponent("b", func(lc svclife.Lifecycle) *diDB { startStopNoop(lc); return &diDB{} }, svclife.DependsOn("a")),
		)
		if !errors.Is(err, svclife.ErrUnknownDependency) {
			t.Fatalf("New error=%v want ErrUnknownDependency", err)
		}
		noCycle(t, err)
	})
}

// 10. WithProvider：被消费 ⇒ 合法、不参与生命周期；接口产出不被擦除；多产出可分别注入。
func TestDIProvider(t *testing.T) {
	t.Run("value-consumed", func(t *testing.T) {
		var rec eventRecorder
		db := &diDB{id: 7}
		var got *diDB
		app, err := svclife.New(
			svclife.WithProvider(func() *diDB { return db }),
			svclife.WithComponent("user", func(lc svclife.Lifecycle, d *diDB) {
				lc.SetStart(func(context.Context) error { rec.record("user.start"); got = d; return nil })
				lc.SetStop(func(context.Context) error { rec.record("user.stop"); return nil })
			}),
		)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		runLifecycle(t, app)
		// 仅 component 进入生命周期，provider 无任何 Start/Stop 动作。
		rec.require(t, []string{"user.start", "user.stop"})
		if got != db {
			t.Fatalf("provider value not injected: got %v want %v", got, db)
		}
	})
	t.Run("interface-not-erased", func(t *testing.T) {
		// provider 声明返回 io.Reader：必须按 io.Reader 登记（而非动态 *bytes.Buffer）。
		_, err := svclife.New(
			svclife.WithProvider(func() io.Reader { return bytes.NewBufferString("x") }),
			svclife.WithComponent("sink", func(lc svclife.Lifecycle, _ io.Reader) { startStopNoop(lc) }),
		)
		if err != nil {
			t.Fatalf("New error=%v want success (interface provider should satisfy io.Reader)", err)
		}
	})
	t.Run("multi-output", func(t *testing.T) {
		var gotDB *diDB
		var gotCache *diCache
		app, err := svclife.New(
			svclife.WithProvider(func() (*diDB, *diCache, error) { return &diDB{id: 1}, &diCache{id: 2}, nil }),
			svclife.WithComponent("u1", func(lc svclife.Lifecycle, d *diDB) {
				lc.SetStart(func(context.Context) error { gotDB = d; return nil })
			}),
			svclife.WithComponent("u2", func(lc svclife.Lifecycle, c *diCache) {
				lc.SetStart(func(context.Context) error { gotCache = c; return nil })
			}),
		)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := app.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		_ = app.Stop()
		if gotDB == nil || gotCache == nil {
			t.Fatalf("multi-output provider not injected: db=%v cache=%v", gotDB, gotCache)
		}
	})
	t.Run("provider-only-app", func(t *testing.T) {
		// 只有 provider、无 component：New 成功、Start 无组件、provider 不进生命周期。
		app, err := svclife.New(svclife.WithProvider(func() *diDB { return &diDB{} }))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		runLifecycle(t, app)
	})
}

// 11. provider 执行顺序：多个 provider 按 regIndex 序、且全部先于任何 component（含 provider 注册在 component 之后）。
func TestDIProviderExecutionOrder(t *testing.T) {
	var rec eventRecorder
	_, err := svclife.New(
		// component 先注册：但 provider 仍先执行。
		svclife.WithComponent("c", func(lc svclife.Lifecycle, _ *diDB, _ *diCache) {
			rec.record("component:c")
			startStopNoop(lc)
		}),
		svclife.WithProvider(func() *diDB { rec.record("provider:db"); return &diDB{} }),
		svclife.WithProvider(func() *diCache { rec.record("provider:cache"); return &diCache{} }),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// provider 按 regIndex 序（db、cache）执行，且均先于 component c 的 init。
	rec.require(t, []string{"provider:db", "provider:cache", "component:c"})
}

// 12. 0-hook 产出者 + 传递顺序（关键红线）：A(有 hook) 产出 X → C(无 hook) 消费 X 产出 Y → B(lc,Y,有 hook)。
// C 在构造期产出 Y、Start/Stop 对 C 为 no-op；生命周期顺序须满足 A.Start 先于 B.Start、B.Stop 先于 A.Stop。
func TestDIZeroHookProducerTransitiveOrder(t *testing.T) {
	var rec eventRecorder
	app, err := svclife.New(
		svclife.WithComponent("A", func(lc svclife.Lifecycle) *diDB {
			startStop(lc, &rec, "A")
			return &diDB{}
		}),
		// C：无 hook、仅中转产出 Y（消费 X=*diDB，产出 Y=*diY）。
		svclife.WithComponent("C", func(lc svclife.Lifecycle, _ *diDB) *diY {
			return &diY{from: 1}
		}),
		svclife.WithComponent("B", func(lc svclife.Lifecycle, _ *diY) {
			startStop(lc, &rec, "B")
		}),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	runLifecycle(t, app)
	// C 无 Start/Stop 事件；A.Start 先于 B.Start、B.Stop 先于 A.Stop（0-hook 中间组件不破坏传递序）。
	rec.require(t, []string{"A.start", "B.start", "B.stop", "A.stop"})
}

// 13. WithProvider 形态校验：各类非法形态 ⇒ ErrInvalidProvider。
func TestDIInvalidProvider(t *testing.T) {
	tests := []struct {
		name string
		ctor any
	}{
		{name: "non-function", ctor: 123},
		{name: "has-input", ctor: func(*diConfig) *diDB { return &diDB{} }},
		{name: "no-non-error-output", ctor: func() error { return nil }},
		{name: "no-output", ctor: func() {}},
		{name: "produce-lifecycle", ctor: func() svclife.Lifecycle { return nil }},
		{name: "non-trailing-error-output", ctor: func() (error, *diDB) { return nil, &diDB{} }},
		{name: "duplicate-output-type", ctor: func() (*diDB, *diDB) { return &diDB{}, &diDB{} }},
		{name: "variadic", ctor: func(...int) *diDB { return &diDB{} }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := svclife.New(svclife.WithProvider(tt.ctor))
			if !errors.Is(err, svclife.ErrInvalidProvider) {
				t.Fatalf("New error=%v want ErrInvalidProvider", err)
			}
		})
	}
	t.Run("nil-func-value", func(t *testing.T) {
		var nilCtor func() *diDB
		_, err := svclife.New(svclife.WithProvider(nilCtor))
		if !errors.Is(err, svclife.ErrInvalidProvider) {
			t.Fatalf("New error=%v want ErrInvalidProvider", err)
		}
	})
}

// 14. WithComponent 0-hook 放宽：产出但无 hook ⇒ 合法；既无 hook 又无产出 ⇒ ErrComponentNoHook
// （含「只消费依赖、依赖已满足、但无 hook 无产出」）。
func TestDIZeroHookRelaxation(t *testing.T) {
	t.Run("producer-no-hook-legal", func(t *testing.T) {
		_, err := svclife.New(
			svclife.WithComponent("p", func(lc svclife.Lifecycle) *diDB { return &diDB{} }),
			svclife.WithComponent("c", func(lc svclife.Lifecycle, _ *diDB) { startStopNoop(lc) }),
		)
		if err != nil {
			t.Fatalf("New error=%v want success (producer with no hook is legal)", err)
		}
	})
	t.Run("no-hook-no-output-rejected", func(t *testing.T) {
		_, err := svclife.New(
			svclife.WithComponent("empty", func(svclife.Lifecycle) {}),
		)
		if !errors.Is(err, svclife.ErrComponentNoHook) {
			t.Fatalf("New error=%v want ErrComponentNoHook", err)
		}
	})
	t.Run("consume-only-no-hook-no-output-rejected", func(t *testing.T) {
		_, err := svclife.New(
			svclife.WithComponent("p", func(lc svclife.Lifecycle) *diDB { return &diDB{} }),
			// 只消费、依赖满足、但无 hook 无产出 ⇒ 仍报 ErrComponentNoHook。
			svclife.WithComponent("c", func(lc svclife.Lifecycle, _ *diDB) {}),
		)
		if !errors.Is(err, svclife.ErrComponentNoHook) {
			t.Fatalf("New error=%v want ErrComponentNoHook", err)
		}
	})
}

// 15. 多产出注入：func(lc)(*diDB,*diCache,error) 两类型分别被不同消费者注入；部分消费（仅 *diDB）合法。
func TestDIMultiOutputComponent(t *testing.T) {
	t.Run("both-consumed", func(t *testing.T) {
		var d *diDB
		var c *diCache
		app, err := svclife.New(
			svclife.WithComponent("src", func(lc svclife.Lifecycle) (*diDB, *diCache, error) {
				startStopNoop(lc)
				return &diDB{id: 1}, &diCache{id: 2}, nil
			}),
			svclife.WithComponent("ud", func(lc svclife.Lifecycle, x *diDB) {
				lc.SetStart(func(context.Context) error { d = x; return nil })
			}),
			svclife.WithComponent("uc", func(lc svclife.Lifecycle, x *diCache) {
				lc.SetStart(func(context.Context) error { c = x; return nil })
			}),
		)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := app.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		_ = app.Stop()
		if d == nil || c == nil {
			t.Fatalf("multi-output not injected: d=%v c=%v", d, c)
		}
	})
	t.Run("partial-consume-legal", func(t *testing.T) {
		_, err := svclife.New(
			svclife.WithComponent("src", func(lc svclife.Lifecycle) (*diDB, *diCache, error) {
				startStopNoop(lc)
				return &diDB{}, &diCache{}, nil
			}),
			svclife.WithComponent("ud", func(lc svclife.Lifecycle, _ *diDB) { startStopNoop(lc) }),
		)
		if err != nil {
			t.Fatalf("New error=%v want success (partial consume is legal)", err)
		}
	})
}

// 16. 首个构造失败即停：producer component 构造失败、或 provider 返回 error / panic ⇒ InitError、
// 消费者不执行、New 返回、无回滚。
func TestDIFirstConstructFailureStops(t *testing.T) {
	t.Run("producer-component-init-error", func(t *testing.T) {
		boom := errors.New("producer boom")
		consumerRan := false
		_, err := svclife.New(
			svclife.WithComponent("p", func(lc svclife.Lifecycle) (*diDB, error) {
				return nil, boom
			}),
			svclife.WithComponent("c", func(lc svclife.Lifecycle, _ *diDB) {
				consumerRan = true
				startStopNoop(lc)
			}),
		)
		var ie *svclife.InitError
		if !errors.As(err, &ie) || ie.Component != "p" {
			t.Fatalf("New error=%v want *InitError{Component:p}", err)
		}
		if !errors.Is(err, boom) {
			t.Fatalf("error %v should wrap producer cause", err)
		}
		if consumerRan {
			t.Fatal("consumer must not run after producer init failure")
		}
	})
	t.Run("provider-returns-error", func(t *testing.T) {
		boom := errors.New("provider boom")
		componentRan := false
		_, err := svclife.New(
			svclife.WithProvider(func() (*diDB, error) { return nil, boom }),
			svclife.WithComponent("c", func(lc svclife.Lifecycle, _ *diDB) {
				componentRan = true
				startStopNoop(lc)
			}),
		)
		var ie *svclife.InitError
		if !errors.As(err, &ie) || ie.Component != "provider#0" {
			t.Fatalf("New error=%v want *InitError{Component:provider#0}", err)
		}
		if !errors.Is(err, boom) {
			t.Fatalf("error %v should wrap provider cause", err)
		}
		if componentRan {
			t.Fatal("component must not run after provider failure (provider runs first)")
		}
	})
	t.Run("provider-panics", func(t *testing.T) {
		_, err := svclife.New(
			svclife.WithProvider(func() *diDB { panic("provider panic") }),
			svclife.WithComponent("c", func(lc svclife.Lifecycle, _ *diDB) { startStopNoop(lc) }),
		)
		var ie *svclife.InitError
		if !errors.As(err, &ie) || ie.Component != "provider#0" {
			t.Fatalf("New error=%v want *InitError{Component:provider#0}", err)
		}
		var pe *svclife.PanicError
		if !errors.As(err, &pe) || pe.Component != "provider#0" {
			t.Fatalf("New error=%v want *PanicError{Component:provider#0} in chain", err)
		}
	})
}

// 19. typed-nil 产出可注入：产出 (*diDB)(nil) 或 provider func() *diDB { return nil } 被消费 ⇒
// 消费者拿到 nil，不被误判缺产出者。
func TestDITypedNilProductInjectable(t *testing.T) {
	t.Run("provider-nil-pointer", func(t *testing.T) {
		injected := false
		var got *diDB = &diDB{id: 1} // 预置非 nil，验证确实被注入为 nil
		app, err := svclife.New(
			svclife.WithProvider(func() *diDB { return nil }),
			svclife.WithComponent("c", func(lc svclife.Lifecycle, d *diDB) {
				lc.SetStart(func(context.Context) error { injected = true; got = d; return nil })
			}),
		)
		if err != nil {
			t.Fatalf("New error=%v want success (typed-nil product is a valid producer)", err)
		}
		if err := app.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		_ = app.Stop()
		if !injected || got != nil {
			t.Fatalf("consumer should receive nil *diDB (injected=%v got=%v)", injected, got)
		}
	})
	t.Run("component-nil-pointer", func(t *testing.T) {
		_, err := svclife.New(
			svclife.WithComponent("p", func(lc svclife.Lifecycle) *diDB { startStopNoop(lc); return nil }),
			svclife.WithComponent("c", func(lc svclife.Lifecycle, _ *diDB) { startStopNoop(lc) }),
		)
		if err != nil {
			t.Fatalf("New error=%v want success", err)
		}
	})
	t.Run("provider-nil-interface", func(t *testing.T) {
		// 边界：返回类型为接口、值为 nil。须按声明的接口静态类型登记，且消费者拿到 nil 接口。
		injected := false
		var got io.Reader = bytes.NewBufferString("seed")
		app, err := svclife.New(
			svclife.WithProvider(func() io.Reader { return nil }),
			svclife.WithComponent("c", func(lc svclife.Lifecycle, r io.Reader) {
				lc.SetStart(func(context.Context) error { injected = true; got = r; return nil })
			}),
		)
		if err != nil {
			t.Fatalf("New error=%v want success (nil interface is a valid typed product)", err)
		}
		if err := app.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		_ = app.Stop()
		if !injected || got != nil {
			t.Fatalf("consumer should receive nil io.Reader (injected=%v got=%v)", injected, got)
		}
	})
}

// john 补充：节点级 multierr 同时含 provider 与 component 错误，应一次性全部命中（每个错误来自独立节点）。
func TestDINodeLevelErrorsCombined(t *testing.T) {
	_, err := svclife.New(
		svclife.WithProvider(func() {}),                                             // invalid provider（无产出）
		svclife.WithComponent("", func(lc svclife.Lifecycle) { startStopNoop(lc) }), // 空 name
		svclife.WithComponent("bad-sig", func() {}),                                 // 无 Lifecycle 签名
		svclife.WithComponent("dup", func(lc svclife.Lifecycle) { startStopNoop(lc) }),
		svclife.WithComponent("dup", func(lc svclife.Lifecycle) { startStopNoop(lc) }),
	)
	for _, want := range []error{
		svclife.ErrInvalidProvider,
		svclife.ErrEmptyComponentName,
		svclife.ErrUnsupportedInitSignature,
		svclife.ErrDuplicateComponent,
	} {
		if !errors.Is(err, want) {
			t.Fatalf("New error=%v want errors.Is(..., %v)", err, want)
		}
	}
}

// john 补充：末位 typed-nil error 产出成功；非末位 error-like 产出非法（已在 InvalidForms 覆盖非末位，
// 这里补「末位 typed-nil error」在 provider 与 component 两侧均成功）。
func TestDITrailingTypedNilError(t *testing.T) {
	_, err := svclife.New(
		svclife.WithProvider(func() (*diDB, *typedNilInitErr) { return &diDB{}, nil }),
		svclife.WithComponent("c", func(lc svclife.Lifecycle, _ *diDB) (*diCache, *typedNilInitErr) {
			startStopNoop(lc)
			return &diCache{}, nil
		}),
		svclife.WithComponent("u", func(lc svclife.Lifecycle, _ *diCache) { startStopNoop(lc) }),
	)
	if err != nil {
		t.Fatalf("New error=%v want success (trailing typed-nil error is success)", err)
	}
}

// startStopNoop 注册一个空 Start，使组件「有 hook」（用于不关心顺序、只需合法的用例）。
func startStopNoop(lc svclife.Lifecycle) {
	lc.SetStart(func(context.Context) error { return nil })
}
