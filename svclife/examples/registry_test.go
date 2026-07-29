package examples_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/legamerdc/hive/provider"
	"github.com/legamerdc/hive/standards/naming"
	"github.com/legamerdc/hive/standards/node"
	"github.com/legamerdc/hive/svclife"
	"github.com/legamerdc/hive/svclife/examples"
)

// fakeRegistration 实现 naming.Registration[provider.NodeEntryI]，
// 用于测试注入，无需真实 etcd。
type fakeRegistration struct {
	key         string
	mu          sync.Mutex
	lastEntry   provider.NodeEntryI
	updateCount atomic.Int64
	stopped     atomic.Bool
	stopOnce    sync.Once
	doneCh      chan struct{}
}

func newFakeRegistration(key string) *fakeRegistration {
	return &fakeRegistration{
		key:    key,
		doneCh: make(chan struct{}),
	}
}

func (r *fakeRegistration) Key() string { return r.key }

func (r *fakeRegistration) Update(entry provider.NodeEntryI) error {
	r.mu.Lock()
	r.lastEntry = entry
	r.mu.Unlock()
	r.updateCount.Add(1)
	return nil
}

// Stop 关闭 doneCh，用 sync.Once 防重复 close。
func (r *fakeRegistration) Stop() error {
	r.stopOnce.Do(func() {
		r.stopped.Store(true)
		close(r.doneCh)
	})
	return nil
}

func (r *fakeRegistration) Done() <-chan struct{} { return r.doneCh }

func (r *fakeRegistration) Err() error { return nil }

// fakeRegistry 实现 naming.RegistryI[provider.NodeEntryI]，用于测试注入。
// registerErr 非零时，Register 调用返回该错误，模拟注册失败。
type fakeRegistry struct {
	mu            sync.Mutex
	registerCount atomic.Int64
	lastEntry     provider.NodeEntryI
	registration  *fakeRegistration
	registerErr   error
}

func (r *fakeRegistry) Register(
	_ context.Context,
	entry provider.NodeEntryI,
	_ ...naming.RegisterOption,
) (naming.Registration[provider.NodeEntryI], error) {
	r.registerCount.Add(1)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lastEntry = entry
	if r.registerErr != nil {
		return nil, r.registerErr
	}
	reg := newFakeRegistration(entry.RegisterKey())
	r.registration = reg
	return reg, nil
}

// TestRegistryLifecycle 验证正常生命周期下 Start/BeforeStop/AfterStop 的状态变更。
func TestRegistryLifecycle(t *testing.T) {
	fakeReg := &fakeRegistry{}
	n := node.New("/services/my-svc/node-1", "127.0.0.1:50051")

	app, err := svclife.New(
		svclife.WithComponent("registry", examples.Registry(fakeReg, n)),
	)
	if err != nil {
		t.Fatalf("svclife.New 失败: %v", err)
	}

	// —— 经 Run 驱动：后台启动，等 Start 完成（Register 被调用）——
	done := runApp(app)
	waitFor(t, func() bool { return fakeReg.registerCount.Load() == 1 }, "Start 后 Register 应被调用")

	// Register 被调用恰好 1 次
	if cnt := fakeReg.registerCount.Load(); cnt != 1 {
		t.Errorf("Register 被调用 %d 次，期望 1 次", cnt)
	}
	// 传入的 entry 是 n
	fakeReg.mu.Lock()
	gotEntry := fakeReg.lastEntry
	fakeReg.mu.Unlock()
	if gotEntry != n {
		t.Error("Register 收到的 entry 不是预期的 n")
	}

	// —— 触发优雅停止（含 BeforeStop + Stop + AfterStop），等 Run 返回 ——
	app.Shutdown(svclife.QuitModeQuit)
	<-done

	// BeforeStop hook 把 entry 设为 migrating
	if !n.IsMigrating() {
		t.Error("BeforeStop 后 entry 应处于 migrating 状态")
	}

	// 取出 registration 引用
	fakeReg.mu.Lock()
	reg := fakeReg.registration
	fakeReg.mu.Unlock()
	if reg == nil {
		t.Fatal("fakeReg.registration 为 nil，Register 可能未成功")
	}

	// Update 被调用至少 1 次，且传入了 migrating 状态的 entry
	if cnt := reg.updateCount.Load(); cnt == 0 {
		t.Error("registration.Update 应被调用至少 1 次")
	}
	reg.mu.Lock()
	lastUpdated := reg.lastEntry
	reg.mu.Unlock()
	if lastUpdated == nil || !lastUpdated.IsMigrating() {
		t.Error("最后一次 Update 的 entry 应处于 migrating 状态")
	}

	// AfterStop hook 调用了 registration.Stop()，Done() 已关闭
	if !reg.stopped.Load() {
		t.Error("registration.Stop 应被调用（AfterStop 阶段触发）")
	}
	select {
	case <-reg.Done():
		// Done 已关闭，符合预期
	default:
		t.Error("registration.Done() 应在 AfterStop 后关闭")
	}
}

// TestRegistryStartFailureRollsBack 验证 Start 失败时框架不调用本组件的 BeforeStop/Stop/AfterStop。
func TestRegistryStartFailureRollsBack(t *testing.T) {
	registerErr := errors.New("etcd: connection refused")
	fakeReg := &fakeRegistry{registerErr: registerErr}
	n := node.New("/services/my-svc/node-1", "127.0.0.1:50051")

	app, err := svclife.New(
		svclife.WithComponent("registry", examples.Registry(fakeReg, n)),
	)
	if err != nil {
		t.Fatalf("svclife.New 失败: %v", err)
	}

	// Run 驱动：Register 失败 ⇒ Start 失败，Run 立即返回 ExitStartFail（无需等待信号）。
	if code := app.Run(); code != int(svclife.ExitStartFail) {
		t.Fatalf("退出码 = %d，期望 ExitStartFail(%d)", code, svclife.ExitStartFail)
	}

	// 退出原因应携带 *svclife.StartError
	var startErr *svclife.StartError
	if reason := app.ExitReason(); !errors.As(reason.Err, &startErr) {
		t.Errorf("期望 ExitReason.Err 为 *svclife.StartError，实际 %T: %v", reason.Err, reason.Err)
	}

	// Start 失败时，框架不调用本组件的 BeforeStop/Stop/AfterStop；
	// Register 返回 nil + err，registration 根本未创建。
	fakeReg.mu.Lock()
	reg := fakeReg.registration
	fakeReg.mu.Unlock()
	if reg != nil {
		t.Error("Register 失败时不应创建 registration")
		if cnt := reg.updateCount.Load(); cnt != 0 {
			t.Errorf("registration.Update 不应被调用，实际调用 %d 次", cnt)
		}
		if reg.stopped.Load() {
			t.Error("registration.Stop 不应被调用（Start 失败时框架不回调本组件 BeforeStop/Stop/AfterStop）")
		}
	}
}
