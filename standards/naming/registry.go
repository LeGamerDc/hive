package naming

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/legamerdc/hive/logger"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

// ============================================================================
// Registry Errors
// ============================================================================

var (
	// ErrAlreadyRegistered key 已被其他进程注册
	ErrAlreadyRegistered = errors.New("naming: key already registered by another process")
	// ErrRegistrationStopped 注册已停止
	ErrRegistrationStopped = errors.New("naming: registration stopped")
	// ErrKeyMismatch 更新时 key 不匹配
	ErrKeyMismatch = errors.New("naming: entry key mismatch on update")
	// ErrKeepaliveFailed keepalive 失败。租约过期同样归入这一类——
	ErrKeepaliveFailed = errors.New("naming: keepalive failed")
	// ErrInvalidArgument 参数无效
	ErrInvalidArgument = errors.New("naming: invalid argument")
	// ErrRetrying 注册正在重试中，Update 只更新了内存中的 entry，
	// 重新注册成功后会自动使用最新的 entry
	ErrRetrying = errors.New("naming: registration is retrying, entry updated in memory only")
)

// ============================================================================
// Registry Types
// ============================================================================

// registrationState 表示注册的内部状态
type registrationState int32

const (
	stateActive   registrationState = iota // keepalive 正常运行
	stateRetrying                          // keepalive 失败，正在重新注册
	stateStopped                           // 已停止
)

// Registration 表示一个活跃的注册，由 RegistryI.Register 返回。
//
// 典型调用顺序：Register() 返回后可随时 Update()/Key()，Done() 关闭后读 Err()。
// 所有方法都可以并发调用。
type Registration[E Entry] interface {
	// Key 返回注册的 key，注册期内不变。
	Key() string

	// Update 用新的 Entry 覆盖已注册的内容，entry.RegisterKey() 必须与 Key() 一致，
	// 否则返回 ErrKeyMismatch。
	//
	// 无论返回什么，新 entry 都已被记为「最新期望状态」，后续重注册会使用它。
	// 三种返回需要分别对待：
	//   - nil：已写入 etcd；
	//   - ErrRetrying：注册正处于重试中（或租约刚失效），只更新了内存，
	//     重新注册成功后自动同步。这是信息性的，通常可以忽略；
	//   - ErrRegistrationStopped：注册已结束，不会再同步；
	//   - 其它：etcd 写入失败，可由调用方自行重试。
	Update(entry E) error

	// Stop 主动停止注册，效果等同于取消传给 Register 的 ctx：
	// keepalive 退出、租约被回收、Done() 关闭。可重复调用，永远返回 nil。
	//
	// Stop 只发出停止信号、不等待结束；需要确认已结束请等 Done()。
	Stop() error

	// Done 返回一个 channel，注册永久结束时关闭（ctx 取消 / Stop() /
	// 未配置重试的 etcd 故障 / 超过 MaxAttempts）。
	Done() <-chan struct{}

	// Err 返回最近一次失败的原因。主动 Stop() 或 ctx 取消属于正常结束，返回 nil。
	// 应在 Done() 关闭后读取，才能作为「结束原因」使用。
	Err() error
}

// RegistryI 服务注册接口。
type RegistryI[E Entry] interface {
	// Register 注册一个服务条目：申请租约、写入 etcd，并启动后台 keepalive。
	// 返回成功即表示 key 已经在 etcd 上可见。
	//
	// 传入的 ctx 控制整个注册生命周期（取消即注销），不要传请求级的短 ctx。
	//
	// 错误均为终态，重试同一次调用没有意义：
	//   - ErrAlreadyRegistered：key 已被其他进程占用（首次注册用事务检查）；
	//   - ErrInvalidArgument：entry 为 nil；
	//   - 其它：etcd 请求失败（此时刚申请的租约已被回收）。
	Register(ctx context.Context, entry E, opts ...RegisterOption) (Registration[E], error)
}

// ============================================================================
// Registry Options
// ============================================================================

// RegisterRetryPolicy 是 keepalive 失败后的重新注册策略。
//
// 每次重试都会重新申请租约并把当前 entry（含 Update 写入内存的最新值）重新 Put，
// 因此重试成功后注册内容是最新的。重试期间该 key 在 etcd 上是缺失的。
type RegisterRetryPolicy struct {
	// Backoff 返回第 attempt 次重试前的等待时间，attempt 从 1 开始。
	// 返回 <= 0 表示不等待，立即重试。
	Backoff func(attempt int) time.Duration

	// MaxAttempts 最大重试次数，0 表示无限重试。
	// 超过后注册永久结束、Done() 关闭。
	MaxAttempts int
}

// DefaultRegisterBackoff 默认退避策略：指数退避，封顶 30 秒。
// attempt <= 1 时返回 1 秒。
func DefaultRegisterBackoff(attempt int) time.Duration {
	if attempt <= 1 {
		return time.Second
	}
	// 在指数计算前封顶，避免持续重试导致 time.Duration 溢出。
	if attempt >= 6 {
		return 30 * time.Second
	}
	return time.Second * time.Duration(1<<uint(attempt-1))
}

// RegisterOptions 是 Register 的配置，用 RegisterOption 修改。
type RegisterOptions struct {
	TTL         int                  // 租约 TTL（秒），默认 10，最小 2
	RetryPolicy *RegisterRetryPolicy // nil（默认）表示 keepalive 失败即结束，不重新注册
}

// RegisterOption 修改 RegisterOptions。
type RegisterOption func(*RegisterOptions)

// WithTTL 设置租约 TTL，单位秒，默认 10。小于 2 的值会被抬到 2。
//
// TTL 决定进程异常退出后 key 最多多久才从 etcd 消失：调小能让故障节点更快被摘除，
// 代价是续期请求更频繁、且网络抖动更容易触发租约失效。
func WithTTL(ttl int) RegisterOption {
	return func(o *RegisterOptions) {
		o.TTL = max(ttl, 2)
	}
}

// WithRetry 设置 keepalive 失败后的重新注册策略。
//
// 不设置时默认**不重试**：keepalive 一断注册就结束、Done() 关闭，由使用方决定是重新
// Register 还是让进程退出。对依赖唯一性的上层来说，快速失败往往比自动复活更安全；
// 需要自愈时才显式打开它。
func WithRetry(policy RegisterRetryPolicy) RegisterOption {
	return func(o *RegisterOptions) {
		o.RetryPolicy = &policy
	}
}

func defaultRegisterOptions() *RegisterOptions {
	return &RegisterOptions{
		TTL:         10,
		RetryPolicy: nil, // 默认不重试
	}
}

// ============================================================================
// Registry Implementation
// ============================================================================

// EtcdRegistry etcd 服务注册实现
type EtcdRegistry[E Entry] struct {
	cli *clientv3.Client
}

// NewEtcdRegistry 创建一个新的 etcd 服务注册实例。它本身无状态，可并发用于多次 Register。
func NewEtcdRegistry[E Entry](cli *clientv3.Client) RegistryI[E] {
	return &EtcdRegistry[E]{cli: cli}
}

// Register 注册一个服务条目，语义见 RegistryI.Register。
func (r *EtcdRegistry[E]) Register(ctx context.Context, entry E, opts ...RegisterOption) (Registration[E], error) {
	if isNil(entry) {
		return nil, ErrInvalidArgument
	}

	options := defaultRegisterOptions()
	for _, opt := range opts {
		opt(options)
	}

	// 创建可取消的 context，用于统一控制停止
	ctx, cancel := context.WithCancel(ctx)

	reg := &etcdRegistration[E]{
		cli:    r.cli,
		ctx:    ctx,
		key:    entry.RegisterKey(),
		entry:  entry,
		opts:   options,
		doneCh: make(chan struct{}),
		cancel: cancel,
	}

	// 尝试注册（首次注册检查 key 是否存在）
	if err := reg.register(ctx, true); err != nil {
		cancel()
		return nil, err
	}

	// 启动 keepalive goroutine
	go reg.keepaliveLoop(ctx)

	// Metrics: register started
	registryRegisterTotal.Inc()
	registryActiveRegistrations.Inc()

	return reg, nil
}

func (r *etcdRegistration[E]) register(ctx context.Context, checkExists bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	var cf context.CancelFunc
	ctx, cf = context.WithTimeout(ctx, defaultEtcdRequestTimeout)
	defer cf()
	leaseResp, err := r.cli.Grant(ctx, int64(r.opts.TTL))
	if err != nil {
		return fmt.Errorf("naming: fail grant: %w", err)
	}

	entry := r.entry
	if checkExists {
		// 使用事务确保 key 不存在（首次注册时检查）
		txnResp, txnErr := r.cli.Txn(ctx).
			If(clientv3.Compare(clientv3.CreateRevision(r.key), "=", 0)).
			Then(clientv3.OpPut(r.key, entry.RegisterValue(), clientv3.WithLease(leaseResp.ID))).
			Commit()
		if txnErr != nil {
			// 回收租约
			r.revokeLease(leaseResp.ID)
			return fmt.Errorf("naming: fail txn put: %w", txnErr)
		}
		if !txnResp.Succeeded {
			// key 已存在，回收租约
			r.revokeLease(leaseResp.ID)
			return ErrAlreadyRegistered
		}
	} else {
		// 重试时直接 Put（key 可能已过期被删除）
		_, err = r.cli.Put(ctx, r.key, entry.RegisterValue(), clientv3.WithLease(leaseResp.ID))
		if err != nil {
			r.revokeLease(leaseResp.ID)
			return fmt.Errorf("naming: fail put: %w", err)
		}
	}
	logger.Info("register success", zap.String("key", r.key))

	r.leaseID = leaseResp.ID
	return nil
}

func (r *etcdRegistration[E]) keepalive(ctx context.Context) error {
	r.mu.Lock()
	keepaliveCh, err := r.cli.KeepAlive(ctx, r.leaseID)
	r.mu.Unlock()
	if err != nil {
		return fmt.Errorf("naming: fail keepalive: %w", err)
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case _, ok := <-keepaliveCh:
			if !ok {
				r.setLeaseID(0)
				return ErrKeepaliveFailed
			}
		}
	}
}

func (r *etcdRegistration[E]) keepaliveLoop(ctx context.Context) {
	var stopReason RegistryStopReason

	defer func() {
		r.state.Store(int32(stateStopped))
		r.cleanup()
		close(r.doneCh)
		// Metrics: register stopped
		registryRegisterStoppedTotal.WithLabelValues(string(stopReason)).Inc()
		registryActiveRegistrations.Dec()
	}()

Loop:
	for {
		err := r.keepalive(ctx)
		if err == nil || ctx.Err() != nil {
			// case 1. 用户主动停止（Stop() 或 ctx 取消）
			r.setLatestErr(nil)
			stopReason = RegistryStopReasonContextCancelled
			return
		}

		// case 2. keepalive 失败，进入重试状态
		r.state.Store(int32(stateRetrying))
		r.setLatestErr(err)

		if r.opts.RetryPolicy == nil {
			// 不重试，直接退出
			stopReason = RegistryStopReasonEtcdError
			return
		}

		// 尝试重试：需要重新注册获取新租约
		attempt := 1
		for r.opts.RetryPolicy.MaxAttempts == 0 || attempt <= r.opts.RetryPolicy.MaxAttempts {
			// Metrics: retry
			registryRegisterRetryTotal.Inc()

			if backoff := r.opts.RetryPolicy.Backoff(attempt); backoff > 0 {
				select {
				case <-ctx.Done():
					r.setLatestErr(nil)
					stopReason = RegistryStopReasonContextCancelled
					return
				case <-time.After(backoff):
				}
			}

			// 重新注册获取新租约（不检查 key 存在，因为旧租约过期后 key 已删除）
			if regErr := r.register(ctx, false); regErr != nil {
				if ctx.Err() != nil {
					r.setLatestErr(nil)
					stopReason = RegistryStopReasonContextCancelled
					return
				}
				r.setLatestErr(regErr)
				attempt++
				continue
			}

			// 注册成功，恢复 Active 状态，继续 keepalive
			r.state.Store(int32(stateActive))
			r.setLatestErr(nil)
			continue Loop
		}

		// 超过最大重试次数
		stopReason = RegistryStopReasonMaxRetries
		return
	}
}

// etcdRegistration 表示一个活跃的注册
//
// 使用约定:
//   - 调用顺序：Register() 返回后 -> 可调用 Update()/Key() -> Done() channel 关闭后调用 Err()
//   - Stop() 用于主动停止注册
//   - Update() 在 Retrying 状态下返回 ErrRetrying，但 entry 会被更新到内存，重新注册后自动生效
type etcdRegistration[E Entry] struct {
	cli  *clientv3.Client
	ctx  context.Context
	key  string
	opts *RegisterOptions

	state   atomic.Int32 // registrationState，使用 atomic 访问
	mu      sync.Mutex   // 保护 entry, leaseID 和 etcd 操作
	entry   E
	leaseID clientv3.LeaseID

	errMu     sync.RWMutex
	latestErr error
	doneCh    chan struct{}
	cancel    context.CancelFunc
}

// cleanup 清理资源
func (r *etcdRegistration[E]) cleanup() {
	r.mu.Lock()
	leaseID := r.leaseID
	r.mu.Unlock()

	if leaseID != 0 {
		r.revokeLease(leaseID)
	}
}

// revokeLease 使用独立的短 context 清理租约，避免原请求超时后 Revoke 立即失败。
func (r *etcdRegistration[E]) revokeLease(leaseID clientv3.LeaseID) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultEtcdCleanupTimeout)
	defer cancel()

	if _, err := r.cli.Revoke(ctx, leaseID); err != nil {
		logger.Warn("revoke lease failed", zap.Int64("lease_id", int64(leaseID)), zap.Error(err))
	}
}

func (r *etcdRegistration[E]) setLeaseID(leaseID clientv3.LeaseID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.leaseID = leaseID
}

// Key 返回注册的 key，语义见 Registration.Key。
func (r *etcdRegistration[E]) Key() string {
	return r.key
}

// Update 覆盖已注册的 Entry，语义见 Registration.Update。
func (r *etcdRegistration[E]) Update(entry E) error {
	if isNil(entry) || entry.RegisterKey() == "" {
		return ErrInvalidArgument
	}

	if entry.RegisterKey() != r.key {
		return ErrKeyMismatch
	}

	// 检查状态
	state := registrationState(r.state.Load())
	switch state {
	case stateStopped:
		return ErrRegistrationStopped

	case stateRetrying:
		// 正在重试中，只更新内存中的 entry，重新注册成功后会使用新值
		r.mu.Lock()
		r.entry = entry
		r.mu.Unlock()
		return ErrRetrying

	case stateActive:
		// 正常状态，写入 etcd
		r.mu.Lock()
		defer r.mu.Unlock()

		// Update 表示最新期望状态。即使请求结果未知，后续重新注册也不应回退到旧值。
		r.entry = entry
		leaseID := r.leaseID
		if leaseID == 0 {
			// 边界情况：状态刚切换到 Retrying，但我们在切换前读取了状态
			// 此时已更新内存，等待重新注册同步
			return ErrRetrying
		}

		ctx, cancel := context.WithTimeout(r.ctx, defaultEtcdRequestTimeout)
		defer cancel()
		_, err := r.cli.Put(ctx, r.key, entry.RegisterValue(), clientv3.WithLease(leaseID))
		if err != nil {
			return fmt.Errorf("naming: fail put: %w", err)
		}
		return nil

	default:
		return ErrRegistrationStopped
	}
}

// Stop 主动停止注册，语义见 Registration.Stop：只发信号不等待，需要确认请等 Done()。
func (r *etcdRegistration[E]) Stop() error {
	r.cancel()
	return nil
}

// Done 返回注册结束时关闭的 channel，语义见 Registration.Done。
func (r *etcdRegistration[E]) Done() <-chan struct{} {
	return r.doneCh
}

// Err 返回最近一次失败的原因，语义见 Registration.Err。
func (r *etcdRegistration[E]) Err() error {
	r.errMu.RLock()
	defer r.errMu.RUnlock()
	return r.latestErr
}

func (r *etcdRegistration[E]) setLatestErr(err error) {
	r.errMu.Lock()
	r.latestErr = err
	r.errMu.Unlock()
}
