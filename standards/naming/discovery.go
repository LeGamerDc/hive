package naming

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/legamerdc/hive/algo/job/last"
	"github.com/legamerdc/hive/logger"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

// ============================================================================
// Discovery Errors
// ============================================================================

var (
	// ErrAlreadyWatching Watch 只能调用一次
	ErrAlreadyWatching = errors.New("naming: already watching")
	// ErrDiscoveryStopped Discovery 已停止
	ErrDiscoveryStopped = errors.New("naming: discovery stopped")
)

// ============================================================================
// Discovery Types
// ============================================================================

// UpdateType 表示更新类型
type UpdateType string

const (
	UpdateTypePut    UpdateType = "PUT"
	UpdateTypeDelete UpdateType = "DELETE"
)

// Update 表示一个更新事件
type Update struct {
	Type  UpdateType
	Key   string
	Entry Entry // Delete 时为 nil
}

// DiscoveryI 服务发现接口。
//
// 一个实例是一次性的：Watch 只能调用一次，典型调用顺序为
// Watch() -> 消费 update channel -> channel 关闭后读 Err()。
// 所有方法都可以并发调用。
type DiscoveryI[E Entry] interface {
	// Watch 开始监听服务变化，同步返回当前快照 entries，随后每次变化从 update 收到
	// 一份**全量**列表（不是增量事件），因此使用方每次整体替换本地视图即可。
	//
	// 只能调用一次，重复调用返回 ErrAlreadyWatching；需要多处独立监听时用 Copy()。
	// 首次拉取失败时直接返回错误，且本实例仍可再次 Watch。
	//
	// update channel 有 8 缓冲，慢消费者的中间快照会被合并；只要 watch 仍在运行，
	// 恢复消费后就能收到最新全量快照，不需要等待下一次变更。channel 关闭表示 watch 已永久结束
	// （ctx 取消 / Stop() / 超过 MaxAttempts），此时读 Err() 得到原因。
	//
	// 传入的 ctx 控制整个 watch 生命周期，不要传请求级的短 ctx。
	Watch(ctx context.Context) (entries []E, update <-chan []E, err error)

	// Stop 主动停止 Watch，效果等同于取消传给 Watch 的 ctx。
	// 必须在 Watch() 之后调用，之前调用是 no-op。可重复调用。
	Stop()

	// Err 返回最近一次失败的原因（通常是重连时 Get 失败），没有失败时为 nil。
	//
	// 注意它不是「结束原因」：主动 Stop() 或 ctx 取消都会把它清成 nil。
	// 判断结束原因的正确姿势是等 update channel 关闭后再读它。
	Err() error

	// Copy 创建一个新的 DiscoveryI 实例：共享 client、前缀、Unmarshaller 与 Option，
	// 但 watch 状态、cancel 与错误都是全新的。用于在多处独立监听同一前缀。
	Copy() DiscoveryI[E]
}

// Unmarshaller 把 etcd 的 key/value 还原成 E。
//
// 它在 watch goroutine 中被调用，应当快速返回且并发安全。
// 返回 nil（或类型零值中可判空的形式，如 nil 指针）表示丢弃这一条，
// 适合处理反序列化失败或不认识的数据。
type Unmarshaller[E Entry] func(k, v string) E

// ============================================================================
// Discovery Options
// ============================================================================

// DiscoveryRetryPolicy 是 watch 断开后的重连策略。
//
// 计数规则：watch 断开本身不算失败，只有重连时的 Get 失败才累加 attempt；
// Get 一旦成功计数就重新开始。因此长期运行中偶发的断开不会逐渐耗尽 MaxAttempts。
type DiscoveryRetryPolicy struct {
	// Backoff 返回第 attempt 次重试前的等待时间，attempt 从 1 开始。
	// 每次重连都会先等待再 Get，因此 Backoff(1) 决定了最快多久能恢复。
	Backoff func(attempt int) time.Duration

	// MaxAttempts 最大重试次数，0 表示无限重试（默认）。
	// 超过后 watch 永久结束、update channel 关闭。
	MaxAttempts int
}

// DefaultDiscoveryBackoff 默认退避策略：指数退避，封顶 10 秒。
// attempt <= 1 时返回 1 秒。
func DefaultDiscoveryBackoff(attempt int) time.Duration {
	if attempt <= 1 {
		return time.Second
	}
	// 在指数计算前封顶，避免持续重试导致 time.Duration 溢出。
	if attempt >= 5 {
		return 10 * time.Second
	}
	return time.Second * time.Duration(1<<uint(attempt-1))
}

// DiscoveryOptions Discovery 配置选项
type DiscoveryOptions struct {
	RetryPolicy DiscoveryRetryPolicy
}

// DiscoveryOption Discovery 配置函数
type DiscoveryOption func(*DiscoveryOptions)

// WithDiscoveryRetry 设置 watch 断开后的重连策略。
//
// 不设置时使用默认值：DefaultDiscoveryBackoff + 无限重试——服务发现长时间断开的代价
// 通常比恢复慢一点更大。设置 MaxAttempts 意味着接受「彻底放弃并关闭 update channel」。
func WithDiscoveryRetry(policy DiscoveryRetryPolicy) DiscoveryOption {
	return func(o *DiscoveryOptions) {
		o.RetryPolicy = policy
	}
}

func defaultDiscoveryOptions() *DiscoveryOptions {
	return &DiscoveryOptions{
		RetryPolicy: DiscoveryRetryPolicy{
			Backoff:     DefaultDiscoveryBackoff,
			MaxAttempts: 0, // 无限重试
		},
	}
}

// ============================================================================
// Discovery Implementation
// ============================================================================

// EtcdDiscovery etcd 服务发现实现
//
// 使用约定:
//   - EtcdDiscovery 是一次性使用的，Watch 只能调用一次
//   - 调用顺序：Watch() -> 处理 updates channel -> channel 关闭后调用 Err() 获取错误
//   - Stop() 用于主动停止 Watch，必须在 Watch() 之后调用
//   - 如需多次 Watch，使用 Copy() 创建新实例
type EtcdDiscovery[E Entry] struct {
	cli          *clientv3.Client
	watchPrefix  string
	unmarshaller Unmarshaller[E]
	opts         *DiscoveryOptions

	watching  atomic.Bool
	cancel    context.CancelFunc
	errMu     sync.RWMutex
	latestErr error
}

// NewEtcdDiscovery 创建一个新的 etcd 服务发现实例。此时不产生任何 etcd 请求，
// 真正的拉取与监听发生在 Watch。
//
// unmarshaller 负责把 etcd 的 (key, value) 还原成 E，返回 nil 表示丢弃该条目。
// 不传 opts 时使用默认重试策略（指数退避、无限重试）。
//
// ⚠️ watchPrefix 约束：不同服务的前缀**不能互为前缀**（例如 "/svc/a/" 与 "/svc/ab/"）。
// etcd 按前缀匹配，互为前缀会让一个服务发现到另一个服务的节点。
// 建议统一以分隔符结尾，如 "/services/my-service/"。
func NewEtcdDiscovery[E Entry](cli *clientv3.Client, watchPrefix string,
	unmarshaller Unmarshaller[E], opts ...DiscoveryOption,
) DiscoveryI[E] {
	options := defaultDiscoveryOptions()
	for _, opt := range opts {
		opt(options)
	}

	return &EtcdDiscovery[E]{
		cli:          cli,
		watchPrefix:  watchPrefix,
		unmarshaller: unmarshaller,
		opts:         options,
	}
}

// Watch 开始监听服务变化，语义见 DiscoveryI.Watch。
func (d *EtcdDiscovery[E]) Watch(ctx context.Context) ([]E, <-chan []E, error) {
	// 检查是否已经在 watching
	if !d.watching.CompareAndSwap(false, true) {
		return nil, nil, ErrAlreadyWatching
	}

	// 创建可取消的 context
	watchCtx, cancel := context.WithCancel(ctx)
	d.cancel = cancel

	// 获取初始数据
	entries, revision, err := d.getInitialEntries(watchCtx)
	if err != nil {
		cancel()
		d.watching.Store(false)
		return nil, nil, fmt.Errorf("naming: failed to get initial entries: %w", err)
	}

	// 创建更新 channel
	updateCh := make(chan []E, 8)

	// 构建初始 entryMap
	entryMap := make(map[string]E)
	for _, e := range entries {
		entryMap[e.RegisterKey()] = e
	}

	// 启动 watch goroutine
	go d.watchLoop(watchCtx, entryMap, revision, updateCh)

	logger.Info("discovery found", zap.String("prefix", d.watchPrefix), zap.Int("count", len(entries)))

	// Metrics: watch started
	discoveryWatchTotal.WithLabelValues(d.watchPrefix).Inc()
	discoveryActiveWatches.Inc()

	return entries, updateCh, nil
}

// getInitialEntries 获取初始数据
func (d *EtcdDiscovery[E]) getInitialEntries(ctx context.Context) ([]E, int64, error) {
	requestCtx, cancel := context.WithTimeout(ctx, defaultEtcdRequestTimeout)
	defer cancel()

	resp, err := d.cli.Get(requestCtx, d.watchPrefix, clientv3.WithPrefix())
	if err != nil {
		return nil, 0, err
	}

	entries := make([]E, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		entry := d.unmarshaller(string(kv.Key), string(kv.Value))
		if !isNil(entry) {
			entries = append(entries, entry)
		}
	}

	return entries, resp.Header.Revision, nil
}

// watchLoop watch 循环，处理重连
// entryMap 是当前所有 Entry 的状态，会在此函数中被修改
func (d *EtcdDiscovery[E]) watchLoop(ctx context.Context, entryMap map[string]E,
	startRevision int64, updateCh chan<- []E,
) {
	defer discoveryActiveWatches.Dec()

	// 普通事件与重连快照共用同一个 Last，保持投递顺序并保留最终状态。
	var sendLast last.Last
	sendCtx, stopSend := context.WithCancel(ctx)
	sendUpdate := func(entries []E) {
		sendLast.Do(func() {
			select {
			case updateCh <- entries:
			case <-sendCtx.Done():
			}
		})
	}
	defer func() {
		// 重试耗尽时 ctx 可能仍有效，也必须释放正在等待消费者的发送任务。
		stopSend()
		done := make(chan struct{})
		sendLast.Do(func() {
			close(updateCh)
			close(done)
		})
		<-done // 等所有发送结束后关闭 channel，避免 send/close 竞态。
	}()

	revision := startRevision

Loop:
	for {
		// 开始 watch
		watchCh := d.cli.Watch(ctx, d.watchPrefix,
			clientv3.WithPrefix(),
			clientv3.WithRev(revision+1),
		)
		logger.Info("watch start", zap.String("watch_prefix", d.watchPrefix), zap.Int64("revision", revision+1))

		// 处理 watch 事件
		d.processWatchEvents(ctx, watchCh, entryMap, sendUpdate)

		if ctx.Err() != nil {
			// ctx 已取消，正常退出
			d.markWatchStopped(DiscoveryStopReasonContextCancelled)
			return
		}

		attempt := 1
		for d.opts.RetryPolicy.MaxAttempts == 0 || attempt <= d.opts.RetryPolicy.MaxAttempts {
			backoff := d.opts.RetryPolicy.Backoff(attempt)
			select {
			case <-ctx.Done():
				d.markWatchStopped(DiscoveryStopReasonContextCancelled)
				return
			case <-time.After(backoff):
				// 继续重试
			}

			discoveryWatchRetryTotal.WithLabelValues(d.watchPrefix).Inc()

			entries, newRev, err := d.getInitialEntries(ctx)
			logger.Info("watch retry", zap.String("watch_prefix", d.watchPrefix), zap.Error(err))
			if err != nil {
				if ctx.Err() != nil {
					d.markWatchStopped(DiscoveryStopReasonContextCancelled)
					return
				}
				d.setLatestErr(err)
				attempt++
				continue
			}

			// get successful，发送全量更新
			revision = newRev
			entryMap = makeEntryMap(entries)
			d.setLatestErr(nil)

			// 重连成功后发送一次全量更新，确保用户数据一致性
			sendUpdate(makeEntryList(entryMap))

			continue Loop
		}
		// max attempts exceeded
		d.markWatchStopped(DiscoveryStopReasonMaxRetries)
		return
	}
}

// processWatchEvents 处理 watch 事件
// ctx 取消时 watchCh 会关闭，因此不需要额外监听 ctx.Done()
func (d *EtcdDiscovery[E]) processWatchEvents(ctx context.Context, watchCh clientv3.WatchChan,
	entryMap map[string]E, sendUpdate func([]E),
) {
	d.setLatestErr(nil)
	for resp := range watchCh {
		if err := resp.Err(); err != nil {
			if ctx.Err() == nil {
				d.setLatestErr(err)
			}
			continue
		}
		var putCount, deleteCount int
		for _, ev := range resp.Events {
			switch ev.Type {
			case clientv3.EventTypePut:
				entry := d.unmarshaller(string(ev.Kv.Key), string(ev.Kv.Value))
				if isNil(entry) {
					// unmarshaller 返回 nil，忽略此事件
					continue
				}
				entryMap[string(ev.Kv.Key)] = entry
				putCount++
				discoveryEntriesUpdatedTotal.WithLabelValues(d.watchPrefix, string(UpdateTypePut)).Inc()
			case clientv3.EventTypeDelete:
				delete(entryMap, string(ev.Kv.Key))
				deleteCount++
				discoveryEntriesUpdatedTotal.WithLabelValues(d.watchPrefix, string(UpdateTypeDelete)).Inc()
			default:
				continue
			}
		}
		logger.Info("discovery found", zap.String("prefix", d.watchPrefix), zap.Int("put", putCount),
			zap.Int("delete", deleteCount), zap.Int("count", len(entryMap)))
		if putCount+deleteCount > 0 {
			// 在 watch goroutine 内复制快照，异步发送任务不访问可变的 entryMap。
			sendUpdate(makeEntryList(entryMap))
		}
	}
	logger.Info("watch stop", zap.String("watch_prefix", d.watchPrefix),
		zap.Error(d.Err()))
}

func makeEntryMap[E Entry](entries []E) map[string]E {
	entryMap := make(map[string]E, len(entries))
	for _, e := range entries {
		entryMap[e.RegisterKey()] = e
	}
	return entryMap
}

// makeEntryList 将 entryMap 转换为 Entry 列表
func makeEntryList[E Entry](entryMap map[string]E) []E {
	entries := make([]E, 0, len(entryMap))
	for _, e := range entryMap {
		entries = append(entries, e)
	}
	return entries
}

// Stop 停止 Watch，必须在 Watch 之后调用，语义见 DiscoveryI.Stop。
func (d *EtcdDiscovery[E]) Stop() {
	if d.cancel != nil {
		d.cancel()
	}
}

// Err 返回最近一次失败的原因，语义见 DiscoveryI.Err。
func (d *EtcdDiscovery[E]) Err() error {
	d.errMu.RLock()
	defer d.errMu.RUnlock()
	return d.latestErr
}

func (d *EtcdDiscovery[E]) setLatestErr(err error) {
	d.errMu.Lock()
	d.latestErr = err
	d.errMu.Unlock()
}

// markWatchStopped 记录 watch 循环退出的原因。
func (d *EtcdDiscovery[E]) markWatchStopped(reason DiscoveryStopReason) {
	discoveryWatchStoppedTotal.WithLabelValues(d.watchPrefix, string(reason)).Inc()
}

// Copy 创建一个共享配置、状态独立的新实例，语义见 DiscoveryI.Copy。
func (d *EtcdDiscovery[E]) Copy() DiscoveryI[E] {
	return &EtcdDiscovery[E]{
		cli:          d.cli,
		watchPrefix:  d.watchPrefix,
		unmarshaller: d.unmarshaller,
		opts:         d.opts,
	}
}

func isNil(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Func, reflect.Map, reflect.UnsafePointer:
		return rv.IsNil()
	default:
		return false
	}
}
