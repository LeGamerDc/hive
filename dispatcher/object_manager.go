package dispatcher

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/legamerdc/hive/algo/utils/panicwrap"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/hashring"
	"github.com/legamerdc/hive/internal/metrics"
	"github.com/legamerdc/hive/internal/ticker"
	"github.com/legamerdc/hive/logger"
	"github.com/legamerdc/hive/provider"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// formatHolder 将节点信息编码为分布式锁的 holder 值。
// 格式："{registerKey}_{createTimestamp}"
// createTimestamp 是节点的创建时间戳，在节点运行期间保持不变，因此同一节点实例
// 始终生成相同的 holder 值——这一特性保证了可重入锁和幂等 Release 的正确性。
func formatHolder(me provider.NodeEntryI) string {
	return fmt.Sprintf("%s_%d", me.RegisterKey(), me.CreateTimestamp())
}

// parseHolder 解析 formatHolder 生成的 holder 值，提取 registerKey 和 createTimestamp。
// 使用最后一个下划线作为分隔符，以正确处理 registerKey 中包含下划线的情况。
func parseHolder(holder string) (registerKey string, ts int64) {
	lastIdx := strings.LastIndex(holder, "_")
	if lastIdx == -1 {
		return holder, 0
	}
	registerKey = holder[:lastIdx]
	ts, _ = strconv.ParseInt(holder[lastIdx+1:], 10, 64)
	return
}

const (
	// Default hold flag durations
	defaultHoldFlagExpire = 8 * time.Hour

	// holdFlagRefreshDivisor derives the refresh interval from the lock TTL:
	// refresh = HoldFlagExpire / holdFlagRefreshDivisor (4 → refresh at 1/4 TTL,
	// leaving margin for jitter or a missed cycle).
	holdFlagRefreshDivisor = 4

	// Sudden death protection window (seconds)
	suddenDeathWindow = 15
)

// ObjectManagerI defines the interface for object lifecycle management
type ObjectManagerI interface {
	// IsMe checks if the routeKey should be routed to this node
	IsMe(routeKey string) bool

	// WhereIs checks where the routeKey should be routed to
	WhereIs(routeKey string) string

	// Occupy acquires ownership of an object
	// Returns the created object or an error
	Occupy(key core.ObjectKey) (core.ObjectI, error)

	// Refresh refreshes the distributed lock for an object
	Refresh(ns, objectKey string)

	// Destroy releases the distributed lock for an object
	Destroy(ns, objectKey string)

	// WaitClose waits for the ObjectManager to close
	WaitClose()
}

// ObjectManager manages object lifecycle with distributed lock support
type ObjectManager struct {
	ctx    context.Context
	config *Options

	// Hashring for routing
	hr   *hashring.Hashring
	hash atomic.Value // hashring.HashringI

	// External dependencies
	lock       provider.DistributedLockI
	me         provider.NodeEntryI
	objectInit core.ObjectInitI

	// Control
	closeWait chan struct{}
}

// NewObjectManager creates a new stateful ObjectManager
func NewObjectManager(
	ctx context.Context,
	hr *hashring.Hashring,
	lock provider.DistributedLockI,
	objectInit core.ObjectInitI,
	me provider.NodeEntryI,
	config *Options,
) (*ObjectManager, error) {
	om := &ObjectManager{
		ctx:        ctx,
		config:     config,
		hr:         hr,
		lock:       lock,
		me:         me,
		objectInit: objectInit,
		closeWait:  make(chan struct{}),
	}

	return om, nil
}

// NewStatelessObjectManager creates a stateless ObjectManager (no distributed lock)
func NewStatelessObjectManager(
	ctx context.Context,
	objectInit core.ObjectInitI,
	config *Options,
) (*ObjectManager, error) {
	om := &ObjectManager{
		ctx:        ctx,
		config:     config,
		objectInit: objectInit,
		closeWait:  make(chan struct{}),
	}

	return om, nil
}

// Start starts the ObjectManager's event loop (for stateful mode)
func (om *ObjectManager) Start(wm provider.WorkerManagerI) {
	if om.hr == nil {
		om.startStateless(wm)
		return
	}

	// Get initial ring
	updateChan := om.hr.GetUpdateRing()

	// Start refresh ticker if lock is configured
	var refreshCh <-chan int
	if om.lock != nil {
		refreshCh = om.startRefreshTicker(wm.Shards())
	}

	for {
		select {
		case <-om.ctx.Done():
			// Create fake ring to prevent new object creation
			if i := om.hash.Load(); i != nil {
				fake := hashring.NewFakeRing(i.(hashring.HashringI).GetMyHost())
				om.hash.Store(fake)
			}
			wm.Stop()
			close(om.closeWait)
			return

		case hash, ok := <-updateChan:
			if !ok {
				continue
			}
			om.hash.Store(hash)
			// Kick objects that don't belong to this node
			wm.CheckAndKickObjects(func(key core.ObjectKey) bool {
				return om.IsMe(key.RouteKey)
			})

		case shard := <-refreshCh:
			// Dispatch refresh to all objects in this shard
			_ = panicwrap.Do2(om.dispatchRefresh, wm, shard)
		}
	}
}

// startRefreshTicker starts a ticker to periodically trigger refresh
// Returns a channel that receives shard indices to refresh.
// The refresh interval is derived from the lock TTL (HoldFlagExpire) so it is
// always safely within the TTL and cannot be independently misconfigured.
func (om *ObjectManager) startRefreshTicker(shards int) <-chan int {
	expire := om.config.HoldFlagExpire
	if expire == 0 {
		expire = defaultHoldFlagExpire
	}
	refreshDuration := expire / holdFlagRefreshDivisor

	t := ticker.New(refreshDuration, shards)
	go t.Start(om.ctx)
	return t.C()
}

// dispatchRefresh dispatches refresh tasks to objects in a shard
func (om *ObjectManager) dispatchRefresh(wm provider.WorkerManagerI, shard int) {
	wm.IterateShard(shard, func(_ core.ObjectKey, dispatch func(core.Task) error) bool {
		// Use injected dispatch to queue refresh task (avoid deadlock)
		_ = dispatch(func(wrapObj core.WrapObject, err error) {
			if err != nil {
				return
			}
			// Cast to ManagedObject and call Refresh
			if mo, ok := wrapObj.(*ManagedObject); ok {
				mo.SetActivity(core.ActivityRefresh, nil, 0)
				defer mo.ClearActivity()
				mo.Refresh()
			}
		})
		return false
	})
}

// startStateless runs the stateless mode event loop
func (om *ObjectManager) startStateless(wm provider.WorkerManagerI) {
	<-om.ctx.Done()
	wm.Stop()
	close(om.closeWait)
}

// IsMe checks if the routeKey should be routed to this node
func (om *ObjectManager) IsMe(routeKey string) bool {
	i := om.hash.Load()
	if i != nil {
		hash := i.(hashring.HashringI)
		return hash.GetHostByKey(routeKey) == hash.GetMyHost().RegisterKey()
	}
	// In stateless mode, always return true
	return om.hr == nil
}

func (om *ObjectManager) WhereIs(routeKey string) string {
	if i := om.hash.Load(); i != nil {
		hash := i.(hashring.HashringI)
		return hash.GetHostByKey(routeKey)
	}
	return ""
}

// loadHashring loads the current hashring
func (om *ObjectManager) loadHashring() (hashring.HashringI, bool) {
	i := om.hash.Load()
	if i != nil {
		return i.(hashring.HashringI), true
	}
	return nil, false
}

// checkHostDown checks if a host is down based on hashring and timestamp
func checkHostDown(hr hashring.HashringI, registerKey string, ts int64) bool {
	return !hr.HostExist(registerKey, ts) && (time.Now().Unix()-ts) > suddenDeathWindow
}

// Occupy acquires ownership of an object
func (om *ObjectManager) Occupy(key core.ObjectKey) (core.ObjectI, error) {
	if om.objectInit == nil {
		return nil, status.Error(codes.FailedPrecondition, "ObjectInit is required")
	}

	startTime := time.Now()

	// Stateless mode: directly create object
	if om.lock == nil {
		obj, err := om.initObject(key.Namespace, key.ObjectKey)
		if err != nil {
			logger.Error("occupy init object failed (stateless)", zap.String("key", key.String()), zap.Error(err))
			metrics.RecordOccupyError(key.Namespace, metrics.ResultErrorInitFail)
			return nil, err
		}
		metrics.RecordOccupy(key.Namespace, metrics.ResultSuccess, time.Since(startTime).Seconds())
		return obj, nil
	}

	// Stateful mode: check routing and acquire lock
	hr, ok := om.loadHashring()
	if !ok {
		logger.Warn("occupy failed: hashring not ready", zap.String("key", key.String()))
		metrics.RecordOccupyError(key.Namespace, metrics.ResultErrorRetry)
		return nil, core.ErrRetry
	}

	me := hr.GetMyHost()
	if hr.GetHostByKey(key.RouteKey) != me.RegisterKey() || me.IsMigrating() {
		logger.Warn("occupy failed: wrong node",
			zap.String("key", key.String()),
			zap.String("expected", hr.GetHostByKey(key.RouteKey)),
			zap.String("me", me.RegisterKey()),
			zap.Bool("migrating", me.IsMigrating()),
		)
		metrics.RecordOccupyError(key.Namespace, metrics.ResultErrorWrongNode)
		return nil, core.ErrWrongNode
	}

	// Get current lock holder (raw value, format: "{registerKey}_{createTimestamp}")
	rawHolder, err := om.lock.GetHolder(key.Namespace, key.ObjectKey)
	if err != nil {
		logger.Error("occupy failed: get lock holder error", zap.String("key", key.String()), zap.Error(err))
		metrics.RecordOccupyError(key.Namespace, metrics.ResultErrorRetry)
		return nil, core.ErrRetry
	}

	// Parse raw holder to extract the node's registerKey and createTimestamp
	holderRegKey, holderTs := parseHolder(rawHolder)

	expire := om.config.HoldFlagExpire
	if expire == 0 {
		expire = defaultHoldFlagExpire
	}
	myHolder := formatHolder(me)

	// Conditions: empty lock, we hold it, or holder is down (not sudden death)
	if rawHolder == "" || holderRegKey == me.RegisterKey() ||
		(checkHostDown(hr, holderRegKey, holderTs) && !hr.IsSuddenDeath(holderRegKey)) {
		if holderRegKey == me.RegisterKey() {
			logger.Warn("occupy: self-repair (lock held by self, likely previous crash)",
				zap.String("key", key.String()),
				zap.String("holder", rawHolder),
			)
		}

		pass, acquireErr := om.lock.Acquire(key.Namespace, key.ObjectKey, rawHolder, myHolder, expire)
		if acquireErr != nil {
			logger.Error("occupy failed: acquire lock error", zap.String("key", key.String()), zap.Error(acquireErr))
			metrics.RecordOccupyError(key.Namespace, metrics.ResultErrorRetry)
			return nil, core.ErrRetry
		}
		if pass {
			obj, initErr := om.initObject(key.Namespace, key.ObjectKey)
			if initErr != nil {
				logger.Error("occupy init object failed (stateful)",
					zap.String("key", key.String()), zap.Error(initErr))
				if _, e3 := om.lock.Release(key.Namespace, key.ObjectKey, myHolder); e3 != nil {
					logger.Error("occupy rollback: release lock error", zap.String("key", key.String()), zap.Error(e3))
				}
				metrics.RecordOccupyError(key.Namespace, metrics.ResultErrorInitFail)
				return nil, initErr
			}
			metrics.RecordOccupy(key.Namespace, metrics.ResultSuccess, time.Since(startTime).Seconds())
			return obj, nil
		}
		// pass=false: CAS lost the race, fall through to ErrWrongFlag
	}

	logger.Warn("occupy failed: lock held by another node",
		zap.String("key", key.String()),
		zap.String("holder", holderRegKey),
		zap.Int64("holderTs", holderTs),
	)
	metrics.RecordOccupyError(key.Namespace, metrics.ResultErrorWrongFlag)
	return nil, core.ErrWrongFlag
}

// initObject creates a new object with panic recovery
func (om *ObjectManager) initObject(
	ns, objectKey string,
) (obj core.ObjectI, err error) {
	err = panicwrap.DoE(func() error {
		var initErr error
		obj, initErr = om.objectInit.InitObject(ns, objectKey)
		return initErr
	})
	if obj == nil && err == nil {
		err = status.Error(codes.FailedPrecondition, "InitObject returned nil object without error")
	}
	return obj, err
}

// Refresh renews the distributed lock for an object.
// Passes our stable holder so the renew is a CAS on ownership: pass=false means
// we no longer hold it (stolen, or the key expired / is absent).
func (om *ObjectManager) Refresh(ns, objectKey string) {
	if om.lock != nil && om.me != nil {
		expire := om.config.HoldFlagExpire
		if expire == 0 {
			expire = defaultHoldFlagExpire
		}
		pass, err := om.lock.Refresh(ns, objectKey, formatHolder(om.me), expire)
		if err != nil {
			metrics.RecordRefreshError(ns)
			return
		}
		if !pass {
			logger.Warn("refresh: lock not owned by us (possibly stolen)",
				zap.String("ns", ns), zap.String("objectKey", objectKey))
			metrics.RecordRefreshError(ns)
		}
	}
}

// Destroy releases the distributed lock for an object
func (om *ObjectManager) Destroy(ns, objectKey string) {
	startTime := time.Now()
	if om.lock != nil && om.me != nil {
		// Use the same stable holder value as used during Acquire
		pass, err := om.lock.Release(ns, objectKey, formatHolder(om.me))
		if err != nil || !pass {
			logger.Error("destroy failed: release lock error",
				zap.String("key", objectKey),
				zap.Bool("pass", pass),
				zap.Error(err),
			)
			metrics.RecordDestroyError(ns)
		}
	}
	metrics.RecordDestroy(ns, time.Since(startTime).Seconds())
}

// WaitClose waits for the ObjectManager to close
func (om *ObjectManager) WaitClose() {
	<-om.closeWait
}
