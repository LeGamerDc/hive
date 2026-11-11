package worker3

import (
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/prometheus/client_golang/prometheus"
)

type failure struct {
	count int
	until time.Time
	err   error
	route string
}
type failureTable struct {
	mu      sync.Mutex
	size    atomic.Int32
	records map[workerKey]failure
	high    int
	closed  bool // 停机后为真：表已清空，不再接受写入
	clock   func() time.Time
	window  time.Duration
	gauge   prometheus.Gauge
}

// lookup 的时钟采样与字段复制必须同在表锁内，包括 admit 的权威查询。
func (f *failureTable) lookup(key workerKey) (int, error) {
	if f.size.Load() == 0 {
		return 0, nil
	}
	f.mu.Lock()
	now := f.clock()
	rec, ok := f.records[key]
	f.mu.Unlock()
	if !ok {
		return 0, nil
	}
	if now.Before(rec.until) {
		return 0, rec.err
	}
	if now.Before(rec.until.Add(f.window)) {
		return rec.count, nil
	}
	return 0, nil
}

// record 写入一条失败记录并报告是否写入；停机之后不再写入。
func (f *failureTable) record(key workerKey, rec failure, ttl time.Duration) bool {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return false
	}
	if f.records == nil {
		f.records = make(map[workerKey]failure)
	}
	_, existed := f.records[key]
	rec.until = f.clock().Add(max(ttl, 0))
	f.records[key] = rec
	f.high = max(f.high, len(f.records))
	f.size.Store(int32(min(len(f.records), 1<<31-1))) //nolint:gosec // 空表提示在 MaxInt32 饱和，不影响实际记录数。
	f.mu.Unlock()
	if !existed {
		f.gauge.Inc()
	}
	return true
}

// close 丢弃全部记录并拒绝之后的写入。停机扫描之后调用：准入已经关闭，表不会再被读取；
// 共享的 failure_records 指标随之扣回，不把已停机的 manager 的记录留在上面。
func (f *failureTable) close() {
	f.mu.Lock()
	n := len(f.records)
	f.records, f.high, f.closed = nil, 0, true
	f.size.Store(0)
	f.mu.Unlock()
	f.gauge.Sub(float64(n))
}

// changedLocked 统一实现删空即释放；不依赖之后的 sweep。
func (f *failureTable) changedLocked() {
	f.size.Store(int32(min(len(f.records), 1<<31-1))) //nolint:gosec // 空表提示在 MaxInt32 饱和，不影响实际记录数。
	if len(f.records) == 0 {
		f.records = nil
		f.high = 0
	}
}
func (f *failureTable) delete(key workerKey) {
	if f.size.Load() == 0 {
		return
	}
	f.mu.Lock()
	_, existed := f.records[key]
	delete(f.records, key)
	f.changedLocked()
	f.mu.Unlock()
	if existed {
		f.gauge.Dec()
	}
}
func (f *failureTable) endBackoff(key workerKey) {
	if f.size.Load() == 0 {
		return
	}
	f.mu.Lock()
	if rec, ok := f.records[key]; ok {
		now := f.clock()
		if now.Before(rec.until) {
			rec.until = now
			f.records[key] = rec
		}
	}
	f.mu.Unlock()
}
func (f *failureTable) sweep() {
	if f.size.Load() == 0 {
		return
	}
	f.mu.Lock()
	now, before := f.clock(), len(f.records)
	for k, r := range f.records {
		if !now.Before(r.until.Add(f.window)) {
			delete(f.records, k)
		}
	}
	f.changedLocked()
	if len(f.records)*2 < f.high {
		// 拷贝到一张按当前长度新建的表：maps.Clone 会沿用原表的容量，归还不了内存。
		rebuilt := make(map[workerKey]failure, len(f.records))
		maps.Copy(rebuilt, f.records)
		f.records, f.high = rebuilt, len(rebuilt)
	}
	removed := before - len(f.records)
	f.mu.Unlock()
	f.gauge.Sub(float64(removed))
}
func (m *Manager) sweepFailures() { m.failures.sweep() }

// isMe 是调用方回调，必须在表锁之外调用。routeKey 在同 key 生命周期间不变。
// 跨过扫描的 Init 由封口时的 close 标志撤销其记录（设计 §8.3）。
func (m *Manager) migrateFailures(isMe func(core.ObjectKey) bool) {
	f := &m.failures
	if f.size.Load() == 0 {
		return
	}
	f.mu.Lock()
	snapshot := maps.Clone(f.records)
	f.mu.Unlock()
	for k, r := range snapshot {
		if !m.belongs(isMe, core.ObjectKey{Namespace: k.namespace, RouteKey: r.route, ObjectKey: k.object}) {
			f.delete(k)
		}
	}
}
