package worker3

import (
	"context"
	"sync"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/internal/ticker"
	"github.com/legamerdc/hive/logger"
	"go.uber.org/zap"
)

func (m *Manager) loop() {
	ctx, cancel := context.WithCancel(context.Background())
	var timers sync.WaitGroup
	defer func() { cancel(); timers.Wait() }()
	sharded := func(d time.Duration) <-chan int {
		if d <= 0 {
			return nil
		}
		t := ticker.New(d, m.config.HashMax)
		timers.Go(func() { t.Start(ctx) })
		return t.C()
	}
	tickC, probeC := sharded(m.config.TickDuration), sharded(m.config.StuckThreshold)
	var evictC <-chan time.Time
	if m.config.EvictDuration > 0 && (m.config.EvictMaxObjects > 0 || m.config.EvictMaxIdleTime > 0) {
		evict := time.NewTicker(m.config.EvictDuration)
		defer evict.Stop()
		evictC = evict.C
	}
	sweep := time.NewTicker(sweepInterval)
	defer sweep.Stop()
	m.events(tickC, probeC, evictC, sweep.C)
}

// scanner 是扫描用的桶快照缓冲：先在桶读锁内拷贝该桶的 worker 指针，再在桶锁之外逐个处理。
// manager 循环持有一个并反复使用，百万对象的扫描不产生与对象数成正比的垃圾；
// 包内的白盒入口（probeShard / evictOnce）各用各的，不与循环共享。
type scanner struct {
	m   *Manager
	buf []*worker
}

// shard 返回的切片只在下一次调用之前有效。
func (s *scanner) shard(i int) []*worker {
	clear(s.buf) // 不让上一个桶的指针把已结束的 worker 留住
	ws := s.buf[:0]
	s.m.workers.IterateBucket(i, func(_ workerKey, w *worker) bool { ws = append(ws, w); return false })
	s.buf = ws
	return ws
}

// events 单独接受事件源，白盒测试可确定性地投递定时事件。
func (m *Manager) events(tickC, probeC <-chan int, evictC, sweepC <-chan time.Time) {
	var round int64
	scan := &scanner{m: m}
	for {
		name := ""
		select {
		case req := <-m.inbox:
			if req.kind == stopEvent {
				scan.closeAll(nil, core.Shutdown)
				m.failures.close()
				close(req.reply)
				close(m.done)
				m.maybeAllDone()
				if m.hooks.managerEvent != nil {
					m.hooks.managerEvent("stop")
				}
				return
			}
			scan.closeAll(req.isMe, core.Migrating)
			m.migrateFailures(req.isMe)
			close(req.reply)
			name = "migrate"
		case shard := <-tickC:
			if shard == 0 {
				round++
			}
			for _, w := range scan.shard(shard) {
				w.requestTick(round)
			}
			name = "tick"
		case shard := <-probeC:
			scan.probe(shard, m.clock())
			name = "probe"
		case <-evictC:
			scan.evict(m.clock())
			name = "evict"
		case <-sweepC:
			m.sweepFailures()
			name = "sweep"
		}
		if m.hooks.managerEvent != nil {
			m.hooks.managerEvent(name)
		}
	}
}
func (m *Manager) belongs(isMe func(core.ObjectKey) bool, key core.ObjectKey) bool {
	yes := true // predicate panic 不误关对象。
	_ = invoke(key, "is_me", func() error { yes = isMe(key); return nil })
	return yes
}
func (s *scanner) closeAll(isMe func(core.ObjectKey) bool, reason core.CloseReason) {
	m := s.m
	for shard := range m.Shards() {
		for _, w := range s.shard(shard) {
			if isMe == nil || !m.belongs(isMe, w.key) {
				w.requestClose(reason)
			}
		}
	}
}

func (d diagnostic) resolved() diagnostic {
	if d.mo != nil {
		// Activity 是诊断接口，在 mailbox / 桶锁之外读取。
		a := d.mo.Activity()
		if label := a.Kind.String(); label != "" {
			d.kind, d.name, d.arg = label, a.Name, a.Arg
		}
	}
	return d
}
func (d diagnostic) fields() []zap.Field {
	return []zap.Field{zap.String("key", d.key.String()), zap.String("kind", d.kind), zap.String("name", d.name), zap.Int32("arg", d.arg), zap.Duration("elapsed", d.elapsed)}
}
func (m *Manager) probeShard(shard int, now time.Time) { (&scanner{m: m}).probe(shard, now) }
func (s *scanner) probe(shard int, now time.Time) {
	m := s.m
	if m.config.StuckThreshold <= 0 {
		return
	}
	for _, w := range s.shard(shard) {
		if d, warn := w.probe(now); warn {
			d = d.resolved()
			fields := d.fields()
			if d.first {
				m.metrics.stuck.WithLabelValues(d.kind).Inc()
			}
			logger.Warn("worker stuck", fields...)
		}
	}
}

// WaitStop 先等停机扫描，再按进度等待；超时不撤销仍在后台执行的关闭。
func (m *Manager) WaitStop() {
	<-m.done
	check := time.NewTicker(stopCheckInterval)
	defer check.Stop()
	m.waitForObjects(check.C)
}

// 停机扫描已完成。独立的检查源使进度等待可以用确定性的时间序列验证。
func (m *Manager) waitForObjects(check <-chan time.Time) {
	start := m.clock()
	progress, last := start, m.live.Load()
	for {
		select {
		case <-m.allDone:
			return
		case <-check:
			now, n := m.clock(), m.live.Load()
			if n < last {
				progress, last = now, n
			}
			if now.Sub(progress) >= m.config.StopStallTimeout || (m.config.StopWaitMax > 0 && now.Sub(start) >= m.config.StopWaitMax) {
				m.logRemaining()
				return
			}
		}
	}
}
func (m *Manager) logRemaining() {
	logger.Warn("worker stop wait abandoned", zap.Int64("remaining", m.live.Load()))
	const limit = 32
	count := 0
	for shard := range m.Shards() {
		for _, w := range m.shard(shard) {
			logger.Warn("worker still stopping", w.diagnostic().resolved().fields()...)
			count++
			if count == limit {
				return
			}
		}
	}
}
