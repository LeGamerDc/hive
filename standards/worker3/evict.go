package worker3

import (
	"container/heap"
	"slices"
	"time"
)

type candidate struct {
	w     *worker
	since time.Time
}

// 最大堆：只留下 EvictBatch 个最老候选，避免按全部对象数量分配候选表。
type candidates []candidate

func (h candidates) Len() int           { return len(h) }
func (h candidates) Less(i, j int) bool { return h[i].since.After(h[j].since) }
func (h candidates) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *candidates) Push(v any)        { *h = append(*h, v.(candidate)) }
func (h *candidates) Pop() any {
	old := *h
	n := len(old) - 1
	v := old[n]
	old[n] = candidate{}
	*h = old[:n]
	return v
}

func (m *Manager) evictOnce(now time.Time) { (&scanner{m: m}).evict(now) }
func (s *scanner) evict(now time.Time) {
	m := s.m
	h := make(candidates, 0, m.config.EvictBatch)
	for shard := range m.Shards() {
		for _, w := range s.shard(shard) {
			if since, ok := w.evictionCandidate(now); ok {
				c := candidate{w, since}
				if len(h) < m.config.EvictBatch {
					heap.Push(&h, c)
				} else if since.Before(h[0].since) {
					h[0] = c
					heap.Fix(&h, 0)
				}
			}
		}
	}
	slices.SortFunc(h, func(a, b candidate) int { return a.since.Compare(b.since) })
	excess := int64(0)
	if m.config.EvictMaxObjects > 0 {
		excess = max(m.live.Load()-int64(m.config.EvictMaxObjects), 0)
	}
	for _, c := range h {
		tooIdle := m.config.EvictMaxIdleTime > 0 && now.Sub(c.since) >= m.config.EvictMaxIdleTime
		if excess <= 0 && !tooIdle {
			break
		}
		m.boundary("evict_selected", c.w)
		if c.w.evict() {
			m.metrics.evicted.Inc()
			excess--
		}
	}
}
