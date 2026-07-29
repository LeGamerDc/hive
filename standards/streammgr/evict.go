package streammgr

import (
	"time"

	"github.com/legamerdc/hive/algo/container/concurrenthashmap"
	"github.com/legamerdc/hive/logger"

	"go.uber.org/zap"
)

// touch refreshes the evictor timestamp for the given (ns, objectKey).
func (m *Manager) touch(ns, objectKey string) {
	m.evictor.Add(string(streamKey(ns, objectKey)))
}

// startEvictScheduler starts the background eviction goroutine.
func (m *Manager) startEvictScheduler() {
	m.evictorDone = make(chan struct{})
	go func() {
		defer close(m.evictorDone)

		ticker := time.NewTicker(m.opts.evictInterval)
		defer ticker.Stop()

		for {
			select {
			case <-m.ctx.Done():
				return
			case <-ticker.C:
				m.runEviction()
			}
		}
	}()
}

// runEviction executes one eviction cycle using LoadAndDeleteIf for
// atomic close + delete within the bucket lock.
func (m *Manager) runEviction() {
	candidates := m.evictor.Eviction()
	if len(candidates) == 0 {
		return
	}

	evicted := 0
	for _, key := range candidates {
		_, deleted := m.streams.LoadAndDeleteIf(
			concurrenthashmap.StrKey(key),
			func(ms *managedStream) bool {
				return ms.close()
			},
		)
		if !deleted {
			m.evictor.Remove(key)
			continue
		}
		m.evictor.Remove(key)
		recordStreamRemove(extractNsFromKey(key))
		recordEvict(extractNsFromKey(key))
		evicted++
	}

	if evicted > 0 {
		logger.Info("streammgr eviction",
			zap.Int("candidates", len(candidates)),
			zap.Int("evicted", evicted))
	}
}

// extractNsFromKey extracts the ns portion from a combined "ns:objectKey" key.
// Returns the full key if no colon is found.
func extractNsFromKey(key string) string {
	for i := 0; i < len(key); i++ {
		if key[i] == ':' {
			return key[:i]
		}
	}
	return key
}
