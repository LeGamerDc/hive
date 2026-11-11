package worker3

import (
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/internal/fifo"
)

// Kill 接手被业务拖住的 worker，或登记 kill 由 worker 自行处理。
// 它不等任务或 bypass；Destroy(ForceKill) 本身仍可能阻塞。
// 调用方必须保证被接手的回调在 Kill 期间冻结，业务数据的并发安全由业务负责。
func (m *Manager) Kill(key core.ObjectKey) {
	k := keyOf(key)
	w, ok := m.workers.Get(k)
	var q fifo.Queue[entry]
	var taken bool
	if ok {
		q, taken = w.requestKill()
	}
	m.failures.endBackoff(k)
	if taken {
		w.finishKill(q)
	}
}

// 两条 Kill 路径共用；不取 Destroy 令牌，不 Wait bypass，不等错误回调。
func (w *worker) finishKill(q fifo.Queue[entry]) {
	if q.Len() > 0 {
		go failEntries(w.key, q, core.ErrObjectMoved)
	}
	if w.cancel != nil {
		w.cancel()
	}
	w.bypass.End()
	w.destroy(core.ForceKill)
	w.finish()
	w.manager.remove(w)
}
