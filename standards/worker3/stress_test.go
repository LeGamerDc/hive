package worker3

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/stretchr/testify/require"
)

// INV-1..18 的混合压力补充；关键交接仍由各确定性用例承担。
func TestStressReceiptsAndLifetimes(t *testing.T) {
	baseline := runtime.NumGoroutine()
	var mu sync.Mutex
	var objects []*fakeMO
	var attempts atomic.Int64
	var initInFlight sync.Map
	var violations atomic.Int64
	factory := core.ManagedObjectFactoryFunc(func(k core.ObjectKey) core.ManagedObjectI {
		raw, _ := initInFlight.LoadOrStore(k.ObjectKey, &atomic.Int64{})
		in := raw.(*atomic.Int64)
		f := &fakeMO{key: k, allowOverlap: true}
		f.initFn = func() error {
			if in.Add(1) != 1 {
				violations.Add(1)
			}
			defer in.Add(-1)
			if attempts.Add(1)%7 == 0 {
				return core.ErrServerPanic
			}
			return nil
		}
		mu.Lock()
		objects = append(objects, f)
		mu.Unlock()
		return f
	})
	m := testManager(t, factory, func(c *Config) {
		c.HashMax = 8
		c.QueueSize = 32
		c.TickDuration = 5 * time.Millisecond
		c.StuckThreshold = 20 * time.Millisecond
		c.EvictDuration = 5 * time.Millisecond
		c.EvictMaxIdleTime = 10 * time.Millisecond
		c.EvictMaxObjects = 40
		c.InitBackoff = func(_ core.ObjectKey, n int, _ error) time.Duration { return time.Duration(n%2) * time.Millisecond }
	}, testHooks{})
	l := newLedger()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(i+1), 42)) //nolint:gosec // 可复现的测试调度，不用于密码学。
			for {
				select {
				case <-stop:
					return
				default:
				}
				id := rng.IntN(100)
				if id < 60 {
					id %= 4
				}
				k := key(fmt.Sprint(id))
				op := rng.IntN(100)
				switch {
				case op < 60:
					receipt, task := l.task()
					var err error
					switch op % 3 {
					case 0:
						err = m.Dispatch(k, task)
					case 1:
						err = m.TryDispatch(k, task)
					case 2:
						err = m.TryExecute(k, task)
					}
					l.decide(receipt, err)
				case op < 70:
					m.IterateShard(rng.IntN(m.Shards()), func(_ core.ObjectKey, dispatch func(core.Task) error) bool {
						receipt, task := l.task()
						l.decide(receipt, dispatch(task))
						return false
					})
				case op < 80:
					m.Tick(rng.IntN(m.Shards()), int64(rng.IntN(10000)))
				case op < 88:
					m.Kick([]string{k.WorkerKey()}, core.Requested)
				case op < 96:
					m.Kill(k)
				default:
					keep := rng.IntN(2) == 0
					m.CheckAndKickObjects(func(core.ObjectKey) bool { return keep })
				}
			}
		})
	}
	timer := time.NewTimer(2 * time.Second)
	<-timer.C
	close(stop)
	wg.Wait()
	m.Stop()
	m.WaitStop()
	l.audit(t)
	require.Zero(t, m.Count())
	require.Zero(t, m.workers.Len())
	require.Zero(t, violations.Load())
	require.Empty(t, m.destroySem)
	mu.Lock()
	for _, f := range objects {
		require.EqualValues(t, 1, f.initCount.Load())
		if f.initialized.Load() {
			require.EqualValues(t, 1, f.destroyCount.Load())
		} else {
			require.Zero(t, f.destroyCount.Load())
		}
	}
	mu.Unlock()
	eventually(t, func() bool { return runtime.NumGoroutine() <= baseline })
}
func TestConcurrentCallbacksAreSerial(t *testing.T) {
	f := &fakeMO{key: key("serial")}
	m := managerFor(t, f, nil, testHooks{})
	ready(t, m, f.key)
	l := newLedger()
	var wg sync.WaitGroup
	for p := range 8 {
		wg.Go(func() {
			for i := range 100 {
				id, record := l.task()
				task := func(o core.WrapObject, e error) {
					if e == nil {
						defer f.enter()()
					}
					record(o, e)
				}
				switch p % 3 {
				case 0:
					l.decide(id, m.Dispatch(f.key, task))
				case 1:
					l.decide(id, m.TryDispatch(f.key, task))
				case 2:
					m.IterateShard(0, func(_ core.ObjectKey, d func(core.Task) error) bool { l.decide(id, d(task)); return true })
				}
				m.Tick(0, int64(i))
			}
		})
	}
	wg.Wait()
	l.audit(t)
	m.Stop()
	m.WaitStop()
	require.Zero(t, f.overlaps.Load())
}
