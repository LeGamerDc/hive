package keylock

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLockSerializesSameKey(t *testing.T) {
	m := New[string]()

	var inside, maxInside atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer m.Lock("k")()

			cur := inside.Add(1)
			for {
				old := maxInside.Load()
				if cur <= old || maxInside.CompareAndSwap(old, cur) {
					break
				}
			}
			time.Sleep(time.Millisecond)
			inside.Add(-1)
		}()
	}
	wg.Wait()

	require.Equal(t, int32(1), maxInside.Load(), "same key must never run concurrently")
}

func TestLockDifferentKeysRunInParallel(t *testing.T) {
	m := New[int]()

	const n = 4
	var running, maxRunning atomic.Int32
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer m.Lock(i)()

			cur := running.Add(1)
			for {
				old := maxRunning.Load()
				if cur <= old || maxRunning.CompareAndSwap(old, cur) {
					break
				}
			}
			time.Sleep(50 * time.Millisecond)
			running.Add(-1)
		}()
	}
	wg.Wait()

	require.Greater(t, maxRunning.Load(), int32(1), "different keys must not contend")
}

func TestUnlockDropsEntry(t *testing.T) {
	m := New[string]()

	unlock := m.Lock("k")
	require.Equal(t, 1, m.Len())
	unlock()
	require.Equal(t, 0, m.Len(), "entry must be reclaimed once the last holder unlocks")
}

func TestWaiterBlocksUntilUnlock(t *testing.T) {
	m := New[string]()

	unlock := m.Lock("k")

	acquired := make(chan struct{})
	go func() {
		inner := m.Lock("k")
		close(acquired)
		inner()
	}()

	select {
	case <-acquired:
		t.Fatal("waiter acquired a key that is still held")
	case <-time.After(50 * time.Millisecond):
	}

	unlock()
	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatal("waiter never acquired the lock")
	}
	require.Eventually(t, func() bool { return m.Len() == 0 }, time.Second, time.Millisecond)
}
