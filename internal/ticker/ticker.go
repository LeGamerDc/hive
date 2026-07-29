// Package ticker provides a sharded tick generator for spreading tick events
// across multiple buckets to avoid thundering herd problems.
package ticker

import (
	"context"
	"time"
)

// ShardedTicker generates tick events distributed across multiple shards.
// This is useful for spreading periodic work across time to avoid
// processing all items at once.
type ShardedTicker struct {
	duration time.Duration
	shards   int
	ch       chan int
}

// New creates a new ShardedTicker.
// duration: the total time to complete one round of all shards
// shards: the number of shards to distribute ticks across
func New(duration time.Duration, shards int) *ShardedTicker {
	size := max(shards*2, 128)
	return &ShardedTicker{
		duration: duration,
		shards:   shards,
		ch:       make(chan int, size),
	}
}

// Start begins generating tick events. It blocks until ctx is cancelled.
// Tick events are sent to the channel returned by C().
func (t *ShardedTicker) Start(ctx context.Context) {
	genTick(ctx, t.duration, t.shards, t.ch)
}

// C returns the channel that receives shard indices.
func (t *ShardedTicker) C() <-chan int {
	return t.ch
}

// Shards returns the number of shards.
func (t *ShardedTicker) Shards() int {
	return t.shards
}

// hashTick calculates the tick interval and batch size for sharded ticking.
// It ensures that:
// 1. The interval is at least 1 second to avoid too frequent ticks
// 2. Multiple shards can be processed in one tick if needed
//
// Returns:
//   - hd: the adjusted tick duration
//   - divide: the effective number of divisions (may be larger than shards)
//   - n: number of shards to process per tick
func hashTick(d time.Duration, shards int) (hd time.Duration, divide, n int) {
	hd = d / time.Duration(shards)
	if hd > time.Second {
		return hd, shards, 1
	}
	n = int(2 * time.Second / hd)
	if n >= shards {
		return d, shards, shards
	}
	divide = ((shards + n - 1) / n) * n
	hd = time.Duration(n) * d / time.Duration(divide)
	return
}

// genTick generates tick events distributed across shards.
// It sends shard indices to the channel at calculated intervals.
func genTick(ctx context.Context, d time.Duration, shards int, ch chan int) {
	hd, divide, n := hashTick(d, shards)
	ticker := time.NewTicker(hd)
	defer ticker.Stop()

	idx := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for range n {
				idx = (idx + 1) % divide
				if idx < shards {
					select {
					case ch <- idx:
					default:
						// Channel full, skip this tick
					}
				}
			}
		}
	}
}

// SimpleTicker wraps a standard time.Ticker with context cancellation support.
type SimpleTicker struct {
	duration time.Duration
	ch       chan struct{}
}

// NewSimple creates a simple ticker that fires at regular intervals.
func NewSimple(duration time.Duration) *SimpleTicker {
	return &SimpleTicker{
		duration: duration,
		ch:       make(chan struct{}, 32),
	}
}

// Start begins generating tick events. It blocks until ctx is cancelled.
func (t *SimpleTicker) Start(ctx context.Context) {
	ticker := time.NewTicker(t.duration)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			select {
			case t.ch <- struct{}{}:
			default:
				// Channel full, skip this tick
			}
		}
	}
}

// C returns the channel that receives tick events.
func (t *SimpleTicker) C() <-chan struct{} {
	return t.ch
}
