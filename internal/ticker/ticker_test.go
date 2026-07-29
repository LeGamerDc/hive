package ticker

import (
	"context"
	"testing"
	"time"
)

func TestShardedTickerDistribution(t *testing.T) {
	shards := 10
	ticker := New(100*time.Millisecond, shards)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	go ticker.Start(ctx)

	// Collect ticks
	counts := make([]int, shards)
	timeout := time.After(250 * time.Millisecond)

Loop:
	for {
		select {
		case shard := <-ticker.C():
			if shard >= 0 && shard < shards {
				counts[shard]++
			}
		case <-timeout:
			break Loop
		}
	}

	// Verify at least some shards were ticked
	tickedShards := 0
	for _, c := range counts {
		if c > 0 {
			tickedShards++
		}
	}

	if tickedShards == 0 {
		t.Error("no shards were ticked")
	}
}

func TestShardedTickerShards(t *testing.T) {
	ticker := New(time.Second, 16)
	if ticker.Shards() != 16 {
		t.Errorf("Shards() = %d, want 16", ticker.Shards())
	}
}

func TestSimpleTickerBasic(t *testing.T) {
	ticker := NewSimple(10 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	go ticker.Start(ctx)

	// Wait for at least one tick
	select {
	case <-ticker.C():
		// Got a tick, test passes
	case <-time.After(100 * time.Millisecond):
		t.Error("did not receive any tick")
	}
}

func TestHashTick(t *testing.T) {
	tests := []struct {
		name   string
		d      time.Duration
		shards int
	}{
		{"short interval many shards", 10 * time.Second, 100},
		{"long interval few shards", 60 * time.Second, 4},
		{"very short interval", 1 * time.Second, 10},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hd, divide, n := hashTick(tt.d, tt.shards)

			// Basic validations
			if hd <= 0 {
				t.Errorf("hd = %v, want > 0", hd)
			}
			if divide < tt.shards {
				t.Errorf("divide = %d, want >= %d", divide, tt.shards)
			}
			if n <= 0 {
				t.Errorf("n = %d, want > 0", n)
			}
		})
	}
}
