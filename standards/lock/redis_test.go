package lock

import (
	"context"
	"testing"
	"time"

	"github.com/go-redis/redis/v8"
)

// ============================================================
// Unit Tests (no Redis dependency)
// ============================================================

// TestKey tests key generation
func TestKey(t *testing.T) {
	tests := []struct {
		prefix    string
		ns        string
		objectKey string
		expected  string
	}{
		{"lock", "game", "player1", "lock:game:player1"},
		{"myprefix", "ns1", "obj-123", "myprefix:ns1:obj-123"},
		{"", "ns", "key", ":ns:key"},
		{"prefix", "", "key", "prefix::key"},
		{"prefix", "ns", "", "prefix:ns:"},
	}

	for _, tc := range tests {
		lock := &RedisLock{prefix: tc.prefix}
		result := lock.key(tc.ns, tc.objectKey)
		if result != tc.expected {
			t.Errorf("key(%q, %q) with prefix %q = %q, want %q",
				tc.ns, tc.objectKey, tc.prefix, result, tc.expected)
		}
	}
}

// ============================================================
// Integration Tests (requires Redis on localhost:6379)
// ============================================================

// TestRedisLock tests the Redis lock implementation end-to-end.
// Prerequisites: Redis running on localhost:6379
func TestRedisLock(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	ctx := context.Background()

	client := redis.NewClient(&redis.Options{
		Addr:        "127.0.0.1:6379",
		DialTimeout: 2 * time.Second,
	})
	defer client.Close()

	if err := client.Ping(ctx).Err(); err != nil {
		t.Skipf("Redis not available: %v", err)
	}

	lock := New(client, "test_lock")
	ns := "test_ns"
	objectKey := "test_object"

	// holder value is an opaque string; callers (ObjectManager) are responsible
	// for the format. Here we use the expected production format.
	holder := "node1_1704067200"

	// Clean up before test
	client.Del(ctx, lock.key(ns, objectKey))

	// Acquire (fresh, empty lock)
	t.Run("Acquire", func(t *testing.T) {
		pass, err := lock.Acquire(ns, objectKey, "", holder, time.Minute)
		if err != nil {
			t.Fatalf("Acquire failed: %v", err)
		}
		if !pass {
			t.Fatal("Acquire CAS should pass for empty lock")
		}

		got, err := lock.GetHolder(ns, objectKey)
		if err != nil {
			t.Fatalf("GetHolder failed: %v", err)
		}
		if got != holder {
			t.Errorf("GetHolder = %q, want %q", got, holder)
		}
	})

	// Re-entrant: CAS with oldHolder = current holder succeeds
	t.Run("AcquireSameHolder", func(t *testing.T) {
		pass, err := lock.Acquire(ns, objectKey, holder, holder, time.Minute)
		if err != nil {
			t.Fatalf("Re-entrant Acquire failed: %v", err)
		}
		if !pass {
			t.Fatal("Re-entrant Acquire CAS should pass")
		}
	})

	// CAS with wrong oldHolder must fail (pass=false, no error)
	t.Run("AcquireWrongOldHolder", func(t *testing.T) {
		pass, err := lock.Acquire(ns, objectKey, "wrong_old_holder", "node2_1704067200", time.Minute)
		if err != nil {
			t.Fatalf("Acquire returned unexpected error: %v", err)
		}
		if pass {
			t.Error("Acquire with wrong oldHolder should not pass")
		}
	})

	// CAS takeover: replace dead node's holder with new holder
	t.Run("AcquireTakeover", func(t *testing.T) {
		pass, err := lock.Acquire(ns, objectKey, holder, "node2_1704067200", time.Minute)
		if err != nil {
			t.Fatalf("Takeover Acquire failed: %v", err)
		}
		if !pass {
			t.Fatal("Takeover Acquire CAS should pass when oldHolder matches")
		}

		got, err := lock.GetHolder(ns, objectKey)
		if err != nil {
			t.Fatalf("GetHolder failed: %v", err)
		}
		if got != "node2_1704067200" {
			t.Errorf("GetHolder = %q, want %q", got, "node2_1704067200")
		}

		// Restore original holder for subsequent tests
		_, _ = lock.Acquire(ns, objectKey, "node2_1704067200", holder, time.Minute)
	})

	// Refresh extends TTL only when the holder matches (CAS semantics)
	t.Run("Refresh", func(t *testing.T) {
		// Matching holder → pass, TTL extended, value unchanged
		pass, err := lock.Refresh(ns, objectKey, holder, time.Hour)
		if err != nil {
			t.Fatalf("Refresh failed: %v", err)
		}
		if !pass {
			t.Fatal("Refresh CAS should pass for correct holder")
		}
		got, err := lock.GetHolder(ns, objectKey)
		if err != nil {
			t.Fatalf("GetHolder after Refresh failed: %v", err)
		}
		if got != holder {
			t.Errorf("Holder changed after Refresh: got %q, want %q", got, holder)
		}

		// Wrong holder → fail, value unchanged
		pass, err = lock.Refresh(ns, objectKey, "someone_else_123", time.Hour)
		if err != nil {
			t.Fatalf("Refresh (wrong holder) failed: %v", err)
		}
		if pass {
			t.Fatal("Refresh CAS should fail for wrong holder")
		}
		got, err = lock.GetHolder(ns, objectKey)
		if err != nil {
			t.Fatalf("GetHolder after failed Refresh failed: %v", err)
		}
		if got != holder {
			t.Errorf("Holder changed after failed Refresh: got %q, want %q", got, holder)
		}
	})

	// Release with correct holder
	t.Run("Release", func(t *testing.T) {
		pass, err := lock.Release(ns, objectKey, holder)
		if err != nil {
			t.Fatalf("Release failed: %v", err)
		}
		if !pass {
			t.Fatal("Release CAS should pass for correct holder")
		}

		got, err := lock.GetHolder(ns, objectKey)
		if err != nil {
			t.Fatalf("GetHolder after Release failed: %v", err)
		}
		if got != "" {
			t.Errorf("Holder should be empty after release, got %q", got)
		}
	})

	// Release with wrong holder must not release the lock (pass=false, no error)
	t.Run("ReleaseWrongHolder", func(t *testing.T) {
		if _, err := lock.Acquire(ns, objectKey, "", holder, time.Minute); err != nil {
			t.Fatalf("Acquire failed: %v", err)
		}

		pass, err := lock.Release(ns, objectKey, "wrong_holder_value")
		if err != nil {
			t.Fatalf("Release with wrong holder returned unexpected error: %v", err)
		}
		if pass {
			t.Error("Release with wrong holder should not pass")
		}

		got, err := lock.GetHolder(ns, objectKey)
		if err != nil {
			t.Fatalf("GetHolder failed: %v", err)
		}
		if got != holder {
			t.Errorf("Lock should still be held by %q, got %q", holder, got)
		}

		// Clean up
		_, _ = lock.Release(ns, objectKey, holder)
	})

	// GetHolder on a non-existent key returns empty string
	t.Run("GetHolderNonExistent", func(t *testing.T) {
		got, err := lock.GetHolder(ns, "non_existent_key")
		if err != nil {
			t.Fatalf("GetHolder failed: %v", err)
		}
		if got != "" {
			t.Errorf("GetHolder should return empty for non-existent key, got %q", got)
		}
	})

	// Holder values containing underscores are stored and retrieved verbatim
	t.Run("HolderWithUnderscores", func(t *testing.T) {
		specialKey := "object_with_underscores"
		specialHolder := "node_with_underscores_1704067200"

		client.Del(ctx, lock.key(ns, specialKey))

		if _, err := lock.Acquire(ns, specialKey, "", specialHolder, time.Minute); err != nil {
			t.Fatalf("Acquire failed: %v", err)
		}

		got, err := lock.GetHolder(ns, specialKey)
		if err != nil {
			t.Fatalf("GetHolder failed: %v", err)
		}
		if got != specialHolder {
			t.Errorf("GetHolder = %q, want %q", got, specialHolder)
		}

		// Release must work correctly regardless of underscores in holder
		if _, err := lock.Release(ns, specialKey, specialHolder); err != nil {
			t.Fatalf("Release failed: %v", err)
		}

		got, err = lock.GetHolder(ns, specialKey)
		if err != nil {
			t.Fatalf("GetHolder after Release failed: %v", err)
		}
		if got != "" {
			t.Errorf("Lock should be released, got holder %q", got)
		}
	})

	// Key expiry: lock should disappear after TTL
	t.Run("Expiry", func(t *testing.T) {
		shortKey := "expiry_test"
		client.Del(ctx, lock.key(ns, shortKey))

		if _, err := lock.Acquire(ns, shortKey, "", holder, 2*time.Second); err != nil {
			t.Fatalf("Acquire failed: %v", err)
		}

		time.Sleep(3 * time.Second)

		got, err := lock.GetHolder(ns, shortKey)
		if err != nil {
			t.Fatalf("GetHolder failed: %v", err)
		}
		if got != "" {
			t.Errorf("Lock should have expired, got holder %q", got)
		}
	})
}
