package dispatcher

import (
	"context"
	"testing"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/legamerdc/hive/provider"
	"github.com/legamerdc/hive/standards/lock"
)

// newRealLock returns a real Redis-backed DistributedLockI on localhost for
// happy-path tests, plus a cleanup that removes the keys this test wrote.
// It skips the test when Redis is not reachable, so unit runs without infra
// still pass. Each test gets a unique key prefix for isolation under parallel runs.
//
// Fault-injection tests (redis errors, deterministic lock steal / planted holder)
// keep using the in-memory mock — a live Redis cannot inject a connection error
// or a specific competing holder deterministically. Those sites are annotated
// individually.
func newRealLock(t *testing.T) provider.DistributedLockI {
	t.Helper()
	client := redis.NewClient(&redis.Options{
		Addr:        "127.0.0.1:6379",
		DialTimeout: 2 * time.Second,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		t.Skipf("Redis not available on 127.0.0.1:6379: %v", err)
	}

	prefix := "hive_test_" + t.Name()
	t.Cleanup(func() {
		delCtx, delCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer delCancel()
		if keys, err := client.Keys(delCtx, prefix+":*").Result(); err == nil && len(keys) > 0 {
			client.Del(delCtx, keys...)
		}
		_ = client.Close()
	})

	return lock.New(client, prefix)
}
