// Package lock provides a Redis-based implementation of provider.DistributedLockI.
//
// Each object lock is one Redis key, "<prefix>:<ns>:<objectKey>", whose value is the
// holder string. Acquire, Release and Refresh are CAS operations implemented as Lua
// scripts, so they are atomic against concurrent contenders.
//
// Usage: build it once and pass it to dispatcher.WithStateful.
//
//	l := lock.New(redisClient, "hive_lock")
//	d, err := dispatcher.NewDispatcher(ctx,
//	    dispatcher.WithStateful(discovery, me, l),
//	    // ...
//	)
//
// Wrap it in standards/sweep_lock when a failed Release must be retried in the
// background instead of waiting for the TTL to expire.
//
// Constraints:
//
//   - The holder value is opaque here. Callers own its format and must pass the exact
//     same string to Release and Refresh that they passed to Acquire as newHolder;
//     a mismatch makes the operation a no-op (pass=false), not an error.
//   - Acquire takes the currently observed value as oldHolder ("" meaning "expected
//     absent"); pass=false means someone else won the race, which is not an error.
//   - A non-nil error is always an infrastructure failure (connectivity, script eval)
//     and says nothing about lock ownership; treat it as "unknown" and retry.
//   - Every call reports its latency to hive_lock_duration_seconds via
//     RecordLockOperation.
package lock

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/legamerdc/hive/provider"
)

// recordDuration records the duration of a lock operation
func recordDuration(op string, start time.Time) {
	RecordLockOperation(op, time.Since(start).Seconds())
}

// RedisLock implements provider.DistributedLockI using Redis.
// The holder value format is opaque to this layer—callers are responsible
// for encoding any metadata (e.g. node ID + creation timestamp) into the holder string.
type RedisLock struct {
	client redis.UniversalClient
	prefix string
}

// New creates a new RedisLock
func New(client redis.UniversalClient, prefix string) *RedisLock {
	return &RedisLock{
		client: client,
		prefix: prefix,
	}
}

// key returns the Redis key for an object
func (r *RedisLock) key(ns, objectKey string) string {
	return fmt.Sprintf("%s:%s:%s", r.prefix, ns, objectKey)
}

// Acquire implements provider.DistributedLockI.
// Uses CAS semantics: succeeds only when the stored value matches oldHolder,
// or when the key does not exist and oldHolder is empty.
func (r *RedisLock) Acquire(ns, objectKey, oldHolder, newHolder string, expire time.Duration) (bool, error) {
	start := time.Now()
	defer recordDuration(OpAcquire, start)

	ctx := context.Background()
	key := r.key(ns, objectKey)
	return r.casAcquire(ctx, key, oldHolder, newHolder, expire)
}

// casAcquire performs a Compare-And-Swap operation via Lua script.
// ARGV[1] = oldHolder (expected current value, "" means expect empty)
// ARGV[2] = newHolder (value to set)
// ARGV[3] = expire seconds
func (r *RedisLock) casAcquire(
	ctx context.Context, key, oldHolder, newHolder string, expire time.Duration,
) (bool, error) {
	script := `
		local current = redis.call('GET', KEYS[1])
		if current == false then
			current = ''
		end
		if current == ARGV[1] then
			redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
			return 1
		end
		return 0
	`
	expireSeconds := int64(expire.Seconds())
	result, err := r.client.Eval(ctx, script, []string{key}, oldHolder, newHolder, expireSeconds).Int64()
	if err != nil {
		return false, err
	}
	return result == 1, nil
}

// Release implements provider.DistributedLockI.
// Deletes the key only when the stored value exactly matches holder (CAS semantics).
// Returns pass=true when the lock was released (or was already absent), false when
// the holder does not match (lock is held by another party).
func (r *RedisLock) Release(ns, objectKey, holder string) (bool, error) {
	start := time.Now()
	defer recordDuration(OpRelease, start)

	ctx := context.Background()
	key := r.key(ns, objectKey)

	script := `
		local current = redis.call('GET', KEYS[1])
		if current == false then
			return 1
		end
		if current == ARGV[1] then
			redis.call('DEL', KEYS[1])
			return 1
		end
		return 0
	`
	result, err := r.client.Eval(ctx, script, []string{key}, holder).Int64()
	if err != nil {
		return false, err
	}
	return result == 1, nil
}

// Refresh implements provider.DistributedLockI.
// Extends the TTL only when the stored value exactly matches holder (CAS semantics).
// Returns pass=true when the TTL was extended, false when the holder does not match
// (lock absent or held by another party).
func (r *RedisLock) Refresh(ns, objectKey, holder string, expire time.Duration) (bool, error) {
	start := time.Now()
	defer recordDuration(OpRefresh, start)

	ctx := context.Background()
	key := r.key(ns, objectKey)

	script := `
		local current = redis.call('GET', KEYS[1])
		if current == ARGV[1] then
			redis.call('EXPIRE', KEYS[1], ARGV[2])
			return 1
		end
		return 0
	`
	expireSeconds := int64(expire.Seconds())
	result, err := r.client.Eval(ctx, script, []string{key}, holder, expireSeconds).Int64()
	if err != nil {
		return false, err
	}
	return result == 1, nil
}

// GetHolder implements provider.DistributedLockI.
// Returns the raw stored holder value. Returns "" when the key does not exist.
// Callers are responsible for parsing any structure embedded in the holder string.
func (r *RedisLock) GetHolder(ns, objectKey string) (holder string, err error) {
	start := time.Now()
	defer recordDuration(OpGetHolder, start)

	ctx := context.Background()
	key := r.key(ns, objectKey)

	value, err := r.client.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return value, nil
}

var _ provider.DistributedLockI = (*RedisLock)(nil)
