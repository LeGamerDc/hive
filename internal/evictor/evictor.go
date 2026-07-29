// Package evictor provides LRU-based object eviction functionality.
package evictor

import (
	"container/list"
	"sync"
	"time"
)

// Evictor manages LRU eviction for objects.
// It tracks object access times and suggests eviction based on:
// - Maximum object count
// - Maximum idle time
type Evictor struct {
	mu sync.Mutex

	// LRU list: front = most recently used, back = least recently used
	ll    *list.List
	cache map[string]*list.Element

	// Eviction parameters
	maxObj      int           // Maximum number of objects (0 = unlimited)
	maxIdleTime time.Duration // Maximum idle time (0 = unlimited)
	evictBatch  int           // Maximum objects to evict per cycle
}

type entry struct {
	key        string
	lastAccess time.Time
}

// Config is the configuration for the Evictor.
type Config struct {
	// MaxObjects is the maximum number of objects to keep (0 = unlimited)
	MaxObjects int

	// MaxIdleTime is the maximum idle time before eviction (0 = unlimited)
	MaxIdleTime time.Duration

	// EvictBatch is the maximum number of objects to evict per cycle
	EvictBatch int
}

// DefaultConfig returns the default evictor configuration.
func DefaultConfig() *Config {
	return &Config{
		MaxObjects:  0, // unlimited
		MaxIdleTime: 0, // unlimited
		EvictBatch:  64,
	}
}

// New creates a new Evictor.
func New(cfg *Config) *Evictor {
	if cfg == nil {
		cfg = DefaultConfig()
	}
	return &Evictor{
		ll:          list.New(),
		cache:       make(map[string]*list.Element),
		maxObj:      cfg.MaxObjects,
		maxIdleTime: cfg.MaxIdleTime,
		evictBatch:  cfg.EvictBatch,
	}
}

// Add adds or updates an object in the LRU.
// If the object already exists, it moves to the front (most recently used).
func (e *Evictor) Add(key string) {
	e.mu.Lock()
	defer e.mu.Unlock()

	now := time.Now()
	if ele, ok := e.cache[key]; ok {
		// Update existing entry
		e.ll.MoveToFront(ele)
		ele.Value.(*entry).lastAccess = now
		return
	}

	// Add new entry
	ele := e.ll.PushFront(&entry{key: key, lastAccess: now})
	e.cache[key] = ele
}

// Remove removes an object from the LRU.
func (e *Evictor) Remove(key string) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if ele, ok := e.cache[key]; ok {
		e.ll.Remove(ele)
		delete(e.cache, key)
	}
}

// Eviction returns a list of keys that should be evicted.
// Eviction is based on:
// 1. Objects exceeding maxObj limit (oldest first)
// 2. Objects exceeding maxIdleTime (from oldest)
// Returns at most evictBatch keys.
func (e *Evictor) Eviction() []string {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.ll.Len() == 0 {
		return nil
	}

	maxCnt := e.evictBatch
	maxObj := e.maxObj
	maxIdle := e.maxIdleTime

	// Calculate safe time (objects accessed after this are safe from idle eviction)
	safeTime := time.Now().Add(-maxIdle)

	var result []string
	total := e.ll.Len()
	cnt := 0

	// Iterate from back (least recently used)
	for ele := e.ll.Back(); ele != nil && cnt < maxCnt; ele = ele.Prev() {
		ent := ele.Value.(*entry)

		// Check if we should stop evicting
		beyondCnt := (total-cnt <= maxObj) || maxObj == 0
		beyondIdle := ent.lastAccess.After(safeTime) || maxIdle == 0

		if beyondCnt && beyondIdle {
			break
		}

		result = append(result, ent.key)
		cnt++
	}

	return result
}

// Len returns the number of objects in the LRU.
func (e *Evictor) Len() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.ll.Len()
}

// GetMaxObjects returns the current maxObj setting.
func (e *Evictor) GetMaxObjects() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.maxObj
}

// GetMaxIdleTime returns the current maxIdleTime setting.
func (e *Evictor) GetMaxIdleTime() time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.maxIdleTime
}

// GetEvictBatch returns the current evictBatch setting.
func (e *Evictor) GetEvictBatch() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.evictBatch
}

// SetMaxObjects updates the maxObj setting.
func (e *Evictor) SetMaxObjects(n int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.maxObj = n
}

// SetMaxIdleTime updates the maxIdleTime setting.
func (e *Evictor) SetMaxIdleTime(d time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.maxIdleTime = d
}

// SetEvictBatch updates the evictBatch setting.
func (e *Evictor) SetEvictBatch(n int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.evictBatch = n
}
