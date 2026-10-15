package balancer

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/legamerdc/hive/algo/cache/lru"
	"github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/hashring"
	"github.com/legamerdc/hive/provider"
	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/balancer/base"
)

func init() {
	balancer.Register(NewBalancerBuilder(StatefulKetamaName,
		&statefulKetamaPickerBuilderInit{}, Config{HealthCheck: true}))
}

type statefulKetamaPickerBuilderInit struct{}

func (s statefulKetamaPickerBuilderInit) Init() PickerBuilder {
	c := &Cache{lru: lru.New[string, *hostCacheEntry](), stopCh: make(chan struct{})}
	go c.Start()
	return &statefulKetamaPickerBuilder{pickerCache: c}
}

type statefulKetamaPickerBuilder struct {
	pickerCache *Cache
	lastRing    *hashring.ConsistentHash
}

// Close stops the picker builder's background goroutine
func (k *statefulKetamaPickerBuilder) Close() {
	if k.pickerCache != nil {
		k.pickerCache.Stop()
	}
}

func (k *statefulKetamaPickerBuilder) Build(info PickerBuildInfo) balancer.Picker {
	if len(info.SCs) == 0 {
		k.lastRing = nil
		return base.NewErrPicker(balancer.ErrNoSubConnAvailable)
	}

	hashMap := make(map[string]any, len(info.SCs))
	weights := make(map[string]uint32, len(info.SCs))
	hostIDs := make(map[string]*hostConn, len(info.SCs))
	// hostMap remains keyed by RegisterKey because cache entries persist that
	// stable registration identity across picker rebuilds.
	hostMap := make(map[string]*hostConn, len(info.SCs))

	for subConn, connInfo := range info.SCs {
		//nolint:staticcheck // resolver.Address.BalancerAttributes 已废弃，gRPC 暂无等价替代
		host := GetAttributeHost(connInfo.Address.BalancerAttributes)
		if host == nil {
			continue
		}

		hc := &hostConn{
			host: host,
			conn: &connState{
				conn:  subConn,
				state: connInfo.State,
			},
		}
		hostMap[host.RegisterKey()] = hc
		if !host.IsMigrating() {
			hostIDs[statefulHostID(host)] = hc
			hashMap[host.RegisterKey()] = hc
			weights[host.RegisterKey()] = provider.NodeWeight(host)
		}
	}

	ch, reused := k.lastRing.Rebind(hashMap, weights)
	if !reused {
		ch = hashring.NewWeightedConsistentHash(hashMap, weights, hashring.DefaultReplicas)
	}
	k.lastRing = ch

	return &statefulKetamaPicker{
		ch:          ch,
		pickerCache: k.pickerCache,
		hostIDs:     hostIDs,
		hostMap:     hostMap,
	}
}

type statefulKetamaPicker struct {
	ch          *hashring.ConsistentHash
	hostIDs     map[string]*hostConn
	hostMap     map[string]*hostConn
	pickerCache *Cache
}

// statefulHostID returns the logical process ID used by WithHostID. Older node
// implementations do not expose NodeIDI, so RegisterKey remains a compatibility
// fallback for them.
func statefulHostID(host provider.NodeEntryI) string {
	if ider, ok := host.(provider.NodeIDI); ok {
		return ider.ID()
	}
	return host.RegisterKey()
}

func (k *statefulKetamaPicker) Pick(info balancer.PickInfo) (balancer.PickResult, error) {
	// Check for specified host
	if hostID := context.GetHostID(info.Ctx); hostID != "" {
		if h, ok := k.hostIDs[hostID]; ok {
			return h.conn.pickResult()
		}
		return balancer.PickResult{}, pickErr(fmt.Sprintf("host not exist %s", hostID))
	}

	// Get route key
	routeKey := context.GetRouteKey(info.Ctx)
	if routeKey == "" {
		return balancer.PickResult{}, ErrNoBalanceKey
	}

	objectKey := context.GetObjectKey(info.Ctx)
	if objectKey == "" {
		objectKey = routeKey
	}

	// Check cache unless it's a retry
	if !context.IsRetry(info.Ctx) {
		if hostKey, ok := k.pickerCache.Get(objectKey); ok {
			if h, exists := k.hostMap[hostKey]; exists {
				return h.conn.pickResult()
			}
		}
	}

	// Pick using consistent hash
	ih := k.ch.PickByKey(routeKey)
	if ih == nil {
		return balancer.PickResult{}, ErrNoValidConn
	}

	h := ih.(*hostConn)
	k.pickerCache.Add(objectKey, h.host.RegisterKey())

	return h.conn.pickResult()
}

// Cache for object key to host mapping
const (
	checkCountPerRound = 1000
	maxCacheCount      = 6000
	maxCacheTimeMs     = 30 * 60 * 1000 // 30 minutes
)

type hostCacheEntry struct {
	host string
	ts   atomic.Int64
}

// Cache is a simple LRU-like cache for object key to host mapping
type Cache struct {
	lru    *lru.Cache[string, *hostCacheEntry]
	stopCh chan struct{}
	stop   sync.Once
}

// Add adds or updates a cache entry
func (c *Cache) Add(key string, host string) {
	ts := time.Now().UnixMilli()
	entry := &hostCacheEntry{host: host}
	entry.ts.Store(ts)
	c.lru.Set(key, entry)
}

// Get retrieves a cache entry
func (c *Cache) Get(key string) (host string, ok bool) {
	v, ok := c.lru.Get(key)
	if !ok {
		return "", false
	}
	v.ts.Store(time.Now().UnixMilli())
	return v.host, true
}

// Delete removes a cache entry
func (c *Cache) Delete(key string) {
	c.lru.Remove(key)
}

// Start starts the cache eviction goroutine
func (c *Cache) Start() {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-c.stopCh:
			return
		case <-t.C:
			checkCnt := 0
			now := time.Now().UnixMilli()
			total := c.lru.Len()
			c.lru.Evict(func(key string, v *hostCacheEntry) (evict, stop bool) {
				if checkCnt >= checkCountPerRound {
					return false, true
				}
				if total-checkCnt > maxCacheCount {
					checkCnt++
					return true, false
				}
				if now-v.ts.Load() >= maxCacheTimeMs {
					checkCnt++
					return true, false
				}
				return false, true
			})
		}
	}
}

// Stop stops the cache eviction goroutine
func (c *Cache) Stop() {
	c.stop.Do(func() {
		close(c.stopCh)
	})
}
