// Package hashring maps route keys to cluster nodes via consistent hashing.
//
// Hashring watches a provider.NodeDiscoveryI, rebuilds the ring on every membership
// change, and exposes the current view through HashringI. The Dispatcher uses it to
// answer "does this routeKey belong to me?" before creating an object, and to tell a
// client where a misrouted request should go instead.
//
// Usage: New starts the watcher, then consume immutable ring snapshots from
// GetUpdateRing and query the latest one.
//
//	hr, err := hashring.New(ctx, discovery, me)
//	if err != nil { return err }
//	defer hr.Stop()
//
//	for r := range hr.GetUpdateRing() { // first snapshot is sent immediately
//	    cur.Store(r)
//	}
//
//	r := cur.Load().(hashring.HashringI)
//	mine := r.GetHostByKey(routeKey) == r.GetMyHost().RegisterKey()
//
// ConsistentHash is the ring primitive itself (DefaultReplicas virtual nodes per host)
// and can be used standalone. NewFakeRing returns a ring that contains only the local
// node and resolves every key to "" — the Dispatcher swaps it in during shutdown so no
// new object can pass the routing check.
//
// Constraints:
//
//   - Each HashringI handed out is an immutable snapshot; store the newest one rather
//     than caching individual lookup results.
//   - GetHostByKey returns "" when the ring holds no usable node; callers must treat
//     that as "not ready" instead of "not mine".
//   - Nodes with IsMigrating() stay in the host map but leave the ring, so they stop
//     receiving new objects while remaining addressable.
//   - HostExist matches on (registerKey, createTimestamp) so a restarted node is not
//     mistaken for the original one.
//   - IsSuddenDeath reports whether a node vanished without migrating within the last
//     suddenDeathProtect seconds; callers must not steal its locks during that window.
package hashring

import (
	"context"
	"strings"
	"time"

	"github.com/legamerdc/hive/algo/job/last"
	"github.com/legamerdc/hive/provider"
)

const (
	// suddenDeathProtect is the protection window in seconds for sudden death detection
	suddenDeathProtect = 15
)

// HashringI is the interface for a consistent hash ring
type HashringI interface {
	// GetMyHost returns the local node info
	GetMyHost() provider.NodeEntryI

	// GetHostByKey returns the target node's RegisterKey for the given key
	GetHostByKey(key string) string

	// HostExist checks if a host exists with the given register key and timestamp
	// This is used to distinguish between a restarted node and the original node
	HostExist(registerKey string, registerTs int64) bool

	// IsSuddenDeath checks if the node is in sudden death protection period
	IsSuddenDeath(registerKey string) bool

	// String returns a string representation of the ring
	String() string
}

// ring is an internal implementation of HashringI
type ring struct {
	hashr *ConsistentHash

	myhost      provider.NodeEntryI
	hostMap     map[string]provider.NodeEntryI
	suddenDeath map[string]int64
}

// NewFakeRing creates a fake ring for shutdown mode
// This ring only contains the local node and returns empty for all lookups
func NewFakeRing(me provider.NodeEntryI) HashringI {
	return &ring{
		myhost: me,
		hashr:  NewConsistentHash(nil, DefaultReplicas),
	}
}

// newRing creates a new ring from the given hosts
func newRing(me provider.NodeEntryI, hosts []provider.NodeEntryI, or *ring) *ring {
	r := &ring{
		myhost: me,
	}

	hostMap := make(map[string]provider.NodeEntryI, len(hosts)+1)
	ringMap := make(map[string]any, len(hosts)+1)
	weights := make(map[string]uint32, len(hosts)+1)

	for _, h := range hosts {
		hostMap[h.RegisterKey()] = h
		if !h.IsMigrating() {
			ringMap[h.RegisterKey()] = h
			weights[h.RegisterKey()] = provider.NodeWeight(h)
		}
	}

	// Also add the local node
	if me != nil {
		hostMap[me.RegisterKey()] = me
		if !me.IsMigrating() {
			ringMap[me.RegisterKey()] = me
			weights[me.RegisterKey()] = provider.NodeWeight(me)
		} else {
			delete(ringMap, me.RegisterKey())
			delete(weights, me.RegisterKey())
		}
	}

	if or != nil {
		r.hashr, _ = or.hashr.Rebind(ringMap, weights)
	}
	if r.hashr == nil {
		r.hashr = NewWeightedConsistentHash(ringMap, weights, DefaultReplicas)
	}
	r.hostMap = hostMap

	// Handle sudden death protection
	if or != nil {
		now := time.Now().Unix()
		when := now + suddenDeathProtect
		sd := make(map[string]int64)

		// Keep existing sudden death entries that haven't expired
		for k, v := range or.suddenDeath {
			if now < v {
				if _, ok := hostMap[k]; !ok {
					sd[k] = v
				}
			}
		}

		// Add new sudden death entries for nodes that disappeared without migrating
		for k, v := range or.hostMap {
			if _, ok := hostMap[k]; !ok && !v.IsMigrating() {
				sd[k] = when
			}
		}

		if len(sd) > 0 {
			r.suddenDeath = sd
		}
	}

	return r
}

// GetMyHost implements HashringI
func (r *ring) GetMyHost() provider.NodeEntryI {
	return r.myhost
}

// GetHostByKey implements HashringI
func (r *ring) GetHostByKey(key string) string {
	host := r.hashr.PickByKey(key)
	if host == nil {
		return ""
	}
	return host.(provider.NodeEntryI).RegisterKey()
}

// HostExist implements HashringI
func (r *ring) HostExist(registerKey string, registerTs int64) bool {
	host, ok := r.hostMap[registerKey]
	if !ok {
		return false
	}
	return host.CreateTimestamp() == registerTs
}

// IsSuddenDeath implements HashringI
func (r *ring) IsSuddenDeath(registerKey string) bool {
	when, ok := r.suddenDeath[registerKey]
	return ok && time.Now().Unix() < when
}

// String implements HashringI
func (r *ring) String() string {
	var sb strings.Builder
	for k := range r.hostMap {
		sb.WriteString(k)
		sb.WriteString(" ")
	}
	return sb.String()
}

// Hashring manages the consistent hash ring and listens for node changes
type Hashring struct {
	ctx        context.Context
	cancel     context.CancelFunc
	myhost     provider.NodeEntryI
	discovery  provider.NodeDiscoveryI
	updateChan chan HashringI
	r          *ring
	doLast     *last.Last
}

// New creates a new Hashring
// discovery: the node discovery interface
// me: the local node info
func New(ctx context.Context, discovery provider.NodeDiscoveryI, me provider.NodeEntryI) (*Hashring, error) {
	hosts, updates, err := discovery.Watch(ctx)
	if err != nil {
		return nil, err
	}

	// Internal cancelable context so Stop() can unblock watch() and the blocking
	// send even if the caller never cancels the parent ctx (parent is still honored).
	ctx, cancel := context.WithCancel(ctx)

	hr := &Hashring{
		ctx:       ctx,
		cancel:    cancel,
		myhost:    me,
		discovery: discovery,
		// Capacity 1: doLast coalesces bursts and watch() sends blockingly, so the
		// newest ring is never dropped (the latest pending state is always preserved).
		// Capacity must be ≥1 for the initial send below (no consumer yet).
		updateChan: make(chan HashringI, 1),
		doLast:     last.New(),
	}

	// Build initial ring
	hr.r = newRing(me, hosts, nil)
	hr.updateChan <- hr.r

	// Start watching for updates
	go hr.watch(updates)

	return hr, nil
}

// watch listens for node updates and rebuilds the ring
func (hr *Hashring) watch(updates <-chan []provider.NodeEntryI) {
	for {
		select {
		case <-hr.ctx.Done():
			return
		case hosts, ok := <-updates:
			if !ok {
				return
			}
			hr.doLast.Do(func() {
				hr.r = newRing(hr.myhost, hosts, hr.r)
				// Blocking send runs in the doLast worker, not watch(), so it cannot
				// back-pressure discovery; blocking (vs drop) never drops the newest
				// ring. ctx.Done() avoids leaking the worker on shutdown.
				select {
				case hr.updateChan <- hr.r:
				case <-hr.ctx.Done():
				}
			})
		}
	}
}

// GetUpdateRing returns the channel for ring updates
func (hr *Hashring) GetUpdateRing() <-chan HashringI {
	return hr.updateChan
}

// Stop stops watching for node updates. cancel() makes Stop self-sufficient:
// it unblocks watch() and any in-flight blocking send without the caller
// having to cancel the parent context.
func (hr *Hashring) Stop() {
	hr.cancel()
	hr.discovery.Stop()
}
