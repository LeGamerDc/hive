//go:build ketama_audit

package hashring

// Opt-in experiments retain the pre-optimization implementation and prototypes.
// The legacy baseline is deliberately independent of production routing.
// go test -tags ketama_audit ./hashring -run TestAudit -count=1 -v
// go test -tags ketama_audit ./hashring -run '^$' -bench BenchmarkAudit -benchmem -count=3

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"runtime"
	"runtime/metrics"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"unsafe"

	"github.com/cespare/xxhash/v2"
)

// auditLegacyRing freezes the original FNV-1/32 implementation so archived
// experiments remain reproducible after production switches to the v2 ring.
type auditLegacyRing struct {
	keys    []int
	ringMap map[int]any
}

func auditLegacyHash(data string) int {
	f := fnv.New32()
	_, _ = f.Write([]byte(data))
	return int(f.Sum32())
}

func auditNewLegacy(dataMap map[string]any, replica int) *auditLegacyRing {
	keys := make([]int, 0)
	ringMap := make(map[int]any)
	sortedKeys := make([]string, 0, len(dataMap))
	for k := range dataMap {
		sortedKeys = append(sortedKeys, k)
	}
	sort.Strings(sortedKeys)
	for _, k := range sortedKeys {
		v := dataMap[k]
		for i := range replica {
			hash := auditLegacyHash(Salt + k + strconv.Itoa(i*replica))
			if _, ok := ringMap[hash]; !ok {
				keys = append(keys, hash)
				ringMap[hash] = v
			}
		}
	}
	sort.Ints(keys)
	return &auditLegacyRing{keys: keys, ringMap: ringMap}
}

func (r *auditLegacyRing) Len() int { return len(r.keys) }
func (r *auditLegacyRing) PickByKey(key string) any {
	if len(r.keys) == 0 {
		return nil
	}
	h := auditLegacyHash(Salt + key + Salt)
	i := sort.Search(len(r.keys), func(i int) bool { return r.keys[i] >= h })
	if i == len(r.keys) {
		i = 0
	}
	return r.ringMap[r.keys[i]]
}

func auditLog(t *testing.T, kind string, data any) {
	t.Helper()
	b, err := json.Marshal(struct {
		Kind string `json:"kind"`
		Data any    `json:"data"`
	}{kind, data})
	if err != nil {
		t.Fatal(err)
	}
	t.Log("AUDIT " + string(b))
}

func auditNodes(n int, style string) map[string]any {
	m := make(map[string]any, n)
	rng := rand.New(rand.NewPCG(42, 54))
	for i := range n {
		var s string
		switch style {
		case "decimal":
			s = fmt.Sprintf("node-%d", i)
		case "padded":
			s = fmt.Sprintf("node-%04d", i)
		case "ip":
			s = fmt.Sprintf("10.%d.%d.%d:8080", i/65536, i/256%256, i%256)
		case "path":
			s = fmt.Sprintf("/hive/game/zone-1/node-%d", i)
		case "random":
			s = fmt.Sprintf("%016x-%016x", rng.Uint64(), rng.Uint64())
		default:
			panic(style)
		}
		m[s] = i
	}
	return m
}

func auditNames(m map[string]any) []string {
	a := make([]string, 0, len(m))
	for k := range m {
		a = append(a, k)
	}
	slices.Sort(a)
	return a
}

// Same FNV-1 byte stream, without constructing Salt+key+Salt on the heap.
func auditFNV(parts ...string) uint32 {
	h := uint32(2166136261)
	for _, s := range parts {
		for i := range len(s) {
			h = h*16777619 ^ uint32(s[i])
		}
	}
	return h
}

type auditCompact struct {
	points []uint64 // high 32 bits: hash, low 32 bits: sorted owner index
	values []any
}

// Sorted packed pairs preserve the original lexicographic collision winner.
// In-place dedup keeps Len and every interval endpoint identical to legacy.
func auditNewCompact(m map[string]any, replicas int) *auditCompact {
	names := auditNames(m)
	r := &auditCompact{points: make([]uint64, 0, len(m)*replicas), values: make([]any, len(m))}
	var scratch [32]byte
	for id, name := range names {
		r.values[id] = m[name]
		for i := range replicas {
			suffix := strconv.AppendInt(scratch[:0], int64(i*replicas), 10)
			h := auditFNV(Salt, name, string(suffix))
			r.points = append(r.points, uint64(h)<<32|uint64(id))
		}
	}
	slices.Sort(r.points)
	out := r.points[:0]
	for _, p := range r.points {
		if len(out) == 0 || out[len(out)-1]>>32 != p>>32 {
			out = append(out, p)
		}
	}
	r.points = out
	return r
}

func (r *auditCompact) pickHash(h uint32) any {
	if len(r.points) == 0 {
		return nil
	}
	i := sort.Search(len(r.points), func(i int) bool { return uint32(r.points[i]>>32) >= h })
	if i == len(r.points) {
		i = 0
	}
	return r.values[uint32(r.points[i])]
}
func (r *auditCompact) PickByKey(key string) any { return r.pickHash(auditFNV(Salt, key, Salt)) }

type auditSplit struct {
	hashes []uint32
	owners []uint16
	values []any
}

func auditNewSplit(m map[string]any, replicas int) *auditSplit {
	if len(m) > 65536 {
		panic("uint16 owner index overflow")
	}
	c := auditNewCompact(m, replicas)
	r := &auditSplit{make([]uint32, len(c.points)), make([]uint16, len(c.points)), c.values}
	for i, p := range c.points {
		r.hashes[i], r.owners[i] = uint32(p>>32), uint16(p)
	}
	return r
}
func (r *auditSplit) PickByKey(key string) any {
	if len(r.hashes) == 0 {
		return nil
	}
	h := auditFNV(Salt, key, Salt)
	i := sort.Search(len(r.hashes), func(i int) bool { return r.hashes[i] >= h })
	if i == len(r.hashes) {
		i = 0
	}
	return r.values[r.owners[i]]
}

// Quality-only variants separate serialization defects from hash quality.
func auditVariant(m map[string]any, replicas int, mode string) *auditLegacyRing {
	if mode == "legacy" {
		return auditNewLegacy(m, replicas)
	}
	r := &auditLegacyRing{ringMap: make(map[int]any, len(m)*replicas)}
	for _, name := range auditNames(m) {
		for i := range replicas {
			s := Salt + name + strconv.Itoa(i*replicas)
			if strings.Contains(mode, "framed") {
				s = Salt + strconv.Itoa(len(name)) + ":" + name + ":" + strconv.Itoa(i)
			}
			h := auditLegacyHash(s)
			if strings.HasPrefix(mode, "xxh") {
				h = int(uint32(xxhash.Sum64String(s)))
			}
			if _, ok := r.ringMap[h]; !ok {
				r.ringMap[h] = m[name]
				r.keys = append(r.keys, h)
			}
		}
	}
	sort.Ints(r.keys)
	return r
}

type auditStats struct{ CV, MinMean, MaxMean float64 }

func auditDescribe(v []float64) auditStats {
	var total float64
	for _, x := range v {
		total += x
	}
	mean := total / float64(len(v))
	s := auditStats{MinMean: math.Inf(1)}
	for _, x := range v {
		ratio := x / mean
		s.CV += (ratio - 1) * (ratio - 1)
		s.MinMean = math.Min(s.MinMean, ratio)
		s.MaxMean = math.Max(s.MaxMean, ratio)
	}
	s.CV = math.Sqrt(s.CV / float64(len(v)))
	return s
}
func auditShares(r *auditLegacyRing, n int) []float64 {
	v := make([]float64, n)
	if len(r.keys) == 0 {
		return v
	}
	prev := uint32(r.keys[len(r.keys)-1])
	for _, k := range r.keys {
		h := uint32(k)
		v[r.ringMap[k].(int)] += float64(h - prev)
		prev = h
	}
	if len(r.keys) == 1 {
		v[r.ringMap[r.keys[0]].(int)] = math.Exp2(32)
	}
	return v
}
func auditPickHash(r *auditLegacyRing, h uint32) any {
	i := sort.Search(len(r.keys), func(i int) bool { return uint32(r.keys[i]) >= h })
	if i == len(r.keys) {
		i = 0
	}
	return r.ringMap[r.keys[i]]
}

func TestAuditDistribution(t *testing.T) {
	for _, style := range []string{"decimal", "padded", "ip", "path", "random"} {
		for _, n := range []int{10, 100, 1000} {
			for _, replicas := range []int{100, 160, 256, 1000} {
				for _, mode := range []string{"legacy", "fnv-framed", "xxh-legacy", "xxh-framed"} {
					r := auditVariant(auditNodes(n, style), replicas, mode)
					auditLog(t, "distribution", map[string]any{"style": style, "nodes": n, "replicas": replicas, "mode": mode, "points": r.Len(), "dropped": n*replicas - r.Len(), "ideal_cv": math.Sqrt(float64(n-1) / float64(n*replicas+1)), "arc": auditDescribe(auditShares(r, n))})
				}
			}
		}
	}
}

func TestAuditKeyWorkloads(t *testing.T) {
	const samples = 1000000
	for _, style := range []string{"decimal", "padded", "ip"} {
		for _, mode := range []string{"legacy", "fnv-framed", "xxh-framed"} {
			m := auditNodes(100, style)
			r := auditVariant(m, 1000, mode)
			for _, workload := range []string{"sequential", "random", "zipf"} {
				rng := rand.New(rand.NewPCG(42, 54))
				z := rand.NewZipf(rng, 1.2, 1, 99999)
				counts := make([]float64, len(m))
				for i := range samples {
					key := "user-" + strconv.Itoa(i)
					if workload == "random" {
						key = fmt.Sprintf("%016x%016x", rng.Uint64(), rng.Uint64())
					}
					if workload == "zipf" {
						key = "user-" + strconv.FormatUint(z.Uint64(), 10)
					}
					h := uint32(auditLegacyHash(Salt + key + Salt))
					if strings.HasPrefix(mode, "xxh") {
						h = uint32(xxhash.Sum64String(Salt + key + Salt))
					}
					counts[auditPickHash(r, h).(int)]++
				}
				auditLog(t, "workload", map[string]any{"style": style, "mode": mode, "workload": workload, "samples": samples, "stats": auditDescribe(counts)})
			}
		}
	}
}

func TestAuditEncodingAndPrefixCollision(t *testing.T) {
	a := Salt + "node-1" + strconv.Itoa(11*1000)
	b := Salt + "node-11" + strconv.Itoa(1*1000)
	if a != b {
		t.Fatal("bad ambiguity fixture")
	}
	r := auditNewLegacy(map[string]any{"node-1": 0, "node-11": 1}, 1000)
	auditLog(t, "ambiguous_encoding", map[string]any{"input": a, "points": r.Len(), "dropped": 2000 - r.Len(), "arc": auditDescribe(auditShares(r, 2))})
	seen := make(map[int]string)
	rng := rand.New(rand.NewPCG(42, 54))
	for attempts := 1; attempts <= 1000000; attempts++ {
		name := fmt.Sprintf("node-%016x", rng.Uint64())
		h := auditLegacyHash(Salt + name)
		if old, ok := seen[h]; ok && old != name {
			m := map[string]any{old: 0, name: 1}
			r := auditNewLegacy(m, 1000)
			shares := auditShares(r, 2)
			compact := auditNewCompact(m, 1000)
			for i, k := range r.keys {
				if uint32(compact.points[i]>>32) != uint32(k) || compact.values[uint32(compact.points[i])] != r.ringMap[k] {
					t.Fatal("prefix collision winner changed in compact ring")
				}
			}
			if shares[0] != 0 && shares[1] != 0 {
				t.Fatal("expected one completely shadowed node")
			}
			auditLog(t, "prefix_collision", map[string]any{"a": old, "b": name, "hash": h, "attempts": attempts, "points": r.Len(), "shares": shares})
			return
		}
		seen[h] = name
	}
	t.Fatal("deterministic prefix collision fixture not found")
}

func TestAuditEncodingCounts(t *testing.T) {
	for _, n := range []int{100, 1000} {
		m := auditNodes(n, "decimal")
		inputs := make(map[string]struct{}, n*1000)
		for k := range m {
			for i := range 1000 {
				inputs[Salt+k+strconv.Itoa(i*1000)] = struct{}{}
			}
		}
		r := auditNewLegacy(m, 1000)
		auditLog(t, "collision_causes", map[string]any{"nodes": n, "identical_inputs": n*1000 - len(inputs), "distinct_input_hash_collisions": len(inputs) - r.Len()})
	}
}

func TestAuditCompatibility(t *testing.T) {
	checked := 0
	for _, n := range []int{0, 1, 10, 100, 1000} {
		for _, style := range []string{"decimal", "ip", "random"} {
			m := auditNodes(n, style)
			r := auditNewLegacy(m, 1000)
			c := auditNewCompact(m, 1000)
			s := auditNewSplit(m, 1000)
			if len(c.points) != r.Len() || len(s.hashes) != r.Len() {
				t.Fatal("point count mismatch")
			}
			for i, k := range r.keys {
				if uint32(c.points[i]>>32) != uint32(k) || s.hashes[i] != uint32(k) || c.values[uint32(c.points[i])] != r.ringMap[k] || s.values[s.owners[i]] != r.ringMap[k] {
					t.Fatalf("point mismatch at %d", i)
				}
				for _, h := range []uint32{uint32(k), uint32(k) + 1, uint32(k) - 1} {
					if c.pickHash(h) != auditPickHash(r, h) {
						t.Fatal("boundary mismatch")
					}
					checked++
				}
			}
			for i := range 10000 {
				key := fmt.Sprintf("user-%d-%s", i, strings.Repeat("x", i%128))
				if c.PickByKey(key) != r.PickByKey(key) || s.PickByKey(key) != r.PickByKey(key) {
					t.Fatal("lookup mismatch")
				}
				checked++
			}
		}
	}
	auditLog(t, "compatibility", map[string]any{"checked": checked, "differences": 0})
}

// Exact changed mass of the uniform 32-bit key-hash space; no sampling error.
func auditChanged(a, b *auditLegacyRing, allowed func(any, any) bool) (changed, unwanted float64) {
	keys := append(slices.Clone(a.keys), b.keys...)
	sort.Ints(keys)
	keys = slices.Compact(keys)
	prev := uint32(keys[len(keys)-1])
	for _, k := range keys {
		h := uint32(k)
		weight := float64(h-prev) / math.Exp2(32)
		old, next := auditPickHash(a, h), auditPickHash(b, h)
		if old != next {
			changed += weight
			if allowed != nil && !allowed(old, next) {
				unwanted += weight
			}
		}
		prev = h
	}
	return
}

func TestAuditMigration(t *testing.T) {
	m := auditNodes(100, "decimal")
	a := auditNewLegacy(m, 1000)
	for _, replicas := range []int{100, 160, 256, 500} {
		b := auditNewLegacy(m, replicas)
		changed, _ := auditChanged(a, b, nil)
		auditLog(t, "replica_migration", map[string]any{"from": 1000, "to": replicas, "changed_hash_mass": changed})
	}
	m["node-100"] = 100
	b := auditNewLegacy(m, 1000)
	changed, unwanted := auditChanged(a, b, func(_, next any) bool { return next == 100 })
	if unwanted != 0 {
		t.Fatal("addition changed existing ownership")
	}
	auditLog(t, "add_node", map[string]any{"changed_hash_mass": changed, "unwanted_hash_mass": unwanted})
	delete(m, "node-50")
	c := auditNewLegacy(m, 1000)
	changed, unwanted = auditChanged(b, c, func(old, _ any) bool { return old == 50 })
	if unwanted != 0 {
		t.Fatal("removal changed surviving ownership")
	}
	auditLog(t, "remove_node", map[string]any{"changed_hash_mass": changed, "unwanted_hash_mass": unwanted})
	for _, mode := range []string{"fnv-framed", "xxh-framed"} {
		base := auditNodes(100, "decimal")
		r := auditVariant(base, 1000, mode)
		moved := 0
		for i := range 1000000 {
			key := "user-" + strconv.Itoa(i)
			h := uint32(auditLegacyHash(Salt + key + Salt))
			if strings.HasPrefix(mode, "xxh") {
				h = uint32(xxhash.Sum64String(Salt + key + Salt))
			}
			if a.PickByKey(key) != auditPickHash(r, h) {
				moved++
			}
		}
		auditLog(t, "algorithm_migration", map[string]any{"mode": mode, "moved_fraction": float64(moved) / 1000000})
	}
}

func auditScanBytes() uint64 {
	s := []metrics.Sample{{Name: "/gc/scan/heap:bytes"}}
	metrics.Read(s)
	return s[0].Value.Uint64()
}
func TestAuditMemory(t *testing.T) {
	auditLog(t, "environment", map[string]any{"go": runtime.Version(), "os": runtime.GOOS, "arch": runtime.GOARCH, "gomaxprocs": runtime.GOMAXPROCS(0), "int_bytes": unsafe.Sizeof(int(0)), "padded_struct_bytes": unsafe.Sizeof(struct {
		H uint32
		I uint16
	}{})})
	for _, n := range []int{10, 100, 1000} {
		m := auditNodes(n, "path")
		for _, variant := range []string{"legacy", "compact8", "split6"} {
			const copies = 5
			hold := make([]any, copies)
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			scanBefore := auditScanBytes()
			for i := range copies {
				switch variant {
				case "legacy":
					hold[i] = auditNewLegacy(m, 1000)
				case "compact8":
					hold[i] = auditNewCompact(m, 1000)
				case "split6":
					hold[i] = auditNewSplit(m, 1000)
				}
			}
			runtime.GC()
			runtime.ReadMemStats(&after)
			scanAfter := auditScanBytes()
			runtime.KeepAlive(hold)
			auditLog(t, "memory", map[string]any{"nodes": n, "variant": variant, "retained_bytes_per_ring": (int64(after.HeapAlloc) - int64(before.HeapAlloc)) / copies, "allocated_bytes_per_build": (after.TotalAlloc - before.TotalAlloc) / copies, "scannable_bytes_per_ring": (int64(scanAfter) - int64(scanBefore)) / copies})
		}
	}
}

// The generic package originally used FNV-1a/32 and node+"#"+ordinal.
type auditLegacyGeneric struct{ *auditLegacyRing }

func auditGenericHash(key string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return h.Sum32()
}
func auditNewLegacyGeneric(nodes map[string]any, replicas int) *auditLegacyGeneric {
	r := &auditLegacyRing{ringMap: make(map[int]any)}
	for _, name := range auditNames(nodes) {
		for i := range replicas {
			h := int(auditGenericHash(name + "#" + strconv.Itoa(i)))
			if _, exists := r.ringMap[h]; !exists {
				r.keys = append(r.keys, h)
				r.ringMap[h] = nodes[name]
			}
		}
	}
	sort.Ints(r.keys)
	return &auditLegacyGeneric{r}
}
func (r *auditLegacyGeneric) PickByKey(key string) any {
	return auditPickHash(r.auditLegacyRing, auditGenericHash(key))
}

func TestAuditGeneric(t *testing.T) {
	m := auditNodes(100, "decimal")
	for _, replicas := range []int{100, 1000} {
		r := auditNewLegacyGeneric(m, replicas)
		counts := make([]float64, len(m))
		for i := range 1000000 {
			v := r.PickByKey("user-" + strconv.Itoa(i))
			counts[v.(int)]++
		}
		auditLog(t, "generic", map[string]any{"nodes": 100, "replicas": replicas, "samples": 1000000, "stats": auditDescribe(counts)})
	}
	for _, replicas := range []int{-1, 0} {
		r := auditNewLegacy(m, replicas)
		auditLog(t, "invalid_replicas", map[string]any{"replicas": replicas, "points": r.Len(), "pick": r.PickByKey("test")})
	}
}

var auditSink any

func BenchmarkAuditBuild(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		m := auditNodes(n, "path")
		for _, variant := range []string{"legacy", "compact8", "split6"} {
			b.Run(fmt.Sprintf("n%d/%s", n, variant), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					switch variant {
					case "legacy":
						auditSink = auditNewLegacy(m, 1000)
					case "compact8":
						auditSink = auditNewCompact(m, 1000)
					case "split6":
						auditSink = auditNewSplit(m, 1000)
					}
				}
			})
		}
	}
}
func BenchmarkAuditLookup(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		m := auditNodes(n, "path")
		legacy, compact, split := auditNewLegacy(m, 1000), auditNewCompact(m, 1000), auditNewSplit(m, 1000)
		for _, keyLen := range []int{12, 36, 128} {
			keys := make([]string, 4096)
			rng := rand.New(rand.NewPCG(42, 54))
			for i := range keys {
				keys[i] = (fmt.Sprintf("%016x%016x", rng.Uint64(), rng.Uint64()) + strings.Repeat("x", 128))[:keyLen]
			}
			for _, v := range []struct {
				name string
				pick func(string) any
			}{{"legacy", legacy.PickByKey}, {"compact8", compact.PickByKey}, {"split6", split.PickByKey}} {
				b.Run(fmt.Sprintf("n%d/key%d/%s", n, keyLen, v.name), func(b *testing.B) {
					b.ReportAllocs()
					i := 0
					for b.Loop() {
						auditSink = v.pick(keys[i%len(keys)])
						i++
					}
				})
			}
		}
	}
}
