//go:build ketama_audit

package hashring

import (
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

func TestAuditV2Distribution(t *testing.T) {
	for _, style := range []string{"decimal", "padded", "ip", "path", "random"} {
		for _, n := range []int{10, 100, 1000} {
			for _, replicas := range []int{100, 160, 256, 512, 1000} {
				r := NewConsistentHash(auditNodes(n, style), replicas)
				d := r.Diagnostics()
				shares := make([]float64, len(d.Owners))
				for i, node := range d.Owners {
					shares[i] = node.Share
				}
				auditLog(t, "v2_distribution", map[string]any{"style": style, "nodes": n, "replicas": replicas, "points": d.Points, "dropped": d.Collisions, "point_bytes": d.PointBytes, "algorithm": d.Algorithm, "fingerprint": d.Fingerprint, "ideal_cv": math.Sqrt(float64(n-1) / float64(n*replicas+1)), "arc": auditDescribe(shares)})
			}
		}
	}
}

func TestAuditV2KeyWorkloads(t *testing.T) {
	const samples = 1000000
	for _, style := range []string{"decimal", "padded", "ip"} {
		m := auditNodes(100, style)
		r := NewConsistentHash(m, DefaultReplicas)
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
				counts[r.PickByKey(key).(int)]++
			}
			auditLog(t, "v2_workload", map[string]any{"style": style, "replicas": DefaultReplicas, "workload": workload, "samples": samples, "stats": auditDescribe(counts)})
		}
	}
}

func TestAuditV2Memory(t *testing.T) {
	auditLog(t, "v2_environment", map[string]any{"go": runtime.Version(), "os": runtime.GOOS, "arch": runtime.GOARCH, "gomaxprocs": runtime.GOMAXPROCS(0), "default_replicas": DefaultReplicas})
	for _, n := range []int{10, 100, 1000} {
		m := auditNodes(n, "path")
		for _, variant := range []string{"legacy1000", "v2_1000", "v2_default"} {
			const copies = 5
			hold := make([]any, copies)
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			scanBefore := auditScanBytes()
			for i := range copies {
				switch variant {
				case "legacy1000":
					hold[i] = auditNewLegacy(m, 1000)
				case "v2_1000":
					hold[i] = NewConsistentHash(m, 1000)
				case "v2_default":
					hold[i] = NewConsistentHash(m, DefaultReplicas)
				}
			}
			runtime.GC()
			runtime.ReadMemStats(&after)
			scanAfter := auditScanBytes()
			runtime.KeepAlive(hold)
			auditLog(t, "v2_memory", map[string]any{"nodes": n, "variant": variant, "retained_bytes_per_ring": (int64(after.HeapAlloc) - int64(before.HeapAlloc)) / copies, "allocated_bytes_per_build": (after.TotalAlloc - before.TotalAlloc) / copies, "scannable_bytes_per_ring": (int64(scanAfter) - int64(scanBefore)) / copies})
		}
	}
}

func BenchmarkV2Build(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		m := auditNodes(n, "path")
		for _, variant := range []string{"legacy1000", "v2_1000", "v2_default"} {
			b.Run(fmt.Sprintf("n%d/%s", n, variant), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					switch variant {
					case "legacy1000":
						auditSink = auditNewLegacy(m, 1000)
					case "v2_1000":
						auditSink = NewConsistentHash(m, 1000)
					case "v2_default":
						auditSink = NewConsistentHash(m, DefaultReplicas)
					}
				}
			})
		}
	}
}

func BenchmarkV2Lookup(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		m := auditNodes(n, "path")
		old, full, current := auditNewLegacy(m, 1000), NewConsistentHash(m, 1000), NewConsistentHash(m, DefaultReplicas)
		for _, keyLen := range []int{12, 36, 128} {
			keys := make([]string, 4096)
			rng := rand.New(rand.NewPCG(42, 54))
			for i := range keys {
				keys[i] = (fmt.Sprintf("%016x%016x", rng.Uint64(), rng.Uint64()) + strings.Repeat("x", 128))[:keyLen]
			}
			for _, v := range []struct {
				name string
				pick func(string) any
			}{{"legacy1000", old.PickByKey}, {"v2_1000", full.PickByKey}, {"v2_default", current.PickByKey}} {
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

func BenchmarkV2Rebind(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		m := auditNodes(n, "path")
		r := NewConsistentHash(m, DefaultReplicas)
		b.Run(fmt.Sprintf("n%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				next, ok := r.Rebind(m, nil)
				if !ok {
					b.Fatal("same members not reused")
				}
				auditSink = next
			}
		})
	}
}
