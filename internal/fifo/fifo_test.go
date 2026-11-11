package fifo

import (
	"math/rand"
	"testing"
)

func TestQueueZeroValueRejects(t *testing.T) {
	var q Queue[int]
	if q.Push(1) {
		t.Fatal("zero value must reject Push")
	}
	if _, ok := q.Pop(); ok {
		t.Fatal("zero value must be empty")
	}
}

func TestQueueNoAllocationUntilPush(t *testing.T) {
	q := New[int](16, 8)
	if q.Cap() != 0 {
		t.Fatalf("cap = %d, want 0", q.Cap())
	}
	q.Push(1)
	if q.Cap() != minCapacity {
		t.Fatalf("cap = %d, want %d", q.Cap(), minCapacity)
	}
}

func TestQueueFIFOAcrossWrapAndGrowth(t *testing.T) {
	q := New[int](100, 0)
	next, want := 0, 0
	// Interleave pushes and pops so head wraps before each growth.
	for round := range 50 {
		for range round%7 + 1 {
			if !q.Push(next) {
				t.Fatalf("push %d rejected at len %d", next, q.Len())
			}
			next++
		}
		for range round%5 + 1 {
			v, ok := q.Pop()
			if !ok {
				break
			}
			if v != want {
				t.Fatalf("pop = %d, want %d", v, want)
			}
			want++
		}
	}
	for {
		v, ok := q.Pop()
		if !ok {
			break
		}
		if v != want {
			t.Fatalf("pop = %d, want %d", v, want)
		}
		want++
	}
	if want != next {
		t.Fatalf("popped %d elements, pushed %d", want, next)
	}
}

func TestQueueLimit(t *testing.T) {
	q := New[int](10, 0)
	for i := range 10 {
		if !q.Push(i) {
			t.Fatalf("push %d rejected", i)
		}
	}
	if !q.Full() {
		t.Fatal("queue should be full")
	}
	if q.Push(10) {
		t.Fatal("push beyond limit accepted")
	}
	if q.Cap() != 10 {
		t.Fatalf("cap = %d, want capped at limit 10", q.Cap())
	}
	if v, _ := q.Pop(); v != 0 {
		t.Fatalf("pop = %d, want 0", v)
	}
	if !q.Push(10) {
		t.Fatal("push after pop rejected")
	}
}

func TestQueueReleaseOnDrain(t *testing.T) {
	q := New[int](1024, 16)
	for i := range 100 {
		q.Push(i)
	}
	if q.Cap() < 100 {
		t.Fatalf("cap = %d, want >= 100", q.Cap())
	}
	for range 100 {
		q.Pop()
	}
	if q.Cap() != 0 {
		t.Fatalf("cap = %d after drain, want released", q.Cap())
	}

	// A small array within retain survives draining.
	for i := range 10 {
		q.Push(i)
	}
	for range 10 {
		q.Pop()
	}
	if q.Cap() != 16 {
		t.Fatalf("cap = %d, want retained 16", q.Cap())
	}
}

func TestQueuePopZeroesSlot(t *testing.T) {
	q := New[*int](4, 4)
	v := new(int)
	q.Push(v)
	q.Push(new(int))
	q.Pop()
	if q.buf[0] != nil {
		t.Fatal("popped slot still references the element")
	}
}

func TestQueueRandomAgainstSlice(t *testing.T) {
	r := rand.New(rand.NewSource(1)) //nolint:gosec // deterministic test data
	q := New[int](37, 9)
	var ref []int
	for i := range 20000 {
		if r.Intn(3) != 0 {
			ok := q.Push(i)
			if ok != (len(ref) < 37) {
				t.Fatalf("push accepted=%v with ref len %d", ok, len(ref))
			}
			if ok {
				ref = append(ref, i)
			}
		} else {
			v, ok := q.Pop()
			if ok != (len(ref) > 0) {
				t.Fatalf("pop ok=%v with ref len %d", ok, len(ref))
			}
			if ok {
				if v != ref[0] {
					t.Fatalf("pop = %d, want %d", v, ref[0])
				}
				ref = ref[1:]
			}
		}
		if q.Len() != len(ref) {
			t.Fatalf("len = %d, want %d", q.Len(), len(ref))
		}
		if q.Cap() > q.Limit() {
			t.Fatalf("cap %d exceeds limit %d", q.Cap(), q.Limit())
		}
	}
}

func BenchmarkQueuePushPop(b *testing.B) {
	q := New[int](1024, 64)
	for i := 0; b.Loop(); i++ {
		q.Push(i)
		q.Pop()
	}
}
