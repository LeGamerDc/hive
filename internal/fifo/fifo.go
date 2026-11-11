// Package fifo provides Queue, a growable FIFO ring buffer with a hard length
// limit. It backs the per-object mailboxes of standards/worker3, where most
// objects hold a handful of pending tasks but a few may briefly queue
// thousands.
//
// Queue allocates nothing until the first Push, grows by doubling up to its
// limit, and drops its backing array once it drains while holding more than
// the retained capacity. A worker that sees an occasional burst therefore does
// not keep the burst-sized array forever, and a worker with steady shallow
// traffic keeps a small array instead of reallocating on every task.
//
//	q := fifo.New[func()](1024, 64)
//	if !q.Push(task) {
//	    return errBusy // Len() == 1024
//	}
//	for {
//	    t, ok := q.Pop()
//	    if !ok {
//	        break
//	    }
//	    t()
//	}
//
// Queue is not safe for concurrent use; callers guard it with their own lock.
// The zero value has a limit of zero and rejects every Push; use New.
package fifo

// minCapacity is the size of the first allocation.
const minCapacity = 8

// Queue is a FIFO ring buffer whose length never exceeds its limit.
type Queue[T any] struct {
	buf    []T
	head   int // index of the oldest element in buf
	n      int // number of elements
	limit  int // maximum number of elements
	retain int // capacity kept when the queue drains
}

// New returns an empty Queue that holds at most limit elements and keeps a
// backing array of at most retain slots once it drains. A non-positive limit
// produces a queue that rejects every Push; a negative retain is treated as 0.
func New[T any](limit, retain int) Queue[T] {
	return Queue[T]{limit: max(limit, 0), retain: max(retain, 0)}
}

// Len returns the number of queued elements.
func (q *Queue[T]) Len() int { return q.n }

// Cap returns the length of the backing array, 0 when nothing is allocated.
func (q *Queue[T]) Cap() int { return len(q.buf) }

// Limit returns the maximum number of elements the queue accepts.
func (q *Queue[T]) Limit() int { return q.limit }

// Full reports whether Push would be rejected.
func (q *Queue[T]) Full() bool { return q.n >= q.limit }

// Push appends v and reports whether it was accepted. It returns false
// without modifying the queue when Len() == Limit().
func (q *Queue[T]) Push(v T) bool {
	if q.n >= q.limit {
		return false
	}
	if q.n == len(q.buf) {
		q.grow()
	}
	q.buf[q.index(q.n)] = v
	q.n++
	return true
}

// Pop removes and returns the oldest element. ok is false when the queue is
// empty. The vacated slot is zeroed so the queue does not pin the element.
func (q *Queue[T]) Pop() (v T, ok bool) {
	if q.n == 0 {
		return v, false
	}
	var zero T
	v = q.buf[q.head]
	q.buf[q.head] = zero
	q.n--
	if q.n == 0 {
		q.head = 0
		if len(q.buf) > q.retain {
			q.buf = nil
		}
		return v, true
	}
	q.head++
	if q.head == len(q.buf) {
		q.head = 0
	}
	return v, true
}

// index maps a logical offset from head to a position in buf.
func (q *Queue[T]) index(offset int) int {
	i := q.head + offset
	if i >= len(q.buf) {
		i -= len(q.buf)
	}
	return i
}

// grow reallocates buf with roughly double the capacity, capped at limit, and
// moves the elements to the front so head becomes 0.
func (q *Queue[T]) grow() {
	newCap := max(len(q.buf)*2, minCapacity)
	newCap = min(newCap, q.limit)
	buf := make([]T, newCap)
	if q.n > 0 {
		k := copy(buf, q.buf[q.head:])
		copy(buf[k:], q.buf[:q.head])
	}
	q.buf = buf
	q.head = 0
}
