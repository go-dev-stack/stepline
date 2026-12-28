package stepline

import (
	"slices"
	"sync"
	"time"
)

const (
	// Compaction starts only above this many dead entries (tickets that left).
	compactDeadFloor = 1024
	// Compaction moves to a smaller slice when cap is above this many times the live tickets.
	compactShrinkCapFactor = 4
	// A slice with cap at or below this is never replaced by a smaller one.
	compactShrinkCapFloor = 1024
)

type registry struct {
	mu       sync.Mutex
	queued   []*ticket
	pending  []*ticket
	head     int
	live     int
	draining bool
	drained  chan struct{}
	interval time.Duration
}

func (r *registry) registerPending() *ticket {
	t := &ticket{}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.pending = append(r.pending, t)

	return t
}

func (r *registry) removePending(t *ticket) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.removePendingLocked(t)
	r.checkDrainedLocked()
}

func (r *registry) removePendingLocked(t *ticket) {
	for i, p := range r.pending {
		if p == t {
			r.pending = append(r.pending[:i], r.pending[i+1:]...)

			return
		}
	}
}

// promote runs when the enqueue reply arrives. The ticket gets its number.
//
// Cancel events that came while the reply was in flight wait in the backlog.
// Those that happened after the enqueue are counted here: each cancelled
// ticket with a smaller number takes one interval off the wait.
//
// mustWait true means that timer's started and registry.remove must be called later.
// False result means that ticket already fired and timer was never started.
func (r *registry) promote(t *ticket, reply EnqueueResult) (mustWait bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.removePendingLocked(t)

	t.number = reply.Ticket
	t.replyVersion = reply.Version

	var applied int64

	for _, ev := range t.backlog {
		if ev.Version <= reply.Version {
			continue
		}

		below, _ := slices.BinarySearch(ev.Tickets, reply.Ticket)

		applied += int64(below)
	}

	t.backlog = nil

	wait := reply.Wait - time.Duration(applied)*r.interval

	if wait <= 0 {
		r.checkDrainedLocked()

		return false
	}

	t.dueAt = time.Now().Add(wait)
	t.timer = time.NewTimer(wait)
	r.insertLocked(t)

	return true
}

func (r *registry) insertLocked(t *ticket) {
	i := len(r.queued)

	for i > r.head {
		c := r.queued[i-1]

		if c == nil {
			i--

			continue
		}

		if c.number < t.number {
			break
		}

		i--
	}

	r.queued = append(r.queued, nil)

	for k := len(r.queued) - 1; k > i; k-- {
		r.queued[k] = r.queued[k-1]

		if r.queued[k] != nil {
			r.queued[k].idx = k
		}
	}

	r.queued[i] = t
	t.idx = i
	r.live++
}

func (r *registry) remove(t *ticket) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if t.idx < len(r.queued) && r.queued[t.idx] == t {
		r.queued[t.idx] = nil

		if t.idx == r.head {
			r.head++

			for r.head < len(r.queued) && r.queued[r.head] == nil {
				r.head++
			}
		}

		r.live--

		r.compactLocked()
		r.checkDrainedLocked()
	}
}

func (r *registry) checkDrainedLocked() {
	if r.draining && r.live == 0 && len(r.pending) == 0 {
		close(r.drained)

		r.draining = false
	}
}

func (r *registry) beginDrain() chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.live == 0 && len(r.pending) == 0 {
		return nil
	}

	r.draining = true
	r.drained = make(chan struct{})

	return r.drained
}

func (r *registry) compactLocked() {
	dead := len(r.queued) - r.live

	if dead <= r.live || dead <= compactDeadFloor {
		return
	}

	if cap(r.queued) > compactShrinkCapFactor*r.live && cap(r.queued) > compactShrinkCapFloor {
		r.compactIntoNewSliceLocked()
	} else {
		r.compactInPlaceLocked()
	}

	r.head = 0
}

func (r *registry) compactIntoNewSliceLocked() {
	fresh := make([]*ticket, r.live)
	w := 0

	for i := r.head; i < len(r.queued); i++ {
		if t := r.queued[i]; t != nil {
			fresh[w] = t
			t.idx = w
			w++
		}
	}

	r.queued = fresh
}

func (r *registry) compactInPlaceLocked() {
	w := 0

	for i := r.head; i < len(r.queued); i++ {
		if t := r.queued[i]; t != nil {
			r.queued[w] = t
			t.idx = w
			w++
		}
	}

	clear(r.queued[w:])

	r.queued = r.queued[:w]
}

func (r *registry) applyCancel(ev *CancelEvent) (notified, skipped int) {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := time.Now()
	j := 0
	n := len(ev.Tickets)

	for i := r.head; i < len(r.queued); i++ {
		t := r.queued[i]

		if t == nil {
			continue
		}

		for j < n && ev.Tickets[j] < t.number {
			j++
		}

		if j > 0 && t.replyVersion < ev.Version {
			t.dueAt = t.dueAt.Add(-time.Duration(j) * r.interval)
			t.timer.Reset(t.dueAt.Sub(now))

			notified++
		} else {
			skipped++
		}
	}

	for _, p := range r.pending {
		p.backlog = append(p.backlog, ev)
	}

	return notified, skipped
}

func (r *registry) drainNumbers() []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()

	nums := make([]int64, 0, r.live)

	for i := r.head; i < len(r.queued); i++ {
		if t := r.queued[i]; t != nil {
			nums = append(nums, t.number)
		}
	}

	r.queued = nil
	r.pending = nil
	r.head = 0
	r.live = 0

	return nums
}
