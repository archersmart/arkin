package db

import (
	"sync"

	"k8s.io/apimachinery/pkg/watch"
)

type ringEntry struct {
	rev       int64
	namespace string
	name      string
	event     watch.Event
}

// watchRing is a fixed-capacity per-table circular buffer of committed
// Revision events ordered strictly by Revision Number.
type watchRing struct {
	mu          sync.RWMutex
	entries     []ringEntry
	start       int
	count       int
	initialized bool
	baseRev     int64
	headRev     int64
}

func newWatchRing(capacity int) *watchRing {
	if capacity <= 0 {
		capacity = defaultWatchRingSize
	}
	return &watchRing{
		entries: make([]ringEntry, capacity),
	}
}

// Seed initializes the ring's watermark to rev if no writes or seeds have been
// recorded yet, allowing idle watchers to park with 0 DB queries.
func (r *watchRing) Seed(rev int64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.initialized {
		r.initialized = true
		r.baseRev = rev
		r.headRev = rev
		r.start = 0
		r.count = 0
	}
}

// Push appends a committed Revision event to the ring buffer. If a Revision
// Number gap is detected (for example due to an external write), the ring
// resets its continuity watermark so lagged consumers fall back to DB.
func (r *watchRing) Push(entry ringEntry) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	if !r.initialized {
		r.initialized = true
		r.baseRev = entry.rev - 1
		r.headRev = entry.rev
		r.start = 0
		r.count = 0
		r.appendLocked(entry)
		return
	}

	if entry.rev <= r.headRev {
		return
	}

	if entry.rev == r.headRev+1 {
		r.appendLocked(entry)
		r.headRev = entry.rev
		return
	}

	// Discontinuity: reset ring so watchers behind entry.rev-1 catch up from DB.
	r.baseRev = entry.rev - 1
	r.headRev = entry.rev
	r.start = 0
	r.count = 0
	r.appendLocked(entry)
}

// PushSynced appends a batch of revisions loaded from DB via listafter(since)
// without breaking continuity for consumers at or above baseRev.
func (r *watchRing) PushSynced(since int64, entries []ringEntry, listID int64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	if !r.initialized {
		r.initialized = true
		r.baseRev = since
		r.headRev = since
		r.start = 0
		r.count = 0
	} else if since > r.headRev {
		r.baseRev = since
		r.headRev = since
		r.start = 0
		r.count = 0
	}

	for _, entry := range entries {
		if entry.rev <= r.headRev {
			continue
		}
		r.appendLocked(entry)
		r.headRev = entry.rev
	}

	if listID > r.headRev {
		r.headRev = listID
	}
}

// Reset discards buffered entries and advances the continuity watermark to rev,
// forcing any lagged consumer to fall back to DB (and receive 410 Gone if compacted).
func (r *watchRing) Reset(rev int64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.initialized = true
	r.baseRev = rev
	r.headRev = rev
	r.start = 0
	r.count = 0
}

// HeadRev reports the latest Revision Number known to the ring.
func (r *watchRing) HeadRev() (int64, bool) {
	if r == nil {
		return 0, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.headRev, r.initialized
}

// ReadAfter returns all buffered Revision events strictly newer than cursor.
// It returns ok=false when the ring does not cover cursor and the caller must
// fall back to DB listafter.
func (r *watchRing) ReadAfter(cursor int64) ([]ringEntry, int64, bool) {
	if r == nil {
		return nil, 0, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()

	if !r.initialized || cursor < r.baseRev || cursor > r.headRev {
		return nil, r.headRev, false
	}
	if cursor == r.headRev || r.count == 0 {
		return nil, r.headRev, true
	}

	// Binary search for the first entry with rev > cursor.
	capLen := len(r.entries)
	lo, hi := 0, r.count
	for lo < hi {
		mid := lo + (hi-lo)/2
		if r.entries[(r.start+mid)%capLen].rev <= cursor {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= r.count {
		return nil, r.headRev, true
	}

	out := make([]ringEntry, r.count-lo)
	for i := lo; i < r.count; i++ {
		out[i-lo] = r.entries[(r.start+i)%capLen]
	}
	return out, r.headRev, true
}

func (r *watchRing) appendLocked(entry ringEntry) {
	capLen := len(r.entries)
	if capLen == 0 {
		r.baseRev = entry.rev
		return
	}
	if r.count < capLen {
		r.entries[(r.start+r.count)%capLen] = entry
		r.count++
		return
	}
	evicted := r.entries[r.start]
	r.baseRev = evicted.rev
	r.entries[r.start] = entry
	r.start = (r.start + 1) % capLen
}
