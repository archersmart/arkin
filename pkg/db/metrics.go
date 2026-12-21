package db

import (
	"database/sql"
	"sync"
	"sync/atomic"
	"time"
)

const defaultSlowQueryThreshold = 200 * time.Millisecond

// MetricsRecorder receives low-overhead storage engine telemetry events.
// Implementations must be safe for concurrent use by multiple goroutines.
type MetricsRecorder interface {
	IncReadCacheHit(kind string)
	IncReadCacheMiss(kind string)
	IncWatchFanoutEvent(kind string, count int64)
	IncWatchDBFallback(kind string)
	IncDBQuery(kind, op string)
	RecordSlowQuery(table, op string, d time.Duration)
	RecordPoolWait(pool string, d time.Duration)
	AddCompactionRevisionsPurged(kind string, revisions int64)
	AddCompactionBytesReclaimed(kind string, bytes int64)
}

// MetricsSnapshot is a point-in-time copy of AtomicMetrics counters.
type MetricsSnapshot struct {
	ReadCacheHits             int64
	ReadCacheMisses           int64
	WatchFanoutEvents         int64
	WatchDBFallbacks          int64
	DBQueries                 int64
	SlowQueries               int64
	SlowQueryTotalDurationNS  int64
	PoolWaitCount             int64
	PoolWaitTotalDurationNS   int64
	CompactionRevisionsPurged int64
	CompactionBytesReclaimed  int64
}

// AtomicMetrics is a built-in lock-free MetricsRecorder backed by atomic counters.
type AtomicMetrics struct {
	ReadCacheHits             atomic.Int64
	ReadCacheMisses           atomic.Int64
	WatchFanoutEvents         atomic.Int64
	WatchDBFallbacks          atomic.Int64
	DBQueries                 atomic.Int64
	SlowQueries               atomic.Int64
	SlowQueryTotalDurationNS  atomic.Int64
	PoolWaitCount             atomic.Int64
	PoolWaitTotalDurationNS   atomic.Int64
	CompactionRevisionsPurged atomic.Int64
	CompactionBytesReclaimed  atomic.Int64
}

var _ MetricsRecorder = (*AtomicMetrics)(nil)

// NewAtomicMetrics constructs a new lock-free AtomicMetrics collector.
func NewAtomicMetrics() *AtomicMetrics {
	return &AtomicMetrics{}
}

func (m *AtomicMetrics) IncReadCacheHit(string) {
	m.ReadCacheHits.Add(1)
}

func (m *AtomicMetrics) IncReadCacheMiss(string) {
	m.ReadCacheMisses.Add(1)
}

func (m *AtomicMetrics) IncWatchFanoutEvent(_ string, count int64) {
	if count > 0 {
		m.WatchFanoutEvents.Add(count)
	}
}

func (m *AtomicMetrics) IncWatchDBFallback(string) {
	m.WatchDBFallbacks.Add(1)
}

func (m *AtomicMetrics) IncDBQuery(_, _ string) {
	m.DBQueries.Add(1)
}

func (m *AtomicMetrics) RecordSlowQuery(_, _ string, d time.Duration) {
	m.SlowQueries.Add(1)
	if d > 0 {
		m.SlowQueryTotalDurationNS.Add(int64(d))
	}
}

func (m *AtomicMetrics) RecordPoolWait(_ string, d time.Duration) {
	m.PoolWaitCount.Add(1)
	if d > 0 {
		m.PoolWaitTotalDurationNS.Add(int64(d))
	}
}

func (m *AtomicMetrics) AddCompactionRevisionsPurged(_ string, revisions int64) {
	if revisions > 0 {
		m.CompactionRevisionsPurged.Add(revisions)
	}
}

func (m *AtomicMetrics) AddCompactionBytesReclaimed(_ string, bytes int64) {
	if bytes > 0 {
		m.CompactionBytesReclaimed.Add(bytes)
	}
}

// Snapshot returns a point-in-time copy of all counters.
func (m *AtomicMetrics) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		ReadCacheHits:             m.ReadCacheHits.Load(),
		ReadCacheMisses:           m.ReadCacheMisses.Load(),
		WatchFanoutEvents:         m.WatchFanoutEvents.Load(),
		WatchDBFallbacks:          m.WatchDBFallbacks.Load(),
		DBQueries:                 m.DBQueries.Load(),
		SlowQueries:               m.SlowQueries.Load(),
		SlowQueryTotalDurationNS:  m.SlowQueryTotalDurationNS.Load(),
		PoolWaitCount:             m.PoolWaitCount.Load(),
		PoolWaitTotalDurationNS:   m.PoolWaitTotalDurationNS.Load(),
		CompactionRevisionsPurged: m.CompactionRevisionsPurged.Load(),
		CompactionBytesReclaimed:  m.CompactionBytesReclaimed.Load(),
	}
}

// poolWaitTracker reports incremental sql.DB connection pool wait deltas to a
// MetricsRecorder without double-counting across tables sharing the same pool.
type poolWaitTracker struct {
	mu           sync.Mutex
	lastCount    int64
	lastDuration time.Duration
}

func (t *poolWaitTracker) sample(sqlDB *sql.DB, pool string, metrics MetricsRecorder) {
	if t == nil || sqlDB == nil || metrics == nil {
		return
	}
	stats := sqlDB.Stats()
	t.mu.Lock()
	if stats.WaitCount <= t.lastCount {
		t.mu.Unlock()
		return
	}
	deltaCount := stats.WaitCount - t.lastCount
	deltaDur := stats.WaitDuration - t.lastDuration
	t.lastCount = stats.WaitCount
	t.lastDuration = stats.WaitDuration
	t.mu.Unlock()

	if deltaCount <= 0 {
		return
	}
	// Report once per observed wait delta with total wait duration so wait
	// count and cumulative wait duration both remain accurate.
	metrics.RecordPoolWait(pool, deltaDur)
	for i := int64(1); i < deltaCount; i++ {
		metrics.RecordPoolWait(pool, 0)
	}
}
