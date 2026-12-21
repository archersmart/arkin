package db

import "sync/atomic"

// MetricsRecorder receives low-overhead storage engine telemetry events.
// Implementations must be safe for concurrent use by multiple goroutines.
type MetricsRecorder interface {
	IncReadCacheHit(kind string)
	IncReadCacheMiss(kind string)
	IncWatchFanoutEvent(kind string, count int64)
	IncWatchDBFallback(kind string)
	IncDBQuery(kind, op string)
	AddCompactionRowsPurged(kind string, rows int64)
	AddCompactionBytesReclaimed(kind string, bytes int64)
}

// MetricsSnapshot is a point-in-time copy of AtomicMetrics counters.
type MetricsSnapshot struct {
	ReadCacheHits            int64
	ReadCacheMisses          int64
	WatchFanoutEvents        int64
	WatchDBFallbacks         int64
	DBQueries                int64
	CompactionRowsPurged     int64
	CompactionBytesReclaimed int64
}

// AtomicMetrics is a built-in lock-free MetricsRecorder backed by atomic counters.
type AtomicMetrics struct {
	ReadCacheHits            atomic.Int64
	ReadCacheMisses          atomic.Int64
	WatchFanoutEvents        atomic.Int64
	WatchDBFallbacks         atomic.Int64
	DBQueries                atomic.Int64
	CompactionRowsPurged     atomic.Int64
	CompactionBytesReclaimed atomic.Int64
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

func (m *AtomicMetrics) AddCompactionRowsPurged(_ string, rows int64) {
	if rows > 0 {
		m.CompactionRowsPurged.Add(rows)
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
		ReadCacheHits:            m.ReadCacheHits.Load(),
		ReadCacheMisses:          m.ReadCacheMisses.Load(),
		WatchFanoutEvents:        m.WatchFanoutEvents.Load(),
		WatchDBFallbacks:         m.WatchDBFallbacks.Load(),
		DBQueries:                m.DBQueries.Load(),
		CompactionRowsPurged:     m.CompactionRowsPurged.Load(),
		CompactionBytesReclaimed: m.CompactionBytesReclaimed.Load(),
	}
}
