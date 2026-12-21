package db

import (
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type prometheusCollector struct {
	metrics *AtomicMetrics

	readCacheHits              *prometheus.Desc
	readCacheMisses            *prometheus.Desc
	watchFanoutEvents          *prometheus.Desc
	watchDBFallbacks           *prometheus.Desc
	dbQueries                  *prometheus.Desc
	dbSlowQueries              *prometheus.Desc
	dbSlowQueryDurationSeconds *prometheus.Desc
	dbPoolWaitCount            *prometheus.Desc
	dbPoolWaitDurationSeconds  *prometheus.Desc
	compactionRevisionsPurged  *prometheus.Desc
	compactionBytesReclaimed   *prometheus.Desc
}

// NewPrometheusCollector returns an opt-in prometheus.Collector that exposes
// storage engine counters from AtomicMetrics under the given metric namespace
// (defaulting to "arkin" when empty).
func NewPrometheusCollector(m *AtomicMetrics, namespace string) prometheus.Collector {
	ns := strings.TrimSpace(namespace)
	if ns == "" {
		ns = "arkin"
	}
	return &prometheusCollector{
		metrics: m,
		readCacheHits: prometheus.NewDesc(
			prometheus.BuildFQName(ns, "read_cache", "hits_total"),
			"Total number of Read Cache hits.",
			nil, nil,
		),
		readCacheMisses: prometheus.NewDesc(
			prometheus.BuildFQName(ns, "read_cache", "misses_total"),
			"Total number of Read Cache misses.",
			nil, nil,
		),
		watchFanoutEvents: prometheus.NewDesc(
			prometheus.BuildFQName(ns, "watch", "fanout_events_total"),
			"Total number of Watch Stream events fanned out from the in-memory ring buffer.",
			nil, nil,
		),
		watchDBFallbacks: prometheus.NewDesc(
			prometheus.BuildFQName(ns, "watch", "db_fallbacks_total"),
			"Total number of Watch Stream fallbacks to database listafter queries.",
			nil, nil,
		),
		dbQueries: prometheus.NewDesc(
			prometheus.BuildFQName(ns, "db", "queries_total"),
			"Total number of storage database queries executed.",
			nil, nil,
		),
		dbSlowQueries: prometheus.NewDesc(
			prometheus.BuildFQName(ns, "db", "slow_queries_total"),
			"Total number of storage database queries exceeding the slow query threshold.",
			nil, nil,
		),
		dbSlowQueryDurationSeconds: prometheus.NewDesc(
			prometheus.BuildFQName(ns, "db", "slow_query_duration_seconds_total"),
			"Cumulative duration in seconds of slow storage database queries.",
			nil, nil,
		),
		dbPoolWaitCount: prometheus.NewDesc(
			prometheus.BuildFQName(ns, "db", "pool_wait_count_total"),
			"Total number of connection pool wait events observed.",
			nil, nil,
		),
		dbPoolWaitDurationSeconds: prometheus.NewDesc(
			prometheus.BuildFQName(ns, "db", "pool_wait_duration_seconds_total"),
			"Cumulative duration in seconds spent waiting for database pool connections.",
			nil, nil,
		),
		compactionRevisionsPurged: prometheus.NewDesc(
			prometheus.BuildFQName(ns, "compaction", "revisions_purged_total"),
			"Total number of historical or expired Revisions purged by compaction and retention.",
			nil, nil,
		),
		compactionBytesReclaimed: prometheus.NewDesc(
			prometheus.BuildFQName(ns, "compaction", "bytes_reclaimed_total"),
			"Total payload bytes reclaimed by compaction and retention.",
			nil, nil,
		),
	}
}

func (c *prometheusCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.readCacheHits
	ch <- c.readCacheMisses
	ch <- c.watchFanoutEvents
	ch <- c.watchDBFallbacks
	ch <- c.dbQueries
	ch <- c.dbSlowQueries
	ch <- c.dbSlowQueryDurationSeconds
	ch <- c.dbPoolWaitCount
	ch <- c.dbPoolWaitDurationSeconds
	ch <- c.compactionRevisionsPurged
	ch <- c.compactionBytesReclaimed
}

func (c *prometheusCollector) Collect(ch chan<- prometheus.Metric) {
	if c.metrics == nil {
		return
	}
	snap := c.metrics.Snapshot()
	ch <- prometheus.MustNewConstMetric(c.readCacheHits, prometheus.CounterValue, float64(snap.ReadCacheHits))
	ch <- prometheus.MustNewConstMetric(c.readCacheMisses, prometheus.CounterValue, float64(snap.ReadCacheMisses))
	ch <- prometheus.MustNewConstMetric(c.watchFanoutEvents, prometheus.CounterValue, float64(snap.WatchFanoutEvents))
	ch <- prometheus.MustNewConstMetric(c.watchDBFallbacks, prometheus.CounterValue, float64(snap.WatchDBFallbacks))
	ch <- prometheus.MustNewConstMetric(c.dbQueries, prometheus.CounterValue, float64(snap.DBQueries))
	ch <- prometheus.MustNewConstMetric(c.dbSlowQueries, prometheus.CounterValue, float64(snap.SlowQueries))
	ch <- prometheus.MustNewConstMetric(c.dbSlowQueryDurationSeconds, prometheus.CounterValue, time.Duration(snap.SlowQueryTotalDurationNS).Seconds())
	ch <- prometheus.MustNewConstMetric(c.dbPoolWaitCount, prometheus.CounterValue, float64(snap.PoolWaitCount))
	ch <- prometheus.MustNewConstMetric(c.dbPoolWaitDurationSeconds, prometheus.CounterValue, time.Duration(snap.PoolWaitTotalDurationNS).Seconds())
	ch <- prometheus.MustNewConstMetric(c.compactionRevisionsPurged, prometheus.CounterValue, float64(snap.CompactionRevisionsPurged))
	ch <- prometheus.MustNewConstMetric(c.compactionBytesReclaimed, prometheus.CounterValue, float64(snap.CompactionBytesReclaimed))
}
