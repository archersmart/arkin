package db

import "time"

const (
	defaultReaderPoolSize    = 4
	defaultWatchRingSize     = 1024
	defaultSQLiteBusyTimeout = 30 * time.Second
	defaultSQLiteCacheSizeKB = -16000
)

// SQLitePragmas configures SQLite WAL and connection pragmas applied by NewFactory.
type SQLitePragmas struct {
	// BusyTimeout sets PRAGMA busy_timeout. Defaults to 30s when <= 0.
	BusyTimeout time.Duration
	// CacheSizeKB sets PRAGMA cache_size. Negative values specify KiB
	// (default -16000 for ~16 MiB); positive values specify page count.
	CacheSizeKB int
	// TempStoreMemory sets PRAGMA temp_store = MEMORY when true. Defaults to true.
	TempStoreMemory bool
	// Synchronous optionally sets PRAGMA synchronous ("NORMAL", "FULL", "EXTRA").
	// Empty leaves SQLite's default untouched. Unsafe values such as "OFF" are rejected.
	Synchronous string
}

func defaultSQLitePragmas() SQLitePragmas {
	return SQLitePragmas{
		BusyTimeout:     defaultSQLiteBusyTimeout,
		CacheSizeKB:     defaultSQLiteCacheSizeKB,
		TempStoreMemory: true,
	}
}

// FactoryOption configures optional behavior of a Factory created by NewFactory.
type FactoryOption func(*factoryOptions)

type factoryOptions struct {
	disableReaderPool  bool
	readerPoolSize     int
	watchRingSize      int
	compactionInterval time.Duration
	disableCompaction  bool
	sqlitePragmas      SQLitePragmas
	sqlitePragmasSet   bool
	metrics            MetricsRecorder
	slowQueryThreshold time.Duration
	readCache          ReadCacheOptions
	fieldIndexes       map[string][]FieldIndexSpec
	retentionPolicies  map[string]RetentionPolicy
}

func defaultFactoryOptions() factoryOptions {
	return factoryOptions{
		readerPoolSize:     defaultReaderPoolSize,
		watchRingSize:      defaultWatchRingSize,
		compactionInterval: compactionInterval,
		sqlitePragmas:      defaultSQLitePragmas(),
		slowQueryThreshold: defaultSlowQueryThreshold,
	}
}

// WithSQLitePragmas configures SQLite connection pragmas (busy_timeout,
// cache_size, temp_store, and optional synchronous mode).
func WithSQLitePragmas(pragmas SQLitePragmas) FactoryOption {
	if pragmas.BusyTimeout <= 0 {
		pragmas.BusyTimeout = defaultSQLiteBusyTimeout
	}
	if pragmas.CacheSizeKB == 0 {
		pragmas.CacheSizeKB = defaultSQLiteCacheSizeKB
	}
	return func(o *factoryOptions) {
		o.sqlitePragmas = pragmas
		o.sqlitePragmasSet = true
	}
}

// WithDisableReaderPool disables the independent SQLite WAL read-only pool so
// reads and writes share Factory.SQLDB.
func WithDisableReaderPool() FactoryOption {
	return func(o *factoryOptions) {
		o.disableReaderPool = true
	}
}

// WithReaderPoolSize sets the maximum number of open connections in the
// independent SQLite WAL read-only pool. Non-positive values are ignored.
func WithReaderPoolSize(n int) FactoryOption {
	return func(o *factoryOptions) {
		if n > 0 {
			o.readerPoolSize = n
		}
	}
}

// WithWatchRingSize sets the per-table in-memory watch ring buffer capacity.
// Non-positive values are ignored.
func WithWatchRingSize(n int) FactoryOption {
	return func(o *factoryOptions) {
		if n > 0 {
			o.watchRingSize = n
		}
	}
}

// WithCompactionInterval configures the cadence of the unified Factory
// compaction scheduler. Non-positive values are ignored.
func WithCompactionInterval(d time.Duration) FactoryOption {
	return func(o *factoryOptions) {
		if d > 0 {
			o.compactionInterval = d
		}
	}
}

// WithDisableCompaction disables the background compaction scheduler on the Factory.
func WithDisableCompaction() FactoryOption {
	return func(o *factoryOptions) {
		o.disableCompaction = true
	}
}

// WithMetrics attaches an opt-in MetricsRecorder to the Factory.
// Passing nil leaves metrics disabled with zero overhead.
func WithMetrics(collector MetricsRecorder) FactoryOption {
	return func(o *factoryOptions) {
		o.metrics = collector
	}
}

// WithSlowQueryThreshold configures the duration threshold above which database
// operations are reported to MetricsRecorder.RecordSlowQuery. Non-positive
// values are ignored. Has zero overhead when metrics are disabled.
func WithSlowQueryThreshold(d time.Duration) FactoryOption {
	return func(o *factoryOptions) {
		if d > 0 {
			o.slowQueryThreshold = d
		}
	}
}

// WithReadCache configures the opt-in per-Kind write-through Read Cache (ADR-0002).
// By default Read Cache is disabled so direct-SQL writes never observe stale state.
func WithReadCache(opts ReadCacheOptions) FactoryOption {
	cloned := cloneReadCacheOptions(opts)
	return func(o *factoryOptions) {
		o.readCache = cloned
	}
}

// WithFieldIndexes registers declarative secondary / partial indexes for a
// Resource Kind (matched case-insensitively by Kind or table name). Indexes are
// created idempotently when NewDBStrategy initializes the table.
func WithFieldIndexes(kind string, specs ...FieldIndexSpec) FactoryOption {
	norm := normalizeKindName(kind)
	cloned := cloneFieldIndexSpecs(specs)
	return func(o *factoryOptions) {
		if norm == "" || len(cloned) == 0 {
			return
		}
		if o.fieldIndexes == nil {
			o.fieldIndexes = make(map[string][]FieldIndexSpec)
		}
		o.fieldIndexes[norm] = append(o.fieldIndexes[norm], cloned...)
	}
}

// WithRetentionPolicy configures native TTL and floor-preserving physical purge
// for a Resource Kind (matched case-insensitively by Kind or table name).
func WithRetentionPolicy(kind string, policy RetentionPolicy) FactoryOption {
	norm := normalizeKindName(kind)
	return func(o *factoryOptions) {
		if norm == "" || !policy.active() {
			return
		}
		if o.retentionPolicies == nil {
			o.retentionPolicies = make(map[string]RetentionPolicy)
		}
		o.retentionPolicies[norm] = policy
	}
}
