package db

import "time"

const (
	defaultReaderPoolSize = 4
	defaultWatchRingSize  = 1024
)

// FactoryOption configures optional behavior of a Factory created by NewFactory.
type FactoryOption func(*factoryOptions)

type factoryOptions struct {
	disableReaderPool  bool
	readerPoolSize     int
	watchRingSize      int
	compactionInterval time.Duration
	disableCompaction  bool
	metrics            MetricsRecorder
	readCache          ReadCacheOptions
	fieldIndexes       map[string][]FieldIndexSpec
	retentionPolicies  map[string]RetentionPolicy
}

func defaultFactoryOptions() factoryOptions {
	return factoryOptions{
		readerPoolSize:     defaultReaderPoolSize,
		watchRingSize:      defaultWatchRingSize,
		compactionInterval: compactionInterval,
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
		if norm == "" || policy.MaxAge <= 0 {
			return
		}
		if o.retentionPolicies == nil {
			o.retentionPolicies = make(map[string]RetentionPolicy)
		}
		o.retentionPolicies[norm] = policy
	}
}
