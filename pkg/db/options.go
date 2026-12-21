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
