package db

import (
	"context"
	"database/sql"
	"hash/fnv"
	"sync"
	"time"

	"k8s.io/klog/v2"
)

const defaultSQLiteBatchYield = 5 * time.Millisecond

// compactor is a Factory-level unified compaction scheduler that iterates
// registered dirty tables round-robin in a single goroutine. Idle tables are
// skipped completely with zero SQL statements and zero write transactions.
type compactor struct {
	sqlDB      *sql.DB
	postgres   bool
	interval   time.Duration
	batchYield time.Duration

	mu       sync.Mutex
	tables   []*tableState
	tableSet map[string]*tableState
	cursor   int

	cancel    context.CancelFunc
	done      chan struct{}
	startOnce sync.Once
	closeOnce sync.Once
}

func newCompactor(sqlDB *sql.DB, postgres bool, interval time.Duration) *compactor {
	if interval <= 0 {
		interval = compactionInterval
	}
	var batchYield time.Duration
	if !postgres {
		batchYield = defaultSQLiteBatchYield
	}
	return &compactor{
		sqlDB:      sqlDB,
		postgres:   postgres,
		interval:   interval,
		batchYield: batchYield,
		tableSet:   make(map[string]*tableState),
	}
}

func (c *compactor) Register(ts *tableState) {
	if c == nil || ts == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.tableSet[ts.tableName]; exists {
		return
	}
	c.tableSet[ts.tableName] = ts
	c.tables = append(c.tables, ts)
}

func (c *compactor) Unregister(tableName string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.tableSet[tableName]; !exists {
		return
	}
	delete(c.tableSet, tableName)
	for i, ts := range c.tables {
		if ts.tableName == tableName {
			c.tables = append(c.tables[:i], c.tables[i+1:]...)
			if c.cursor >= len(c.tables) {
				c.cursor = 0
			}
			break
		}
	}
}

func (c *compactor) Start() {
	if c == nil {
		return
	}
	c.startOnce.Do(func() {
		ctx, cancel := context.WithCancel(context.Background())
		c.cancel = cancel
		c.done = make(chan struct{})
		go c.run(ctx)
	})
}

func (c *compactor) Close() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		if c.cancel != nil {
			c.cancel()
			<-c.done
		}
	})
}

func (c *compactor) run(ctx context.Context) {
	defer close(c.done)

	timer := time.NewTimer(c.interval)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			c.RunOnce(ctx)
			timer.Reset(c.interval)
		}
	}
}

// RunOnce executes one round-robin pass over all registered tables, compacting
// only dirty tables and skipping idle tables completely.
func (c *compactor) RunOnce(ctx context.Context) {
	if c == nil {
		return
	}

	c.mu.Lock()
	n := len(c.tables)
	if n == 0 {
		c.mu.Unlock()
		return
	}
	snapshot := make([]*tableState, n)
	start := c.cursor % n
	for i := range n {
		snapshot[i] = c.tables[(start+i)%n]
	}
	c.cursor = (start + 1) % n
	c.mu.Unlock()

	for _, ts := range snapshot {
		if ctx.Err() != nil {
			return
		}
		if ts.dirty.Load() == 0 {
			continue
		}
		if compacted := c.compactTable(ctx, ts); compacted && c.batchYield > 0 {
			if !sleepContext(ctx, c.batchYield) {
				return
			}
		}
	}
}

func (c *compactor) compactTable(ctx context.Context, ts *tableState) bool {
	// Atomically claim the current dirty phase before running compaction so any
	// concurrent write arriving during compaction bumps dirty back to 2.
	var updateWatermark bool
	switch {
	case ts.dirty.CompareAndSwap(2, 1):
		updateWatermark = true
	case ts.dirty.CompareAndSwap(1, 0):
		updateWatermark = false
	default:
		return false
	}

	restoreDirty := func() {
		if updateWatermark {
			ts.dirty.Store(2)
		} else {
			ts.dirty.CompareAndSwap(0, 1)
		}
	}

	var unlock func()
	if c.postgres && c.sqlDB != nil {
		acquired, release, err := c.tryPostgresAdvisoryLock(ctx, ts.tableName)
		if err != nil {
			if ctx.Err() == nil {
				klog.V(4).Infof("compactor advisory lock error for %q: %v", ts.tableName, err)
				restoreDirty()
			}
			return false
		}
		if !acquired {
			// Another replica is currently compacting this table.
			restoreDirty()
			return false
		}
		unlock = release
		defer unlock()
	}

	count, err := ts.db.compactWithOptions(ctx, c.batchYield, updateWatermark)
	if err != nil {
		if ctx.Err() == nil {
			klog.Errorf("failed to compact %q: %v", ts.tableName, err)
			restoreDirty()
		}
		return false
	}
	if count > 0 {
		klog.Infof("compacted %q: %d records", ts.tableName, count)
	}
	return true
}

func advisoryLockKey(tableName string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte("arkin:compact:"))
	_, _ = h.Write([]byte(tableName))
	return int64(h.Sum64())
}

func (c *compactor) tryPostgresAdvisoryLock(ctx context.Context, tableName string) (bool, func(), error) {
	conn, err := c.sqlDB.Conn(ctx)
	if err != nil {
		return false, nil, err
	}

	key := advisoryLockKey(tableName)
	var acquired bool
	if err := conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1)", key).Scan(&acquired); err != nil {
		_ = conn.Close()
		return false, nil, err
	}
	if !acquired {
		_ = conn.Close()
		return false, nil, nil
	}

	release := func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = conn.ExecContext(unlockCtx, "SELECT pg_advisory_unlock($1)", key)
		_ = conn.Close()
	}
	return true, release, nil
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
