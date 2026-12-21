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

// compactionPhase tracks a table's dirty state in the two-pass compaction cycle.
type compactionPhase = int32

const (
	// compactionClean indicates no writes have occurred since the table was fully compacted.
	compactionClean compactionPhase = 0
	// compactionNeedsCompact indicates the Revision Watermark has advanced and one
	// final purge/strip pass is required before returning to compactionClean.
	compactionNeedsCompact compactionPhase = 1
	// compactionNeedsWatermark indicates new writes landed and the table requires
	// compaction plus Revision Watermark advancement.
	compactionNeedsWatermark compactionPhase = 2
)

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

	wakeCh    chan struct{}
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
		wakeCh:     make(chan struct{}, 1),
	}
}

func (c *compactor) Register(ts *tableState) {
	if c == nil || ts == nil {
		return
	}
	c.mu.Lock()
	if _, exists := c.tableSet[ts.tableName]; exists {
		c.mu.Unlock()
		return
	}
	c.tableSet[ts.tableName] = ts
	c.tables = append(c.tables, ts)
	hasRetention := ts.retention != nil
	c.mu.Unlock()

	if hasRetention && c.wakeCh != nil {
		select {
		case c.wakeCh <- struct{}{}:
		default:
		}
	}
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

func (c *compactor) nextWakeDelay(now, nextCompaction time.Time) time.Duration {
	earliest := nextCompaction

	c.mu.Lock()
	for _, ts := range c.tables {
		if ts.retention == nil {
			continue
		}
		if due := ts.retention.nextDue(now); due.Before(earliest) {
			earliest = due
		}
	}
	c.mu.Unlock()

	delay := earliest.Sub(now)
	if delay < time.Millisecond {
		delay = time.Millisecond
	}
	return delay
}

func (c *compactor) run(ctx context.Context) {
	defer close(c.done)

	nextCompaction := time.Now().Add(c.interval)
	timer := time.NewTimer(c.nextWakeDelay(time.Now(), nextCompaction))
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.wakeCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(c.nextWakeDelay(time.Now(), nextCompaction))
		case <-timer.C:
			now := time.Now()
			if !now.Before(nextCompaction) {
				c.RunOnce(ctx)
				nextCompaction = time.Now().Add(c.interval)
			}
			c.runDueRetention(ctx, time.Now())
			timer.Reset(c.nextWakeDelay(time.Now(), nextCompaction))
		}
	}
}

func (c *compactor) runDueRetention(ctx context.Context, now time.Time) {
	if c == nil {
		return
	}

	c.mu.Lock()
	var dueTables []*tableState
	for _, ts := range c.tables {
		if ts.retention != nil && ts.retention.isDue(now) {
			dueTables = append(dueTables, ts)
		}
	}
	c.mu.Unlock()

	for _, ts := range dueTables {
		if ctx.Err() != nil {
			return
		}
		purged := c.retainTable(ctx, ts, now)
		if purged && c.batchYield > 0 {
			if !sleepContext(ctx, c.batchYield) {
				return
			}
		}
	}
}

func (c *compactor) retainTable(ctx context.Context, ts *tableState, now time.Time) bool {
	if ts == nil || ts.retention == nil {
		return false
	}

	if c.postgres && c.sqlDB != nil {
		acquired, release, err := c.tryPostgresAdvisoryLock(ctx, "retention:"+ts.tableName)
		if err != nil {
			if ctx.Err() == nil {
				klog.V(4).Infof("retention advisory lock error for %q: %v", ts.tableName, err)
			}
			return false
		}
		if !acquired {
			return false
		}
		defer release()
	}

	purgedRows, _, err := runRetentionPass(ctx, ts, now)
	if err != nil {
		if ctx.Err() == nil {
			klog.Errorf("failed to run retention for %q: %v", ts.tableName, err)
		}
		return false
	}
	if purgedRows > 0 {
		klog.Infof("retention purged %q: %d revisions", ts.tableName, purgedRows)
		return true
	}
	return false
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
		if ts.dirty.Load() == compactionClean {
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
	// concurrent write arriving during compaction bumps dirty back to compactionNeedsWatermark.
	var updateWatermark bool
	switch {
	case ts.dirty.CompareAndSwap(compactionNeedsWatermark, compactionNeedsCompact):
		updateWatermark = true
	case ts.dirty.CompareAndSwap(compactionNeedsCompact, compactionClean):
		updateWatermark = false
	default:
		return false
	}

	restoreDirty := func() {
		if updateWatermark {
			ts.dirty.Store(compactionNeedsWatermark)
		} else {
			ts.dirty.CompareAndSwap(compactionClean, compactionNeedsCompact)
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
