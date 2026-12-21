package db

import (
	"context"
	"sync"
	"time"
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

// maintainedTable is the narrow seam between the unified compactor scheduler
// and each per-Resource tableEngine.
type maintainedTable interface {
	TableName() string
	NeedsCompaction() bool
	CompactStep(ctx context.Context) bool
	HasRetention() bool
	RetentionNextDue(now time.Time) (time.Time, bool)
	RetentionIsDue(now time.Time) bool
	RunRetention(ctx context.Context, now time.Time) bool
}

// compactor is a Factory-level unified compaction scheduler that iterates
// registered dirty tables round-robin in a single goroutine. Idle tables are
// skipped completely with zero SQL statements and zero write transactions.
type compactor struct {
	dialect    dialect
	interval   time.Duration
	firstDelay time.Duration

	mu       sync.Mutex
	tables   []maintainedTable
	tableSet map[string]maintainedTable
	cursor   int

	wakeCh    chan struct{}
	cancel    context.CancelFunc
	done      chan struct{}
	startOnce sync.Once
	closeOnce sync.Once
}

func newCompactor(d dialect, interval time.Duration) *compactor {
	if interval <= 0 {
		interval = compactionInterval
	}
	if d == nil {
		d = sqliteDialectInstance
	}
	return &compactor{
		dialect:  d,
		interval: interval,
		tableSet: make(map[string]maintainedTable),
		wakeCh:   make(chan struct{}, 1),
	}
}

func (c *compactor) Register(t maintainedTable) {
	if c == nil || t == nil {
		return
	}
	name := t.TableName()
	c.mu.Lock()
	if _, exists := c.tableSet[name]; exists {
		c.mu.Unlock()
		return
	}
	c.tableSet[name] = t
	c.tables = append(c.tables, t)
	hasRetention := t.HasRetention()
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
	for i, t := range c.tables {
		if t.TableName() == tableName {
			c.tables = append(c.tables[:i], c.tables[i+1:]...)
			if c.cursor >= len(c.tables) {
				c.cursor = 0
			}
			break
		}
	}
}

func (c *compactor) Start() {
	c.StartWithContext(context.Background())
}

func (c *compactor) StartWithContext(ctx context.Context) {
	if c == nil {
		return
	}
	c.startOnce.Do(func() {
		runCtx, cancel := context.WithCancel(ctx)
		c.cancel = cancel
		c.done = make(chan struct{})
		go c.run(runCtx)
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
	for _, t := range c.tables {
		if due, ok := t.RetentionNextDue(now); ok && due.Before(earliest) {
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

	first := c.firstDelay
	if first <= 0 {
		first = c.interval
	}
	nextCompaction := time.Now().Add(first)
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
	var dueTables []maintainedTable
	for _, t := range c.tables {
		if t.RetentionIsDue(now) {
			dueTables = append(dueTables, t)
		}
	}
	c.mu.Unlock()

	batchYield := c.dialect.BatchYield()
	for _, t := range dueTables {
		if ctx.Err() != nil {
			return
		}
		if purged := t.RunRetention(ctx, now); purged && batchYield > 0 {
			if !sleepContext(ctx, batchYield) {
				return
			}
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
	snapshot := make([]maintainedTable, n)
	start := c.cursor % n
	for i := range n {
		snapshot[i] = c.tables[(start+i)%n]
	}
	c.cursor = (start + 1) % n
	c.mu.Unlock()

	batchYield := c.dialect.BatchYield()
	for _, t := range snapshot {
		if ctx.Err() != nil {
			return
		}
		if !t.NeedsCompaction() {
			continue
		}
		if compacted := t.CompactStep(ctx); compacted && batchYield > 0 {
			if !sleepContext(ctx, batchYield) {
				return
			}
		}
	}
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
