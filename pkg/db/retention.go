package db

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync/atomic"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RetentionPolicy configures native TTL and floor-preserving physical purge
// for a Resource Kind inside the unified Factory maintenance scheduler.
type RetentionPolicy struct {
	// MaxAge is the maximum age of a live Resource (measured from
	// metadata.creationTimestamp) before it becomes eligible for physical purge.
	// When TombstoneMaxAge == 0, MaxAge also governs Tombstones.
	MaxAge time.Duration
	// TombstoneMaxAge optionally configures an independent maximum age for
	// Tombstones (measured from metadata.deletionTimestamp). When > 0, Tombstones
	// older than TombstoneMaxAge are purged independently of live MaxAge (allowing
	// Tombstone-only policies when MaxAge <= 0, or faster Tombstone reclamation
	// than live retention). When <= 0, falls back to MaxAge.
	TombstoneMaxAge time.Duration
	// MinKeepPerKey preserves at least this many newest live Resources per key
	// group even if older than MaxAge. Tombstones do not count toward this floor.
	MinKeepPerKey int
	// KeyField names the Projection Field (e.g. "spec.regardingUID") or core
	// column ("namespace", "name") used to group live Resources for MinKeepPerKey.
	// Defaults to "namespace" when empty.
	KeyField string
	// Interval controls how often retention runs for this Kind.
	// Defaults to the Factory compaction interval when <= 0.
	Interval time.Duration
}

func (p RetentionPolicy) active() bool {
	return p.MaxAge > 0 || p.TombstoneMaxAge > 0
}

func (p RetentionPolicy) effectiveTombstoneMaxAge() time.Duration {
	if p.TombstoneMaxAge > 0 {
		return p.TombstoneMaxAge
	}
	return p.MaxAge
}

type retentionState struct {
	policy    RetentionPolicy
	keyColumn string
	interval  time.Duration
	lastRunNS atomic.Int64
}

func newRetentionState(policy RetentionPolicy, extraFieldCols map[string]string, defaultInterval time.Duration) (*retentionState, error) {
	if !policy.active() {
		return nil, nil
	}
	keyCol := "namespace"
	if policy.KeyField != "" {
		col, err := resolveAllowedColumn(policy.KeyField, extraFieldCols)
		if err != nil {
			return nil, fmt.Errorf("retention policy KeyField: %w", err)
		}
		keyCol = col
	}
	interval := policy.Interval
	if interval <= 0 {
		interval = defaultInterval
	}
	if interval <= 0 {
		interval = compactionInterval
	}
	rs := &retentionState{
		policy:    policy,
		keyColumn: keyCol,
		interval:  interval,
	}
	// Schedule the first retention pass after one interval from registration.
	rs.lastRunNS.Store(time.Now().UnixNano())
	return rs, nil
}

func (rs *retentionState) nextDue(now time.Time) time.Time {
	last := time.Unix(0, rs.lastRunNS.Load())
	return last.Add(rs.interval)
}

func (rs *retentionState) isDue(now time.Time) bool {
	return !now.Before(rs.nextDue(now))
}

func (rs *retentionState) markRun(now time.Time) {
	rs.lastRunNS.Store(now.UnixNano())
}

type retentionObjectMeta struct {
	Metadata struct {
		CreationTimestamp *metav1.Time `json:"creationTimestamp,omitempty"`
		DeletionTimestamp *metav1.Time `json:"deletionTimestamp,omitempty"`
	} `json:"metadata"`
}

type retentionCandidate struct {
	id        int64
	namespace string
	name      string
	key       string
	deleted   int16
	timestamp time.Time
}

func parseRetentionTimestamp(raw []byte, deleted int16) time.Time {
	if len(raw) == 0 {
		return time.Time{}
	}
	var m retentionObjectMeta
	if err := json.Unmarshal(raw, &m); err != nil {
		return time.Time{}
	}
	if deleted != 0 {
		if m.Metadata.DeletionTimestamp != nil && !m.Metadata.DeletionTimestamp.IsZero() {
			return m.Metadata.DeletionTimestamp.Time
		}
	}
	if m.Metadata.CreationTimestamp != nil && !m.Metadata.CreationTimestamp.IsZero() {
		return m.Metadata.CreationTimestamp.Time
	}
	return time.Time{}
}

// runRetentionPass scans latest revisions for a table, identifies expired live
// Resources (honoring MinKeepPerKey per KeyField group) and expired Tombstones,
// advances the Revision Watermark before physical deletion so Revision Numbers
// remain strictly monotonic, and invalidates Read Cache if any rows were purged.
func runRetentionPass(ctx context.Context, ts *tableState, now time.Time) (purgedRows int64, purgedBytes int64, err error) {
	if ts == nil || ts.retention == nil || !ts.retention.policy.active() {
		return 0, 0, nil
	}

	rs := ts.retention
	liveMaxAge := rs.policy.MaxAge
	tombstoneMaxAge := rs.policy.effectiveTombstoneMaxAge()
	var liveCutoff, tombstoneCutoff time.Time
	if liveMaxAge > 0 {
		liveCutoff = now.Add(-liveMaxAge)
	}
	if tombstoneMaxAge > 0 {
		tombstoneCutoff = now.Add(-tombstoneMaxAge)
	}
	tableName := ts.tableName
	quotedTable := fmt.Sprintf(`"%s"`, tableName)

	// Scan latest revision (rn = 1) per (namespace, name) using reader pool.
	scanSQL := fmt.Sprintf(`
SELECT id, namespace, name, deleted, value, COALESCE(CAST(%s AS TEXT), '')
FROM (
    SELECT id, namespace, name, deleted, value, %s,
           row_number() OVER (PARTITION BY namespace, name ORDER BY id DESC) AS rn
    FROM %s
) AS latest
WHERE rn = 1`, rs.keyColumn, rs.keyColumn, quotedTable)

	rows, err := ts.db.readerDB().QueryContext(ctx, scanSQL)
	if err != nil {
		return 0, 0, err
	}

	var (
		tombstones []retentionCandidate
		liveByKey  = make(map[string][]retentionCandidate)
	)
	for rows.Next() {
		var (
			c   retentionCandidate
			val []byte
		)
		if err := rows.Scan(&c.id, &c.namespace, &c.name, &c.deleted, &val, &c.key); err != nil {
			_ = rows.Close()
			return 0, 0, err
		}
		c.timestamp = parseRetentionTimestamp(val, c.deleted)
		if c.deleted != 0 {
			if tombstoneMaxAge > 0 && !c.timestamp.IsZero() && c.timestamp.Before(tombstoneCutoff) {
				tombstones = append(tombstones, c)
			}
			continue
		}
		if liveMaxAge > 0 {
			liveByKey[c.key] = append(liveByKey[c.key], c)
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, 0, err
	}
	_ = rows.Close()

	var toPurge []retentionCandidate
	toPurge = append(toPurge, tombstones...)

	if liveMaxAge > 0 {
		minKeep := rs.policy.MinKeepPerKey
		if minKeep < 0 {
			minKeep = 0
		}
		for _, group := range liveByKey {
			if len(group) <= minKeep {
				continue
			}
			// Sort newest-first (timestamp DESC, id DESC) so the newest minKeep items are protected.
			sort.Slice(group, func(i, j int) bool {
				if !group[i].timestamp.Equal(group[j].timestamp) {
					return group[i].timestamp.After(group[j].timestamp)
				}
				return group[i].id > group[j].id
			})
			for i := minKeep; i < len(group); i++ {
				c := group[i]
				if !c.timestamp.IsZero() && c.timestamp.Before(liveCutoff) {
					toPurge = append(toPurge, c)
				}
			}
		}
	}

	if len(toPurge) == 0 {
		rs.markRun(now)
		return 0, 0, nil
	}

	// Execute physical purge under writeMu so no concurrent Create/Update on the
	// same (namespace, name) can race with deletion or Read Cache invalidation.
	ts.writeMu.Lock()
	defer ts.writeMu.Unlock()

	tx, err := ts.db.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	// On Postgres, acquire the exclusive table lock before deleting or advancing
	// compaction.id so concurrent peer inserts cannot race with created = 1 uniqueness.
	if lockSQL := ts.db.stmt.TableLockSQL(); lockSQL != "" {
		if _, err := tx.ExecContext(ctx, lockSQL); err != nil {
			return 0, 0, err
		}
	}

	checkNewerSQL := fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE namespace = $1 AND name = $2 AND id > $3`, quotedTable)
	sumBytesSQL := fmt.Sprintf(`SELECT COALESCE(SUM(LENGTH(value)), 0) FROM %s WHERE namespace = $1 AND name = $2 AND id <= $3`, quotedTable)
	deleteSQL := fmt.Sprintf(`DELETE FROM %s WHERE namespace = $1 AND name = $2 AND id <= $3`, quotedTable)

	var (
		maxPurgedID int64
		purgedLive  bool
	)
	for _, c := range toPurge {
		if ctx.Err() != nil {
			return 0, 0, ctx.Err()
		}
		var newerCount int
		if err := tx.QueryRowContext(ctx, checkNewerSQL, c.namespace, c.name, c.id).Scan(&newerCount); err != nil {
			return 0, 0, err
		}
		if newerCount > 0 {
			// A concurrent write updated this Resource after our scan; keep it.
			continue
		}

		var rowBytes int64
		if ts.metrics != nil {
			_ = tx.QueryRowContext(ctx, sumBytesSQL, c.namespace, c.name, c.id).Scan(&rowBytes)
		}

		res, err := tx.ExecContext(ctx, deleteSQL, c.namespace, c.name, c.id)
		if err != nil {
			return 0, 0, err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return 0, 0, err
		}
		if affected > 0 {
			purgedRows += affected
			purgedBytes += rowBytes
			if c.id > maxPurgedID {
				maxPurgedID = c.id
			}
			if c.deleted == 0 {
				purgedLive = true
			}
		}
	}

	var resetRev int64
	// Advance compaction watermark so Revision Numbers remain strictly monotonic
	// even if retention empties the entire table. When live rows are physically
	// purged without writing tombstones, advance past the current highest Revision
	// Number so active Watch Streams receive 410 Gone and re-sync cleanly instead
	// of retaining purged live objects.
	if maxPurgedID > 0 {
		maxFn := "MAX"
		if ts.postgres {
			maxFn = "GREATEST"
		}
		highestSQL := fmt.Sprintf(
			`SELECT %s(COALESCE((SELECT MAX(id) FROM %s), 0), COALESCE((SELECT id FROM compaction WHERE name = $1), 0))`,
			maxFn, quotedTable,
		)
		var currentHighest int64
		if err := tx.QueryRowContext(ctx, highestSQL, tableName).Scan(&currentHighest); err != nil {
			return 0, 0, err
		}
		if maxPurgedID > currentHighest {
			currentHighest = maxPurgedID
		}

		newWatermark := maxPurgedID
		if purgedLive {
			newWatermark = currentHighest + 1
		}
		resetRev = currentHighest
		if newWatermark > resetRev {
			resetRev = newWatermark
		}

		var watermarkSQL string
		if ts.postgres {
			watermarkSQL = `INSERT INTO compaction(name, id) VALUES ($1, $2) ON CONFLICT (name) DO UPDATE SET id = GREATEST(compaction.id, EXCLUDED.id)`
		} else {
			watermarkSQL = `INSERT INTO compaction(name, id) VALUES ($1, $2) ON CONFLICT (name) DO UPDATE SET id = MAX(compaction.id, excluded.id)`
		}
		if _, err := tx.ExecContext(ctx, watermarkSQL, tableName, newWatermark); err != nil {
			return 0, 0, err
		}

		if ts.db.notify {
			if notifySQL := ts.db.notifySQL(); notifySQL != "" {
				if _, err := tx.ExecContext(ctx, notifySQL); err != nil {
					return 0, 0, err
				}
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}

	rs.markRun(now)

	if purgedRows > 0 {
		ts.invalidateCache()
		ts.ring.Reset(resetRev)
		ts.broadcastChange()
		if ts.metrics != nil {
			ts.metrics.AddCompactionRevisionsPurged(tableName, purgedRows)
			if purgedBytes > 0 {
				ts.metrics.AddCompactionBytesReclaimed(tableName, purgedBytes)
			}
		}
	}

	return purgedRows, purgedBytes, nil
}

func (f *Factory) retentionPolicyFor(tableName, gvkKind string) (RetentionPolicy, bool) {
	if len(f.opts.retentionPolicies) == 0 {
		return RetentionPolicy{}, false
	}
	normTable := normalizeKindName(tableName)
	if p, ok := f.opts.retentionPolicies[normTable]; ok {
		return p, true
	}
	normKind := normalizeKindName(gvkKind)
	if normKind != normTable {
		if p, ok := f.opts.retentionPolicies[normKind]; ok {
			return p, true
		}
	}
	return RetentionPolicy{}, false
}
