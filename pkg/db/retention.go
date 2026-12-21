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
	// MaxAge is the maximum age of a Resource (measured from metadata.creationTimestamp
	// for live Resources, or metadata.deletionTimestamp for Tombstones) before it
	// becomes eligible for physical purge. Policies with MaxAge <= 0 are inactive.
	MaxAge time.Duration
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

type retentionState struct {
	policy    RetentionPolicy
	keyColumn string
	interval  time.Duration
	lastRunNS atomic.Int64
}

func newRetentionState(policy RetentionPolicy, extraFieldCols map[string]string, defaultInterval time.Duration) (*retentionState, error) {
	if policy.MaxAge <= 0 {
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
	if ts == nil || ts.retention == nil || ts.retention.policy.MaxAge <= 0 {
		return 0, 0, nil
	}

	rs := ts.retention
	cutoff := now.Add(-rs.policy.MaxAge)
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
			if !c.timestamp.IsZero() && c.timestamp.Before(cutoff) {
				tombstones = append(tombstones, c)
			}
			continue
		}
		liveByKey[c.key] = append(liveByKey[c.key], c)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, 0, err
	}
	_ = rows.Close()

	var toPurge []retentionCandidate
	toPurge = append(toPurge, tombstones...)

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
			if !c.timestamp.IsZero() && c.timestamp.Before(cutoff) {
				toPurge = append(toPurge, c)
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

	checkNewerSQL := fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE namespace = $1 AND name = $2 AND id > $3`, quotedTable)
	sumBytesSQL := fmt.Sprintf(`SELECT COALESCE(SUM(LENGTH(value)), 0) FROM %s WHERE namespace = $1 AND name = $2 AND id <= $3`, quotedTable)
	deleteSQL := fmt.Sprintf(`DELETE FROM %s WHERE namespace = $1 AND name = $2 AND id <= $3`, quotedTable)

	var maxPurgedID int64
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
		}
	}

	// Advance compaction watermark to at least maxPurgedID so Revision Numbers
	// remain strictly monotonic even if retention empties the entire table.
	if maxPurgedID > 0 {
		var watermarkSQL string
		if ts.postgres {
			watermarkSQL = `INSERT INTO compaction(name, id) VALUES ($1, $2) ON CONFLICT (name) DO UPDATE SET id = GREATEST(compaction.id, EXCLUDED.id)`
		} else {
			watermarkSQL = `INSERT INTO compaction(name, id) VALUES ($1, $2) ON CONFLICT (name) DO UPDATE SET id = MAX(compaction.id, excluded.id)`
		}
		if _, err := tx.ExecContext(ctx, watermarkSQL, tableName, maxPurgedID); err != nil {
			return 0, 0, err
		}
	}

	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}

	rs.markRun(now)

	if purgedRows > 0 {
		ts.invalidateCache()
		if ts.metrics != nil {
			ts.metrics.AddCompactionRowsPurged(tableName, purgedRows)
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
