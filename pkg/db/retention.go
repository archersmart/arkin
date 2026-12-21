package db

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync/atomic"
	"time"

	"github.com/archersmart/arkin/pkg/db/statements"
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
		col, err := statements.ResolveColumn(policy.KeyField, extraFieldCols)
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
func (te *tableEngine) runRetentionPass(ctx context.Context, now time.Time) (purgedRows int64, purgedBytes int64, err error) {
	if te == nil || te.retention == nil || !te.retention.policy.active() {
		return 0, 0, nil
	}

	rs := te.retention
	liveMaxAge := rs.policy.MaxAge
	tombstoneMaxAge := rs.policy.effectiveTombstoneMaxAge()
	var liveCutoff, tombstoneCutoff time.Time
	if liveMaxAge > 0 {
		liveCutoff = now.Add(-liveMaxAge)
	}
	if tombstoneMaxAge > 0 {
		tombstoneCutoff = now.Add(-tombstoneMaxAge)
	}
	tableName := te.tableName
	stmt := te.db.stmt

	// Scan latest revision (rn = 1) per (namespace, name) using reader pool.
	rows, err := te.db.readerDB().QueryContext(ctx, stmt.RetentionScanSQL(rs.keyColumn))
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
	te.writeMu.Lock()
	defer te.writeMu.Unlock()

	tx, err := te.db.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	// On Postgres, acquire the exclusive table lock before deleting or advancing
	// compaction.id so concurrent peer inserts cannot race with created = 1 uniqueness.
	if lockSQL := stmt.TableLockSQL(); lockSQL != "" {
		if _, err := tx.ExecContext(ctx, lockSQL); err != nil {
			return 0, 0, err
		}
	}

	checkNewerSQL := stmt.RetentionCheckNewerSQL()
	sumBytesSQL := stmt.RetentionSumBytesSQL()
	deleteSQL := stmt.RetentionDeleteSQL()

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
		if te.metrics != nil {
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
		var currentHighest int64
		if err := tx.QueryRowContext(ctx, stmt.RetentionHighestRevisionSQL(), tableName).Scan(&currentHighest); err != nil {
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

		if _, err := tx.ExecContext(ctx, stmt.RetentionUpsertWatermarkSQL(), tableName, newWatermark); err != nil {
			return 0, 0, err
		}

		if te.db.notify {
			if notifySQL := te.db.notifySQL(); notifySQL != "" {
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
		te.InvalidateCache()
		te.ring.Reset(resetRev)
		te.broadcastChange()
		if te.metrics != nil {
			te.metrics.AddCompactionRevisionsPurged(tableName, purgedRows)
			if purgedBytes > 0 {
				te.metrics.AddCompactionBytesReclaimed(tableName, purgedBytes)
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
