package statements

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNotifySQL(t *testing.T) {
	// The channel is fixed and shared by every table; the payload says which table
	// was written. A listener has nothing else to go on.
	assert.Equal(t, "SELECT pg_notify('kinm', 'things')", New("things", nil, true).NotifySQL())
	assert.Equal(t, "kinm", NotifyChannel)

	// sqlite is one process and has no one to tell, and an empty statement is
	// skipped rather than run.
	assert.Empty(t, New("things", nil, false).NotifySQL())

	// NotifyWithOriginSQL appends :<originID> for Postgres self-echo suppression
	// and stays backwards-compatible when originID is empty.
	assert.Equal(t, "SELECT pg_notify('kinm', 'things:abc123')", New("things", nil, true).NotifyWithOriginSQL("abc123"))
	assert.Equal(t, "SELECT pg_notify('kinm', 'things')", New("things", nil, true).NotifyWithOriginSQL(""))
	assert.Empty(t, New("things", nil, false).NotifyWithOriginSQL("abc123"))
}

func TestDialectMonotonicAndBigIntSQL(t *testing.T) {
	pg := New("things", nil, true)
	sq := New("things", nil, false)

	// Postgres uses GREATEST and BIGINT; SQLite uses MAX and INTEGER.
	assert.Contains(t, pg.InsertSQL(), "GREATEST(")
	assert.Contains(t, pg.InsertSQL(), "FROM compaction WHERE name = 'things'")
	assert.Contains(t, sq.InsertSQL(), "MAX(")
	assert.NotContains(t, sq.InsertSQL(), "GREATEST(")
	assert.Contains(t, sq.InsertSQL(), "FROM compaction WHERE name = 'things'")

	assert.Contains(t, pg.UpdateCompactionSQL(), "GREATEST(")
	assert.Contains(t, sq.UpdateCompactionSQL(), "MAX(")
	assert.NotContains(t, sq.UpdateCompactionSQL(), "GREATEST(")

	assert.Contains(t, pg.CreateSQL(), "BIGINT PRIMARY KEY")
	assert.Contains(t, pg.CreateSQL(), "previous_id BIGINT UNIQUE")
	assert.Contains(t, sq.CreateSQL(), "INTEGER PRIMARY KEY")
	assert.Contains(t, sq.CreateSQL(), "previous_id INTEGER UNIQUE")
	assert.NotContains(t, sq.CreateSQL(), "BIGINT")
	assert.NotContains(t, sq.CreateSQL(), "compaction")

	assert.Contains(t, pg.CreateCompactionSQL(), "id   BIGINT")
	assert.Contains(t, sq.CreateCompactionSQL(), "id   INTEGER")
	assert.NotContains(t, sq.CreateCompactionSQL(), "BIGINT")
}

func TestBuildListSQLDynamicWhereAndParameterizedLimit(t *testing.T) {
	sq := New("things", []string{"spec.kind", "spec.phase"}, false)

	// Unfiltered list omits inner WHERE and LIMIT completely.
	unfiltered := sq.BuildListSQL(ListQuerySpec{})
	assert.NotContains(t, unfiltered, "OR $")
	assert.NotContains(t, unfiltered, "= 0 OR")
	assert.NotContains(t, unfiltered, "LIMIT")
	assert.Contains(t, unfiltered, "PARTITION BY namespace, name ORDER BY id DESC")

	// Namespaced list with limit binds namespace=$1 and LIMIT $2.
	nsLimited := sq.BuildListSQL(ListQuerySpec{
		HasNamespace: true,
		HasLimit:     true,
	})
	assert.Contains(t, nsLimited, "WHERE namespace = $1")
	assert.NotContains(t, nsLimited, "AND name =")
	assert.NotContains(t, nsLimited, "WHERE name =")
	assert.Contains(t, nsLimited, "LIMIT $2")

	// ListAfter with namespace, field filters, and limit uses parameterized placeholders.
	afterSQL := sq.BuildListSQL(ListQuerySpec{
		After:        true,
		HasNamespace: true,
		HasLimit:     true,
		FieldFilters: []FieldFilter{
			{Column: "spec_kind", Op: FieldOpEquals},
			{Column: "spec_phase", Op: FieldOpNotEquals},
		},
	})
	assert.Contains(t, afterSQL, "namespace = $1")
	assert.Contains(t, afterSQL, "id > $2")
	assert.Contains(t, afterSQL, "(spec_kind IS NULL OR spec_kind = $3)")
	assert.Contains(t, afterSQL, "(spec_phase IS NULL OR spec_phase != $4)")
	assert.Contains(t, afterSQL, "LIMIT $5")
}

func TestNormalizeColumnNameAndEstimateBuilders(t *testing.T) {
	assert.Equal(t, "spec_nested_field", NormalizeColumnName("spec.nested.field"))

	sq := New("things", nil, false)
	purgeEst := sq.CompactEstimatePurgeBytesSQL()
	assert.True(t, strings.HasPrefix(purgeEst, `SELECT COALESCE(SUM(LENGTH(value)), 0) FROM "things" WHERE id in (`))
	assert.Contains(t, purgeEst, "deleted = 1 OR (rn > 1 AND created IS NULL)")
	assert.Contains(t, purgeEst, "LIMIT 500")

	stripEst := sq.CompactEstimateStripBytesSQL()
	assert.True(t, strings.HasPrefix(stripEst, `SELECT COALESCE(SUM(LENGTH(value)), 0) FROM "things" WHERE id IN (`))
	assert.Contains(t, stripEst, "rn > 1 AND created = 1 AND value != ''")
	assert.Contains(t, stripEst, "LIMIT 500")
}

func TestRetentionAndFieldQueryBuilders(t *testing.T) {
	sq := New("events", []string{"spec.owner"}, false)
	pg := New("events", []string{"spec.owner"}, true)

	assert.Contains(t, sq.RetentionScanSQL("spec_owner"), `FROM "events"`)
	assert.Contains(t, sq.RetentionHighestRevisionSQL(), "MAX(COALESCE")
	assert.Contains(t, pg.RetentionHighestRevisionSQL(), "GREATEST(COALESCE")
	assert.Contains(t, sq.RetentionUpsertWatermarkSQL(), "MAX(compaction.id, excluded.id)")
	assert.Contains(t, pg.RetentionUpsertWatermarkSQL(), "GREATEST(compaction.id, EXCLUDED.id)")

	q, args := sq.BuildFieldQuerySQL(FieldQuerySpec{
		Namespace:     "ns-1",
		Equals:        []FieldEqFilter{{Column: "spec_owner", Value: "alice"}},
		OrderCol:      "spec_owner",
		Desc:          true,
		HasCursor:     true,
		AfterRevision: 42,
		CursorValue:   "bob",
		Limit:         10,
	})
	assert.Contains(t, q, `FROM "events" AS r`)
	assert.Contains(t, q, "AND r.namespace = $1")
	assert.Contains(t, q, "AND r.spec_owner = $2")
	assert.Contains(t, q, "AND (r.spec_owner IS NULL OR r.spec_owner < $3 OR (r.spec_owner = $4 AND r.id < $5))")
	assert.Contains(t, q, "ORDER BY r.spec_owner DESC NULLS LAST, r.id DESC")
	assert.Contains(t, q, "LIMIT $6")
	assert.Equal(t, []any{"ns-1", "alice", "bob", "bob", int64(42), int64(10)}, args)
}

func TestResolveColumnAndBuildFieldIndexDDL(t *testing.T) {
	extra := map[string]string{
		"spec.workspaceUID": "spec_workspaceUID",
		"spec.owner":        "spec_owner",
	}

	col, err := ResolveColumn("namespace", extra)
	assert.NoError(t, err)
	assert.Equal(t, "namespace", col)

	col, err = ResolveColumn("spec.workspaceUID", extra)
	assert.NoError(t, err)
	assert.Equal(t, "spec_workspaceUID", col)

	col, err = ResolveColumn("spec_workspaceuid", extra)
	assert.NoError(t, err)
	assert.Equal(t, "spec_workspaceUID", col)

	_, err = ResolveColumn("unknown_col", extra)
	assert.Error(t, err)

	ddl, err := BuildFieldIndexDDL("threads", FieldIndexDDLSpec{
		Columns:  []string{"spec.workspaceUID", "id DESC"},
		LiveOnly: true,
		Where:    "spec_owner IS NOT NULL",
	}, extra)
	assert.NoError(t, err)
	assert.Contains(t, ddl, `CREATE INDEX IF NOT EXISTS "idx_threads_spec_workspaceuid_id_desc_live_`)
	assert.Contains(t, ddl, `ON "threads" (spec_workspaceUID, id DESC) WHERE deleted = 0 AND (spec_owner IS NOT NULL)`)

	_, err = BuildFieldIndexDDL("threads", FieldIndexDDLSpec{
		Columns: []string{"namespace"},
		Where:   "1=1; DROP TABLE threads",
	}, extra)
	assert.Error(t, err)
}
