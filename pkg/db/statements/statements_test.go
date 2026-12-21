package statements

import (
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
