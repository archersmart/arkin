package statements

import (
	"embed"
	_ "embed"
	"fmt"
	"strings"
)

//go:embed *.sql
var fs embed.FS

// NotifyChannel is the Postgres LISTEN/NOTIFY channel every table announces its
// writes on, with the table name as the payload. It is substituted into
// notify.sql so the constant and the statement cannot disagree.
const NotifyChannel = "kinm"

func (s *Statements) CreateSQL() string { return s.statements["migrate.sql"] }

func (s *Statements) CreateCompactionSQL() string { return s.statements["compaction.sql"] }

// CreateCompactionTableSQL returns the dialect-appropriate DDL for the shared compaction table.
func CreateCompactionTableSQL(postgres bool) string {
	sqlBytes, err := fs.ReadFile("compaction.sql")
	if err != nil {
		panic("failed to read compaction.sql: " + err.Error())
	}
	sql := string(sqlBytes)
	if !postgres {
		sql = strings.ReplaceAll(sql, "BIGINT", "INTEGER")
	}
	return strings.TrimSpace(sql)
}

func (s *Statements) CreateCompositeIndexSQL() string { return s.statements["compositeindex.sql"] }

func (s *Statements) GetSQL() string { return s.statements["get.sql"] }

func (s *Statements) GetByNameSQL() string { return s.statements["getbyname.sql"] }

func (s *Statements) CheckColumnSQL(name string) string {
	name = strings.ReplaceAll(name, ".", "_")
	return strings.Replace(
		strings.Replace(s.statements["checkcolumn.sql"], "new_column", name, 1),
		// Some databases transform the column name to lowercase. Check that too.
		"new_column_lower", strings.ToLower(name),
		1,
	)
}

func (s *Statements) AddColumnSQL(name string) string {
	return strings.Replace(s.statements["addcolumn.sql"], "new_column", strings.ReplaceAll(name, ".", "_"), 1)
}

func (s *Statements) AddFieldsIndexSQL(fields []string) string {
	var fieldsToIndex string
	for _, f := range fields {
		if f != "" {
			fieldsToIndex += fmt.Sprintf(", %s", strings.ReplaceAll(f, ".", "_"))
		}
	}

	fieldsToIndex = strings.TrimPrefix(fieldsToIndex, ", ")

	if fieldsToIndex == "" {
		return ""
	}

	return strings.Replace(s.statements["addfieldsindex.sql"], "extra_fields", fieldsToIndex, 1)
}

func (s *Statements) DropFieldsIndexSQL() string { return s.statements["dropfieldsindex.sql"] }

func (s *Statements) InsertSQL() string { return s.statements["insert.sql"] }

// NotifySQL announces a write to this table on NotifyChannel, so listeners in
// other processes can wake their watches instead of waiting for the next poll. Run
// it inside the writing transaction, since Postgres holds notifications until
// commit and a listener must not hear about a row it cannot read yet.
//
// Empty on sqlite, which is a single process with nobody to notify.
func (s *Statements) NotifySQL() string {
	if !s.postgres {
		return ""
	}
	return s.statements["notify.sql"]
}

// NotifyWithOriginSQL announces a write tagged with a per-process originID
// ("<table>:<originID>") so the writing process can ignore its own echo on the
// shared LISTEN/NOTIFY channel. Empty originID falls back to bare NotifySQL().
func (s *Statements) NotifyWithOriginSQL(originID string) string {
	if !s.postgres {
		return ""
	}
	if originID == "" {
		return s.NotifySQL()
	}
	return fmt.Sprintf("SELECT pg_notify('%s', '%s:%s')", NotifyChannel, s.tableName, originID)
}

func (s *Statements) TableMetaSQL() string { return s.statements["tablemeta.sql"] }

func (s *Statements) ClearCreatedSQL() string { return s.statements["clearcreated.sql"] }

func (s *Statements) UpdateCompactionSQL() string { return s.statements["updatecompaction.sql"] }

func (s *Statements) CompactSQL() string { return s.statements["compact.sql"] }

func (s *Statements) CompactStripSQL() string { return s.statements["compactstrip.sql"] }

func (s *Statements) listSQL() string { return s.statements["list.sql"] }

func (s *Statements) listAfterSQL() string { return s.statements["listafter.sql"] }

func (s *Statements) TableLockSQL() string {
	if s.postgres {
		return s.statements["tablelock.sql"]
	}
	return ""
}
