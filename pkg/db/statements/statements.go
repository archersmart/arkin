package statements

import (
	_ "embed"
	"fmt"
	"strconv"
	"strings"
)

type Statements struct {
	tableName  string
	statements map[string]string
	postgres   bool
}

func New(tableName string, extraFieldNames []string, postgres bool) *Statements {
	s := &Statements{
		tableName:  tableName,
		statements: map[string]string{},
		postgres:   postgres,
	}
	entries, err := fs.ReadDir(".")
	if err != nil {
		panic("failed to read sql files: " + err.Error())
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		sql, err := fs.ReadFile(entry.Name())
		if err != nil {
			panic("failed to read sql file: " + err.Error())
		}
		s.initSQL(entry.Name(), sql, extraFieldNames)
	}
	return s
}

func (s *Statements) initSQL(name string, sqlData []byte, extraFieldNames []string) {
	// This is hacky, sue me
	sql := strings.ReplaceAll(string(sqlData), "'placeholder'", fmt.Sprintf(`'%s'`, s.tableName))
	sql = strings.ReplaceAll(sql, "placeholder", fmt.Sprintf(`"%s"`, s.tableName))
	sql = strings.ReplaceAll(sql, fmt.Sprintf(`"%s"_`, s.tableName), fmt.Sprintf(`%s_`, s.tableName))

	if !s.postgres {
		sql = strings.ReplaceAll(sql, "GREATEST(", "MAX(")
		sql = strings.ReplaceAll(sql, "BIGINT", "INTEGER")
	}

	transformedExtraFieldNames := make([]string, len(extraFieldNames))
	for i := range extraFieldNames {
		transformedExtraFieldNames[i] = strings.ReplaceAll(extraFieldNames[i], ".", "_")
	}

	// Add operation-specific transformations
	switch name {
	case "list.sql":
		sql = strings.Replace(sql, "extra_fields", extraFieldsWithIndexOffset(transformedExtraFieldNames, 5), 1)
		if len(transformedExtraFieldNames) > 0 {
			sql = strings.Replace(sql, "field_names", strings.Join(transformedExtraFieldNames, ", ")+", ", 1)
		} else {
			sql = strings.Replace(sql, "field_names", "", 1)
		}
	case "listafter.sql":
		sql = strings.Replace(sql, "extra_fields", extraFieldsWithIndexOffset(transformedExtraFieldNames, 4), 1)
	case "notify.sql":
		sql = strings.Replace(sql, "notify_channel", NotifyChannel, 1)
	case "insert.sql":
		var extraFields, extraVals string
		for i, f := range transformedExtraFieldNames {
			extraFields += fmt.Sprintf(", %s", f)
			extraVals += fmt.Sprintf(", $%d", i+8)
		}
		sql = strings.Replace(strings.Replace(sql, "extra_vals", extraVals, 1), "extra_fields", extraFields, 1)
	}

	s.statements[name] = strings.TrimSpace(sql)
}

type FieldOp int

const (
	FieldOpEquals FieldOp = iota
	FieldOpNotEquals
)

type FieldFilter struct {
	Column string
	Op     FieldOp
}

type ListQuerySpec struct {
	After        bool
	HasNamespace bool
	HasName      bool
	HasRev       bool
	HasCont      bool
	HasLimit     bool
	FieldFilters []FieldFilter
}

func (s *Statements) TableName() string {
	return s.tableName
}

func (s *Statements) Postgres() bool {
	return s.postgres
}

func (s *Statements) maxFunc() string {
	if s.postgres {
		return "GREATEST"
	}
	return "MAX"
}

// BuildListSQL constructs a dialect-aware list or listafter query with only the
// active WHERE predicates and a parameterized LIMIT clause.
func (s *Statements) BuildListSQL(spec ListQuerySpec) string {
	var b strings.Builder
	quotedTable := fmt.Sprintf(`"%s"`, s.tableName)
	maxFn := s.maxFunc()
	argIdx := 1
	nextArg := func() string {
		p := "$" + strconv.Itoa(argIdx)
		argIdx++
		return p
	}

	fmt.Fprintf(&b, `SELECT %s(COALESCE((SELECT max(id) FROM %s), 0), COALESCE((SELECT c.id FROM compaction AS c WHERE c.name = '%s'), 0)) AS max_id,
       COALESCE((SELECT c.id FROM compaction AS c WHERE c.name = '%s'), 0) AS compaction_id,
       id,
       name,
       namespace,
       previous_id,
       uid,
       CASE WHEN created = 1 OR previous_id IS NULL THEN 1 ELSE 0 END AS created,
       deleted,
       value`, maxFn, quotedTable, s.tableName, s.tableName)

	if spec.After {
		fmt.Fprintf(&b, "\nFROM %s\nWHERE ", quotedTable)
		conds := make([]string, 0, 3+len(spec.FieldFilters))
		if spec.HasNamespace {
			conds = append(conds, "namespace = "+nextArg())
		}
		if spec.HasName {
			conds = append(conds, "name = "+nextArg())
		}
		conds = append(conds, "id > "+nextArg())
		for _, ff := range spec.FieldFilters {
			p := nextArg()
			if ff.Op == FieldOpNotEquals {
				conds = append(conds, fmt.Sprintf("(%s IS NULL OR %s != %s)", ff.Column, ff.Column, p))
			} else {
				conds = append(conds, fmt.Sprintf("(%s IS NULL OR %s = %s)", ff.Column, ff.Column, p))
			}
		}
		b.WriteString(strings.Join(conds, "\n  AND "))
		b.WriteString("\nORDER BY id")
		if spec.HasLimit {
			b.WriteString("\nLIMIT " + nextArg())
		}
		return b.String()
	}

	// Collect unique extra columns needed by the outer WHERE filter.
	var extraCols string
	if len(spec.FieldFilters) > 0 {
		seen := make(map[string]struct{}, len(spec.FieldFilters))
		cols := make([]string, 0, len(spec.FieldFilters))
		for _, ff := range spec.FieldFilters {
			if _, ok := seen[ff.Column]; !ok {
				seen[ff.Column] = struct{}{}
				cols = append(cols, ff.Column)
			}
		}
		extraCols = strings.Join(cols, ", ") + ", "
	}

	fmt.Fprintf(&b, `
FROM (SELECT id,
             name,
             namespace,
             previous_id,
             uid,
             created,
             deleted,
             value, %srow_number() OVER (PARTITION BY namespace, name ORDER BY id DESC) AS rn
      FROM %s`, extraCols, quotedTable)

	innerConds := make([]string, 0, 4)
	if spec.HasNamespace {
		innerConds = append(innerConds, "namespace = "+nextArg())
	}
	if spec.HasName {
		innerConds = append(innerConds, "name = "+nextArg())
	}
	if spec.HasRev {
		innerConds = append(innerConds, "id <= "+nextArg())
	}
	if spec.HasCont {
		innerConds = append(innerConds, "id > "+nextArg())
	}
	if len(innerConds) > 0 {
		b.WriteString("\n      WHERE ")
		b.WriteString(strings.Join(innerConds, "\n        AND "))
	}

	b.WriteString("\n     ) AS r\nWHERE rn = 1\n  AND deleted = 0")
	for _, ff := range spec.FieldFilters {
		p := nextArg()
		if ff.Op == FieldOpNotEquals {
			fmt.Fprintf(&b, "\n  AND (%s IS NULL OR %s != %s)", ff.Column, ff.Column, p)
		} else {
			fmt.Fprintf(&b, "\n  AND (%s IS NULL OR %s = %s)", ff.Column, ff.Column, p)
		}
	}
	b.WriteString("\nORDER BY id")
	if spec.HasLimit {
		b.WriteString("\nLIMIT " + nextArg())
	}
	return b.String()
}

func (s *Statements) ListSQL(limit int64) string {
	if limit > 0 {
		return s.listSQL() + " LIMIT " + strconv.FormatInt(limit+1, 10)
	}
	return s.listSQL()
}

func (s *Statements) ListAfterSQL(limit int64) string {
	if limit > 0 {
		return s.listAfterSQL() + " LIMIT " + strconv.FormatInt(limit+1, 10)
	}
	return s.listAfterSQL()
}

func extraFieldsWithIndexOffset(extraFields []string, offset int) string {
	var extraFieldsStr string
	for i, f := range extraFields {
		extraFieldsStr += fmt.Sprintf(`
        AND (%s IS NULL OR %[1]s = $%d OR $%[2]d IS NULL)`, f, i+offset)
	}

	return extraFieldsStr
}
