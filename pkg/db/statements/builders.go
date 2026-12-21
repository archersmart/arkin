package statements

import (
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
)

var allowedCoreColumns = map[string]string{
	"id":          "id",
	"name":        "name",
	"namespace":   "namespace",
	"previous_id": "previous_id",
	"uid":         "uid",
	"created":     "created",
	"deleted":     "deleted",
}

// NormalizeColumnName converts a dotted Projection Field path into its SQL column name.
func NormalizeColumnName(field string) string {
	return strings.ReplaceAll(field, ".", "_")
}

// IsValidSQLIdent reports whether s is a safe unquoted SQL identifier up to 63 bytes.
func IsValidSQLIdent(s string) bool {
	if len(s) == 0 || len(s) > 63 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if !isLetter && !isDigit {
			return false
		}
	}
	return true
}

// ResolveColumn maps a user-supplied core column or Projection Field name to its
// validated SQL column name.
func ResolveColumn(raw string, extraFieldCols map[string]string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("empty column name")
	}

	lower := strings.ToLower(trimmed)
	if col, ok := allowedCoreColumns[lower]; ok {
		return col, nil
	}

	if col, ok := extraFieldCols[trimmed]; ok {
		return col, nil
	}

	normalized := strings.ToLower(NormalizeColumnName(trimmed))
	for fieldName, col := range extraFieldCols {
		if strings.ToLower(fieldName) == lower || strings.ToLower(col) == normalized {
			return col, nil
		}
	}

	return "", fmt.Errorf("unknown column or projection field %q", raw)
}

// ParseIndexColumnSpec validates a column specification with an optional ASC/DESC direction.
func ParseIndexColumnSpec(raw string, extraFieldCols map[string]string) (col string, dir string, err error) {
	parts := strings.Fields(raw)
	if len(parts) == 0 || len(parts) > 2 {
		return "", "", fmt.Errorf("invalid index column specification %q", raw)
	}
	col, err = ResolveColumn(parts[0], extraFieldCols)
	if err != nil {
		return "", "", err
	}
	if len(parts) == 2 {
		switch strings.ToUpper(parts[1]) {
		case "ASC":
			dir = "ASC"
		case "DESC":
			dir = "DESC"
		default:
			return "", "", fmt.Errorf("invalid sort direction %q in %q", parts[1], raw)
		}
	}
	return col, dir, nil
}

// GenerateFieldIndexName builds a deterministic SQL identifier (<=63 bytes) for a field index.
func GenerateFieldIndexName(tableName string, colExprs []string, liveOnly bool, where string) string {
	var parts []string
	parts = append(parts, "idx", strings.ToLower(tableName))
	for _, expr := range colExprs {
		cleaned := strings.ToLower(strings.ReplaceAll(expr, " ", "_"))
		parts = append(parts, cleaned)
	}
	if liveOnly {
		parts = append(parts, "live")
	}
	if where != "" {
		h := fnv.New32a()
		_, _ = h.Write([]byte(where))
		parts = append(parts, fmt.Sprintf("w%x", h.Sum32()))
	}
	name := strings.Join(parts, "_")
	if len(name) <= 63 && IsValidSQLIdent(name) {
		return name
	}

	h := fnv.New64a()
	_, _ = h.Write([]byte(name))
	suffix := fmt.Sprintf("_%08x", h.Sum64()&0xffffffff)
	prefixLen := 63 - len(suffix)
	if prefixLen > len(name) {
		prefixLen = len(name)
	}
	return name[:prefixLen] + suffix
}

// ValidateWherePredicate rejects SQL comments and statement terminators in a partial-index WHERE predicate.
func ValidateWherePredicate(where string) (string, error) {
	w := strings.TrimSpace(where)
	if w == "" {
		return "", nil
	}
	if strings.ContainsAny(w, ";") || strings.Contains(w, "--") || strings.Contains(w, "/*") || strings.Contains(w, "*/") {
		return "", fmt.Errorf("invalid index WHERE predicate %q", where)
	}
	return w, nil
}

// FieldIndexDDLSpec describes a declarative index on core or Projection Field columns.
type FieldIndexDDLSpec struct {
	Name     string
	Columns  []string
	LiveOnly bool
	Where    string
}

// BuildFieldIndexDDL constructs an idempotent CREATE INDEX statement for a Resource table.
func BuildFieldIndexDDL(tableName string, spec FieldIndexDDLSpec, extraFieldCols map[string]string) (string, error) {
	if len(spec.Columns) == 0 {
		return "", fmt.Errorf("field index spec requires at least one column")
	}

	colExprs := make([]string, 0, len(spec.Columns))
	for _, rawCol := range spec.Columns {
		col, dir, err := ParseIndexColumnSpec(rawCol, extraFieldCols)
		if err != nil {
			return "", err
		}
		if dir != "" {
			colExprs = append(colExprs, col+" "+dir)
		} else {
			colExprs = append(colExprs, col)
		}
	}

	extraWhere, err := ValidateWherePredicate(spec.Where)
	if err != nil {
		return "", err
	}

	idxName := strings.TrimSpace(spec.Name)
	if idxName == "" {
		idxName = GenerateFieldIndexName(tableName, colExprs, spec.LiveOnly, extraWhere)
	} else if !IsValidSQLIdent(idxName) {
		return "", fmt.Errorf("invalid index name %q", idxName)
	}

	var whereParts []string
	if spec.LiveOnly {
		whereParts = append(whereParts, "deleted = 0")
	}
	if extraWhere != "" {
		whereParts = append(whereParts, "("+extraWhere+")")
	}

	ddl := fmt.Sprintf(`CREATE INDEX IF NOT EXISTS "%s" ON "%s" (%s)`, idxName, tableName, strings.Join(colExprs, ", "))
	if len(whereParts) > 0 {
		ddl += " WHERE " + strings.Join(whereParts, " AND ")
	}
	return ddl, nil
}

// CompactEstimatePurgeBytesSQL returns a query estimating total JSON payload bytes
// that the next CompactSQL batch will remove. It derives directly from CompactSQL
// so the selection predicate can never drift from compaction.
func (s *Statements) CompactEstimatePurgeBytesSQL() string {
	return estimateBytesFromBatchMutation(s.CompactSQL(), s.tableName)
}

// CompactEstimateStripBytesSQL returns a query estimating total JSON payload bytes
// that the next CompactStripSQL batch will zero out. It derives directly from
// CompactStripSQL so the selection predicate can never drift from compaction.
func (s *Statements) CompactEstimateStripBytesSQL() string {
	return estimateBytesFromBatchMutation(s.CompactStripSQL(), s.tableName)
}

func estimateBytesFromBatchMutation(mutationSQL, tableName string) string {
	if mutationSQL == "" {
		return ""
	}
	lower := strings.ToLower(mutationSQL)
	idx := strings.Index(lower, "where id in")
	if idx < 0 {
		return ""
	}
	whereClause := strings.TrimSuffix(strings.TrimSpace(mutationSQL[idx:]), ";")
	return fmt.Sprintf(`SELECT COALESCE(SUM(LENGTH(value)), 0) FROM "%s" %s`, tableName, whereClause)
}

// RetentionScanSQL returns a query selecting the latest Revision per (namespace, name)
// along with its grouping key column for retention evaluation.
func (s *Statements) RetentionScanSQL(keyColumn string) string {
	quotedTable := fmt.Sprintf(`"%s"`, s.tableName)
	return fmt.Sprintf(`SELECT id, namespace, name, deleted, value, COALESCE(CAST(%s AS TEXT), '')
FROM (
    SELECT id, namespace, name, deleted, value, %s,
           row_number() OVER (PARTITION BY namespace, name ORDER BY id DESC) AS rn
    FROM %s
) AS latest
WHERE rn = 1`, keyColumn, keyColumn, quotedTable)
}

// RetentionCheckNewerSQL returns a query counting Revisions newer than a candidate Revision.
func (s *Statements) RetentionCheckNewerSQL() string {
	return fmt.Sprintf(`SELECT COUNT(*) FROM "%s" WHERE namespace = $1 AND name = $2 AND id > $3`, s.tableName)
}

// RetentionSumBytesSQL returns a query summing payload bytes to be purged for a Resource up to a Revision.
func (s *Statements) RetentionSumBytesSQL() string {
	return fmt.Sprintf(`SELECT COALESCE(SUM(LENGTH(value)), 0) FROM "%s" WHERE namespace = $1 AND name = $2 AND id <= $3`, s.tableName)
}

// RetentionDeleteSQL returns a query physically deleting all Revisions of a Resource up to a Revision.
func (s *Statements) RetentionDeleteSQL() string {
	return fmt.Sprintf(`DELETE FROM "%s" WHERE namespace = $1 AND name = $2 AND id <= $3`, s.tableName)
}

// RetentionHighestRevisionSQL returns a dialect-aware query returning the maximum
// Revision Number across the Resource table and the Revision Watermark table.
func (s *Statements) RetentionHighestRevisionSQL() string {
	return fmt.Sprintf(
		`SELECT %s(COALESCE((SELECT MAX(id) FROM "%s"), 0), COALESCE((SELECT id FROM compaction WHERE name = $1), 0))`,
		s.maxFunc(), s.tableName,
	)
}

// RetentionUpsertWatermarkSQL returns a dialect-aware upsert that monotonically
// advances the table's Revision Watermark in the compaction table.
func (s *Statements) RetentionUpsertWatermarkSQL() string {
	if s.postgres {
		return `INSERT INTO compaction(name, id) VALUES ($1, $2) ON CONFLICT (name) DO UPDATE SET id = GREATEST(compaction.id, EXCLUDED.id)`
	}
	return `INSERT INTO compaction(name, id) VALUES ($1, $2) ON CONFLICT (name) DO UPDATE SET id = MAX(compaction.id, excluded.id)`
}

// CursorValueLookupSQL returns a query looking up the ordering column value for a cursor Revision.
func (s *Statements) CursorValueLookupSQL(orderCol string) string {
	return fmt.Sprintf(`SELECT %s FROM "%s" WHERE id = $1`, orderCol, s.tableName)
}

// FieldEqFilter describes a single equality filter on a validated SQL column.
type FieldEqFilter struct {
	Column string
	Value  string
}

// FieldQuerySpec describes a live-Resource keyset query over validated columns.
type FieldQuerySpec struct {
	Namespace     string
	Equals        []FieldEqFilter
	OrderCol      string
	Desc          bool
	HasCursor     bool
	AfterRevision int64
	CursorValue   any
	Limit         int64
}

// BuildFieldQuerySQL constructs a live-Resource keyset query and its bound arguments.
func (s *Statements) BuildFieldQuerySQL(spec FieldQuerySpec) (string, []any) {
	orderCol := spec.OrderCol
	if orderCol == "" {
		orderCol = "id"
	}
	quotedTable := fmt.Sprintf(`"%s"`, s.tableName)

	var b strings.Builder
	argIdx := 1
	nextArg := func() string {
		p := "$" + strconv.Itoa(argIdx)
		argIdx++
		return p
	}
	args := make([]any, 0, 4+len(spec.Equals))

	fmt.Fprintf(&b, `SELECT r.id, r.name, r.namespace, r.previous_id, r.uid,
       CASE WHEN r.created = 1 OR r.previous_id IS NULL THEN 1 ELSE 0 END AS created,
       r.deleted, r.value
FROM %s AS r
WHERE r.deleted = 0`, quotedTable)

	if spec.Namespace != "" {
		fmt.Fprintf(&b, "\n  AND r.namespace = %s", nextArg())
		args = append(args, spec.Namespace)
	}
	for _, eq := range spec.Equals {
		fmt.Fprintf(&b, "\n  AND r.%s = %s", eq.Column, nextArg())
		args = append(args, eq.Value)
	}

	if spec.HasCursor {
		cmpOp := ">"
		if spec.Desc {
			cmpOp = "<"
		}
		if orderCol == "id" {
			fmt.Fprintf(&b, "\n  AND r.id %s %s", cmpOp, nextArg())
			args = append(args, spec.AfterRevision)
		} else if spec.Desc {
			// DESC NULLS LAST: non-NULL values appear before NULLs.
			if spec.CursorValue == nil {
				pID := nextArg()
				fmt.Fprintf(&b, "\n  AND (r.%s IS NULL AND r.id < %s)", orderCol, pID)
				args = append(args, spec.AfterRevision)
			} else {
				pVal1 := nextArg()
				pVal2 := nextArg()
				pID := nextArg()
				fmt.Fprintf(&b, "\n  AND (r.%s IS NULL OR r.%s < %s OR (r.%s = %s AND r.id < %s))",
					orderCol, orderCol, pVal1, orderCol, pVal2, pID)
				args = append(args, spec.CursorValue, spec.CursorValue, spec.AfterRevision)
			}
		} else {
			// ASC NULLS FIRST: NULL values appear before non-NULL values.
			if spec.CursorValue == nil {
				pID := nextArg()
				fmt.Fprintf(&b, "\n  AND (r.%s IS NOT NULL OR (r.%s IS NULL AND r.id > %s))", orderCol, orderCol, pID)
				args = append(args, spec.AfterRevision)
			} else {
				pVal1 := nextArg()
				pVal2 := nextArg()
				pID := nextArg()
				fmt.Fprintf(&b, "\n  AND (r.%s > %s OR (r.%s = %s AND r.id > %s))",
					orderCol, pVal1, orderCol, pVal2, pID)
				args = append(args, spec.CursorValue, spec.CursorValue, spec.AfterRevision)
			}
		}
	}

	fmt.Fprintf(&b, `
  AND NOT EXISTS (
      SELECT 1 FROM %s AS newer
      WHERE newer.namespace = r.namespace
        AND newer.name = r.name
        AND newer.id > r.id
  )`, quotedTable)

	if orderCol == "id" {
		if spec.Desc {
			b.WriteString("\nORDER BY r.id DESC")
		} else {
			b.WriteString("\nORDER BY r.id ASC")
		}
	} else if spec.Desc {
		fmt.Fprintf(&b, "\nORDER BY r.%s DESC NULLS LAST, r.id DESC", orderCol)
	} else {
		fmt.Fprintf(&b, "\nORDER BY r.%s ASC NULLS FIRST, r.id ASC", orderCol)
	}

	if spec.Limit > 0 {
		fmt.Fprintf(&b, "\nLIMIT %s", nextArg())
		args = append(args, spec.Limit)
	}

	return b.String(), args
}
