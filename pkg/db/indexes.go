package db

import (
	"context"
	"database/sql"
	"fmt"
	"hash/fnv"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/archersmart/arkin/pkg/types"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
)

// FieldIndexSpec declares a single-column, composite, or partial index on a
// Resource table's core columns or Projection Field columns.
type FieldIndexSpec struct {
	// Name is an optional explicit index name. When empty, a deterministic name
	// is generated from the table name, columns, and partial predicate.
	Name string
	// Columns lists the indexed columns in order. Each entry may be a core
	// column ("namespace", "name", "id", "uid", "deleted") or a Projection Field
	// ("spec.workspaceUID" or "spec_workspaceUID"), optionally suffixed with
	// " ASC" or " DESC" (for example, "id DESC").
	Columns []string
	// LiveOnly adds a partial index predicate "WHERE deleted = 0" when true.
	LiveOnly bool
	// Where optionally supplies an additional SQL partial-index predicate.
	// When LiveOnly is also true, both conditions are combined with AND.
	Where string
}

// FieldQueryOptions configures an indexed, ordered keyset query over currently
// live Resources via Strategy.QueryByFields.
type FieldQueryOptions struct {
	// Namespace restricts results to a single namespace when non-empty.
	Namespace string
	// Equals filters live Resources by exact match on Projection Fields or core columns.
	Equals map[string]string
	// OrderBy selects the column or Projection Field to order results by.
	// Defaults to "id" (Revision Number) when empty.
	OrderBy string
	// Desc orders results descending when true, ascending when false.
	Desc bool
	// AfterRevision is the Revision Number keyset cursor for pagination.
	// When ordering by id: Desc=true returns rows with id < AfterRevision; Desc=false
	// returns rows with id > AfterRevision.
	// When ordering by a Projection Field or other column: paginates strictly past
	// (AfterValue, AfterRevision). If AfterValue is nil and AfterRevision > 0, the
	// cursor row's OrderBy column is resolved automatically inside the same read
	// snapshot (returning an error if that revision was compacted/purged).
	AfterRevision int64
	AfterValue    any
	// Limit bounds the maximum number of returned Resources (0 = unlimited).
	Limit int
}

var allowedCoreColumns = map[string]string{
	"id":          "id",
	"name":        "name",
	"namespace":   "namespace",
	"previous_id": "previous_id",
	"uid":         "uid",
	"created":     "created",
	"deleted":     "deleted",
}

func isValidSQLIdent(s string) bool {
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

func resolveAllowedColumn(raw string, extraFieldCols map[string]string) (string, error) {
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

	normalized := strings.ToLower(strings.ReplaceAll(trimmed, ".", "_"))
	for fieldName, col := range extraFieldCols {
		if strings.ToLower(fieldName) == lower || strings.ToLower(col) == normalized {
			return col, nil
		}
	}

	return "", fmt.Errorf("unknown column or projection field %q", raw)
}

func parseIndexColumnSpec(raw string, extraFieldCols map[string]string) (col string, dir string, err error) {
	parts := strings.Fields(raw)
	if len(parts) == 0 || len(parts) > 2 {
		return "", "", fmt.Errorf("invalid index column specification %q", raw)
	}
	col, err = resolveAllowedColumn(parts[0], extraFieldCols)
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

func generateFieldIndexName(tableName string, colExprs []string, liveOnly bool, where string) string {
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
	if len(name) <= 63 && isValidSQLIdent(name) {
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

func validateWherePredicate(where string) (string, error) {
	w := strings.TrimSpace(where)
	if w == "" {
		return "", nil
	}
	if strings.ContainsAny(w, ";") || strings.Contains(w, "--") || strings.Contains(w, "/*") || strings.Contains(w, "*/") {
		return "", fmt.Errorf("invalid index WHERE predicate %q", where)
	}
	return w, nil
}

func buildFieldIndexDDL(tableName string, spec FieldIndexSpec, extraFieldCols map[string]string) (string, error) {
	if len(spec.Columns) == 0 {
		return "", fmt.Errorf("field index spec requires at least one column")
	}

	colExprs := make([]string, 0, len(spec.Columns))
	for _, rawCol := range spec.Columns {
		col, dir, err := parseIndexColumnSpec(rawCol, extraFieldCols)
		if err != nil {
			return "", err
		}
		if dir != "" {
			colExprs = append(colExprs, col+" "+dir)
		} else {
			colExprs = append(colExprs, col)
		}
	}

	extraWhere, err := validateWherePredicate(spec.Where)
	if err != nil {
		return "", err
	}

	idxName := strings.TrimSpace(spec.Name)
	if idxName == "" {
		idxName = generateFieldIndexName(tableName, colExprs, spec.LiveOnly, extraWhere)
	} else if !isValidSQLIdent(idxName) {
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

func ensureFieldIndexesOnDB(ctx context.Context, sqlDB *sql.DB, tableName string, extraFieldCols map[string]string, specs []FieldIndexSpec) error {
	for _, spec := range specs {
		ddl, err := buildFieldIndexDDL(tableName, spec, extraFieldCols)
		if err != nil {
			return err
		}
		if _, err := sqlDB.ExecContext(ctx, ddl); err != nil {
			return err
		}
	}
	return nil
}

// EnsureFieldIndexes declaratively creates single-column, composite, or partial
// indexes on the Resource table for obj idempotently on both SQLite and Postgres.
func (f *Factory) EnsureFieldIndexes(ctx context.Context, obj types.Object, specs []FieldIndexSpec) error {
	if len(specs) == 0 {
		return nil
	}

	gvk, err := apiutil.GVKForObject(obj, f.schema)
	if err != nil {
		return err
	}

	tableName := strings.ToLower(gvk.Kind)
	if tn, ok := obj.(TableNamer); ok {
		tableName = tn.TableName()
	}

	var extraFieldCols map[string]string
	f.tablesMu.Lock()
	if ts, ok := f.tables[tableName]; ok && !ts.closed {
		extraFieldCols = ts.db.extraFieldColumns
	}
	f.tablesMu.Unlock()

	if extraFieldCols == nil {
		_, _, fieldNames, _, _, err := inspectObjectTemplates(f.schema, gvk)
		if err != nil {
			return err
		}
		extraFieldCols = make(map[string]string, len(fieldNames))
		for _, fn := range fieldNames {
			extraFieldCols[fn] = strings.ReplaceAll(fn, ".", "_")
		}
	}

	return ensureFieldIndexesOnDB(ctx, f.SQLDB, tableName, extraFieldCols, specs)
}

// QueryByFields queries currently live Resources using declared Projection Field
// indexes and ordered keyset pagination without requiring callers to hand-write
// NOT EXISTS (... newer.id > r.id) subqueries.
func (s *Strategy) QueryByFields(ctx context.Context, opts FieldQueryOptions) (types.ObjectList, error) {
	orderCol := "id"
	if strings.TrimSpace(opts.OrderBy) != "" {
		var err error
		orderCol, err = resolveAllowedColumn(opts.OrderBy, s.db.extraFieldColumns)
		if err != nil {
			return nil, err
		}
	}

	eqKeys := make([]string, 0, len(opts.Equals))
	eqCols := make(map[string]string, len(opts.Equals))
	for k := range opts.Equals {
		col, err := resolveAllowedColumn(k, s.db.extraFieldColumns)
		if err != nil {
			return nil, err
		}
		eqKeys = append(eqKeys, k)
		eqCols[k] = col
	}
	sort.Strings(eqKeys)

	tableName := s.db.stmt.TableName()
	quotedTable := fmt.Sprintf(`"%s"`, tableName)

	// Open a repeatable-read snapshot so cursor lookup (if needed), rows, and
	// ListMeta.ResourceVersion all come from the same consistent view.
	if _, err := s.db.prepareReadStmt(ctx, s.db.stmt.TableMetaSQL()); err != nil {
		return nil, err
	}

	txCtx, tx, err := s.db.beginReadTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  true,
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	var cursorVal any = opts.AfterValue
	hasCursor := opts.AfterRevision > 0
	if hasCursor && orderCol != "id" && cursorVal == nil {
		lookupSQL := fmt.Sprintf(`SELECT %s FROM %s WHERE id = $1`, orderCol, quotedTable)
		cursorStart := s.db.startQueryTimer()
		err := s.db.queryRowContext(txCtx, lookupSQL, opts.AfterRevision).Scan(&cursorVal)
		s.db.finishDBQuery("query_by_fields_cursor", cursorStart, true)
		if err != nil {
			if err == sql.ErrNoRows {
				return nil, fmt.Errorf("cursor revision %d not found or compacted; provide AfterValue to continue", opts.AfterRevision)
			}
			return nil, err
		}
	}

	var b strings.Builder
	argIdx := 1
	nextArg := func() string {
		p := "$" + strconv.Itoa(argIdx)
		argIdx++
		return p
	}
	args := make([]any, 0, 4+len(eqKeys))

	fmt.Fprintf(&b, `SELECT r.id, r.name, r.namespace, r.previous_id, r.uid,
       CASE WHEN r.created = 1 OR r.previous_id IS NULL THEN 1 ELSE 0 END AS created,
       r.deleted, r.value
FROM %s AS r
WHERE r.deleted = 0`, quotedTable)

	if opts.Namespace != "" {
		fmt.Fprintf(&b, "\n  AND r.namespace = %s", nextArg())
		args = append(args, opts.Namespace)
	}
	for _, k := range eqKeys {
		fmt.Fprintf(&b, "\n  AND r.%s = %s", eqCols[k], nextArg())
		args = append(args, opts.Equals[k])
	}

	if hasCursor {
		cmpOp := ">"
		if opts.Desc {
			cmpOp = "<"
		}
		if orderCol == "id" {
			fmt.Fprintf(&b, "\n  AND r.id %s %s", cmpOp, nextArg())
			args = append(args, opts.AfterRevision)
		} else if opts.Desc {
			// DESC NULLS LAST: non-NULL values appear before NULLs.
			if cursorVal == nil {
				pID := nextArg()
				fmt.Fprintf(&b, "\n  AND (r.%s IS NULL AND r.id < %s)", orderCol, pID)
				args = append(args, opts.AfterRevision)
			} else {
				pVal1 := nextArg()
				pVal2 := nextArg()
				pID := nextArg()
				fmt.Fprintf(&b, "\n  AND (r.%s IS NULL OR r.%s < %s OR (r.%s = %s AND r.id < %s))",
					orderCol, orderCol, pVal1, orderCol, pVal2, pID)
				args = append(args, cursorVal, cursorVal, opts.AfterRevision)
			}
		} else {
			// ASC NULLS FIRST: NULL values appear before non-NULL values.
			if cursorVal == nil {
				pID := nextArg()
				fmt.Fprintf(&b, "\n  AND (r.%s IS NOT NULL OR (r.%s IS NULL AND r.id > %s))", orderCol, orderCol, pID)
				args = append(args, opts.AfterRevision)
			} else {
				pVal1 := nextArg()
				pVal2 := nextArg()
				pID := nextArg()
				fmt.Fprintf(&b, "\n  AND (r.%s > %s OR (r.%s = %s AND r.id > %s))",
					orderCol, pVal1, orderCol, pVal2, pID)
				args = append(args, cursorVal, cursorVal, opts.AfterRevision)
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
		if opts.Desc {
			b.WriteString("\nORDER BY r.id DESC")
		} else {
			b.WriteString("\nORDER BY r.id ASC")
		}
	} else if opts.Desc {
		fmt.Fprintf(&b, "\nORDER BY r.%s DESC NULLS LAST, r.id DESC", orderCol)
	} else {
		fmt.Fprintf(&b, "\nORDER BY r.%s ASC NULLS FIRST, r.id ASC", orderCol)
	}

	if opts.Limit > 0 {
		fmt.Fprintf(&b, "\nLIMIT %s", nextArg())
		args = append(args, opts.Limit)
	}

	qStart := s.db.startQueryTimer()
	rows, err := s.db.queryPreparedRead(txCtx, b.String(), args...)
	if err != nil {
		s.db.finishDBQuery("query_by_fields", qStart, true)
		return nil, err
	}
	defer func() {
		_ = rows.Close()
		s.db.finishDBQuery("query_by_fields", qStart, true)
	}()

	var objs []runtime.Object
	for rows.Next() {
		var (
			r       record
			created sql.NullInt16
		)
		if err := rows.Scan(
			&r.id, &r.name, &r.namespace, &r.previousID, &r.uid, &created, &r.deleted, &r.value,
		); err != nil {
			return nil, err
		}
		if created.Valid {
			r.created = created.Int16
		}
		obj := s.New()
		if err := r.Unmarshal(obj); err != nil {
			return nil, err
		}
		objs = append(objs, obj)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	tableMeta, err := s.db.getTableMeta(txCtx)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}

	listResult := s.NewList()
	listResult.SetResourceVersion(strconv.FormatInt(tableMeta.ListID, 10))
	return listResult, meta.SetList(listResult, objs)
}

func (f *Factory) fieldIndexesFor(tableName, gvkKind string) []FieldIndexSpec {
	if len(f.opts.fieldIndexes) == 0 {
		return nil
	}
	normTable := normalizeKindName(tableName)
	normKind := normalizeKindName(gvkKind)
	var out []FieldIndexSpec
	if specs, ok := f.opts.fieldIndexes[normTable]; ok {
		out = append(out, specs...)
	}
	if normKind != normTable {
		if specs, ok := f.opts.fieldIndexes[normKind]; ok {
			out = append(out, specs...)
		}
	}
	return out
}

func cloneFieldIndexSpecs(specs []FieldIndexSpec) []FieldIndexSpec {
	out := make([]FieldIndexSpec, len(specs))
	for i, sp := range specs {
		out[i] = FieldIndexSpec{
			Name:     sp.Name,
			Columns:  slices.Clone(sp.Columns),
			LiveOnly: sp.LiveOnly,
			Where:    sp.Where,
		}
	}
	return out
}
