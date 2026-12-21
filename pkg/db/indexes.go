package db

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/archersmart/arkin/pkg/db/statements"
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

func ensureFieldIndexesOnDB(ctx context.Context, sqlDB *sql.DB, tableName string, extraFieldCols map[string]string, specs []FieldIndexSpec) error {
	for _, spec := range specs {
		ddl, err := statements.BuildFieldIndexDDL(tableName, statements.FieldIndexDDLSpec{
			Name:     spec.Name,
			Columns:  spec.Columns,
			LiveOnly: spec.LiveOnly,
			Where:    spec.Where,
		}, extraFieldCols)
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
	if te, ok := f.tables[tableName]; ok && !te.closed {
		extraFieldCols = te.db.extraFieldColumns
	}
	f.tablesMu.Unlock()

	if extraFieldCols == nil {
		_, _, fieldNames, _, _, err := inspectObjectTemplates(f.schema, gvk)
		if err != nil {
			return err
		}
		extraFieldCols = make(map[string]string, len(fieldNames))
		for _, fn := range fieldNames {
			extraFieldCols[fn] = statements.NormalizeColumnName(fn)
		}
	}

	return ensureFieldIndexesOnDB(ctx, f.SQLDB, tableName, extraFieldCols, specs)
}

// QueryByFields queries currently live Resources using declared Projection Field
// indexes and ordered keyset pagination without requiring callers to hand-write
// NOT EXISTS (... newer.id > r.id) subqueries.
func (s *Strategy) QueryByFields(ctx context.Context, opts FieldQueryOptions) (types.ObjectList, error) {
	return s.engine.QueryByFields(ctx, opts)
}

func (te *tableEngine) QueryByFields(ctx context.Context, opts FieldQueryOptions) (types.ObjectList, error) {
	orderCol := "id"
	if strings.TrimSpace(opts.OrderBy) != "" {
		var err error
		orderCol, err = statements.ResolveColumn(opts.OrderBy, te.db.extraFieldColumns)
		if err != nil {
			return nil, err
		}
	}

	eqKeys := make([]string, 0, len(opts.Equals))
	eqCols := make(map[string]string, len(opts.Equals))
	for k := range opts.Equals {
		col, err := statements.ResolveColumn(k, te.db.extraFieldColumns)
		if err != nil {
			return nil, err
		}
		eqKeys = append(eqKeys, k)
		eqCols[k] = col
	}
	sort.Strings(eqKeys)

	eqFilters := make([]statements.FieldEqFilter, 0, len(eqKeys))
	for _, k := range eqKeys {
		eqFilters = append(eqFilters, statements.FieldEqFilter{
			Column: eqCols[k],
			Value:  opts.Equals[k],
		})
	}

	// Open a repeatable-read snapshot so cursor lookup (if needed), rows, and
	// ListMeta.ResourceVersion all come from the same consistent view.
	if _, err := te.db.prepareReadStmt(ctx, te.db.stmt.TableMetaSQL()); err != nil {
		return nil, err
	}

	txCtx, tx, err := te.db.beginReadTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  true,
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	cursorVal := opts.AfterValue
	hasCursor := opts.AfterRevision > 0
	if hasCursor && orderCol != "id" && cursorVal == nil {
		lookupSQL := te.db.stmt.CursorValueLookupSQL(orderCol)
		cursorStart := te.db.startQueryTimer()
		err := te.db.queryRowContext(txCtx, lookupSQL, opts.AfterRevision).Scan(&cursorVal)
		te.db.finishDBQuery("query_by_fields_cursor", cursorStart, true)
		if err != nil {
			if err == sql.ErrNoRows {
				return nil, fmt.Errorf("cursor revision %d not found or compacted; provide AfterValue to continue", opts.AfterRevision)
			}
			return nil, err
		}
	}

	querySQL, args := te.db.stmt.BuildFieldQuerySQL(statements.FieldQuerySpec{
		Namespace:     opts.Namespace,
		Equals:        eqFilters,
		OrderCol:      orderCol,
		Desc:          opts.Desc,
		HasCursor:     hasCursor,
		AfterRevision: opts.AfterRevision,
		CursorValue:   cursorVal,
		Limit:         int64(opts.Limit),
	})

	qStart := te.db.startQueryTimer()
	rows, err := te.db.queryPreparedRead(txCtx, querySQL, args...)
	if err != nil {
		te.db.finishDBQuery("query_by_fields", qStart, true)
		return nil, err
	}
	defer func() {
		_ = rows.Close()
		te.db.finishDBQuery("query_by_fields", qStart, true)
	}()

	var objs []runtime.Object
	for rows.Next() {
		r, err := scanRecord(rows)
		if err != nil {
			return nil, err
		}
		obj := te.New()
		if err := r.Unmarshal(obj); err != nil {
			return nil, err
		}
		objs = append(objs, obj)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	tableMeta, err := te.db.getTableMeta(txCtx)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}

	listResult := te.NewList()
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
