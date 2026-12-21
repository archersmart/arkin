package db

import (
	"bytes"
	"context"
	"database/sql"
	_ "embed"
	"strings"
	"sync"
	"time"

	"github.com/archersmart/arkin/pkg/db/errors"
	"github.com/archersmart/arkin/pkg/db/statements"
	kotel "github.com/archersmart/arkin/pkg/otel"
	"go.opentelemetry.io/otel/trace"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/selection"
)

const maxCachedStmts = 128

type stmtCache struct {
	mu    sync.RWMutex
	stmts map[string]*sql.Stmt
}

func newStmtCache() *stmtCache {
	return &stmtCache{
		stmts: make(map[string]*sql.Stmt, 16),
	}
}

func (c *stmtCache) get(query string) *sql.Stmt {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	st := c.stmts[query]
	c.mu.RUnlock()
	return st
}

func (c *stmtCache) closeAll() {
	if c == nil {
		return
	}
	c.mu.Lock()
	old := c.stmts
	c.stmts = make(map[string]*sql.Stmt, 16)
	c.mu.Unlock()

	for _, st := range old {
		_ = st.Close()
	}
}

type db struct {
	sqlDB     *sql.DB
	readSQLDB *sql.DB
	stmt      *statements.Statements
	dialect   dialect
	gvk       schema.GroupVersionKind
	// notify announces every write on the shared LISTEN/NOTIFY channel. Off unless
	// New was given a Listener, since otherwise nothing is listening.
	notify             bool
	originID           string
	clusterScoped      bool
	compactionReady    bool
	metrics            MetricsRecorder
	slowQueryThreshold time.Duration
	writerWait         *poolWaitTracker
	readerWait         *poolWaitTracker
	extraFieldNames    map[string]int
	extraFieldColumns  map[string]string

	stmts     *stmtCache
	readStmts *stmtCache
}

func (d *db) getDialect() dialect {
	if d.dialect != nil {
		return d.dialect
	}
	return dialectFor(d.stmt != nil && d.stmt.Postgres())
}

func (d *db) readerDB() *sql.DB {
	if d.readSQLDB != nil {
		return d.readSQLDB
	}
	return d.sqlDB
}

func (d *db) readerStmts() *stmtCache {
	if d.readSQLDB != nil && d.readSQLDB != d.sqlDB {
		return d.readStmts
	}
	return d.stmts
}

func (d *db) Close() {
	d.closeStmts()
}

func (d *db) closeStmts() {
	d.stmts.closeAll()
	if d.readStmts != nil && d.readStmts != d.stmts {
		d.readStmts.closeAll()
	}
}

// prepareStmt returns a cached prepared statement on the writer pool.
// It never calls PrepareContext when ctx already holds a transaction, avoiding
// deadlocks on single-connection SQLite pools.
func (d *db) prepareStmt(ctx context.Context, query string) (*sql.Stmt, error) {
	return d.prepareStmtOn(ctx, d.sqlDB, d.stmts, query)
}

// prepareReadStmt returns a cached prepared statement on the reader pool.
func (d *db) prepareReadStmt(ctx context.Context, query string) (*sql.Stmt, error) {
	return d.prepareStmtOn(ctx, d.readerDB(), d.readerStmts(), query)
}

func (d *db) prepareStmtOn(ctx context.Context, targetDB *sql.DB, cache *stmtCache, query string) (*sql.Stmt, error) {
	if query == "" || cache == nil {
		return nil, nil
	}
	if _, inTx := ctx.Value(txKey{}).(txContext); inTx {
		return cache.get(query), nil
	}

	cache.mu.RLock()
	if st, ok := cache.stmts[query]; ok {
		cache.mu.RUnlock()
		return st, nil
	}
	full := len(cache.stmts) >= maxCachedStmts
	cache.mu.RUnlock()
	if full {
		return nil, nil
	}

	st, err := targetDB.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}

	cache.mu.Lock()
	if cache.stmts == nil {
		cache.stmts = make(map[string]*sql.Stmt, 16)
	}
	if existing, ok := cache.stmts[query]; ok {
		cache.mu.Unlock()
		_ = st.Close()
		return existing, nil
	}
	if len(cache.stmts) >= maxCachedStmts {
		cache.mu.Unlock()
		_ = st.Close()
		return nil, nil
	}
	cache.stmts[query] = st
	cache.mu.Unlock()
	return st, nil
}

func (d *db) queryPreparedRead(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if tc, ok := ctx.Value(txKey{}).(txContext); ok {
		if st := tc.cache.get(query); st != nil {
			return tc.tx.StmtContext(ctx, st).QueryContext(ctx, args...)
		}
		return tc.tx.QueryContext(ctx, query, args...)
	}
	st, err := d.prepareReadStmt(ctx, query)
	if err != nil {
		return nil, err
	}
	if st != nil {
		return st.QueryContext(ctx, args...)
	}
	return d.readerDB().QueryContext(ctx, query, args...)
}

func (d *db) queryRowPrepared(ctx context.Context, query string, args ...any) (*sql.Row, error) {
	if tc, ok := ctx.Value(txKey{}).(txContext); ok {
		if st := tc.cache.get(query); st != nil {
			return tc.tx.StmtContext(ctx, st).QueryRowContext(ctx, args...), nil
		}
		return tc.tx.QueryRowContext(ctx, query, args...), nil
	}
	st, err := d.prepareStmt(ctx, query)
	if err != nil {
		return nil, err
	}
	if st != nil {
		return st.QueryRowContext(ctx, args...), nil
	}
	return d.sqlDB.QueryRowContext(ctx, query, args...), nil
}

func (d *db) queryRowPreparedRead(ctx context.Context, query string, args ...any) (*sql.Row, error) {
	if tc, ok := ctx.Value(txKey{}).(txContext); ok {
		if st := tc.cache.get(query); st != nil {
			return tc.tx.StmtContext(ctx, st).QueryRowContext(ctx, args...), nil
		}
		return tc.tx.QueryRowContext(ctx, query, args...), nil
	}
	st, err := d.prepareReadStmt(ctx, query)
	if err != nil {
		return nil, err
	}
	if st != nil {
		return st.QueryRowContext(ctx, args...), nil
	}
	return d.readerDB().QueryRowContext(ctx, query, args...), nil
}

func (d *db) execPrepared(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if query == "" {
		return nil, nil
	}
	if tc, ok := ctx.Value(txKey{}).(txContext); ok {
		if st := tc.cache.get(query); st != nil {
			return tc.tx.StmtContext(ctx, st).ExecContext(ctx, args...)
		}
		return tc.tx.ExecContext(ctx, query, args...)
	}
	st, err := d.prepareStmt(ctx, query)
	if err != nil {
		return nil, err
	}
	if st != nil {
		return st.ExecContext(ctx, args...)
	}
	return d.sqlDB.ExecContext(ctx, query, args...)
}

func (d *db) migrate(ctx context.Context, extraColumnNames, indexFields []string) error {
	if d.stmts == nil {
		d.stmts = newStmtCache()
	}
	if d.readSQLDB != nil && d.readSQLDB != d.sqlDB && d.readStmts == nil {
		d.readStmts = newStmtCache()
	}
	d.extraFieldNames = make(map[string]int, len(extraColumnNames))
	d.extraFieldColumns = make(map[string]string, len(extraColumnNames))
	for i, name := range extraColumnNames {
		d.extraFieldNames[name] = i
		d.extraFieldColumns[name] = statements.NormalizeColumnName(name)
	}

	return d.getDialect().MigrateTable(ctx, d, extraColumnNames, indexFields)
}

func normalizeIndexColumns(fields []string) []string {
	var cols []string
	for _, f := range fields {
		if f != "" {
			cols = append(cols, strings.ToLower(statements.NormalizeColumnName(f)))
		}
	}
	return cols
}

type txKey struct{}

type txContext struct {
	tx    *sql.Tx
	cache *stmtCache
}

func (d *db) execContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if query == "" {
		return nil, nil
	}
	if tc, ok := ctx.Value(txKey{}).(txContext); ok {
		return tc.tx.ExecContext(ctx, query, args...)
	}
	return d.sqlDB.ExecContext(ctx, query, args...)
}

func (d *db) queryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if tc, ok := ctx.Value(txKey{}).(txContext); ok {
		return tc.tx.QueryContext(ctx, query, args...)
	}
	return d.sqlDB.QueryContext(ctx, query, args...)
}

func (d *db) queryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	if tc, ok := ctx.Value(txKey{}).(txContext); ok {
		return tc.tx.QueryRowContext(ctx, query, args...)
	}
	return d.sqlDB.QueryRowContext(ctx, query, args...)
}

type tx interface {
	Rollback() error
	Commit() error
}

type noopTx struct{}

func (n noopTx) Rollback() error {
	return nil
}

func (n noopTx) Commit() error {
	return nil
}

func (d *db) beginTx(ctx context.Context, options *sql.TxOptions) (context.Context, tx, error) {
	return d.beginTxOn(ctx, d.sqlDB, d.stmts, options)
}

func (d *db) beginReadTx(ctx context.Context, options *sql.TxOptions) (context.Context, tx, error) {
	return d.beginTxOn(ctx, d.readerDB(), d.readerStmts(), options)
}

func (d *db) beginTxOn(ctx context.Context, targetDB *sql.DB, cache *stmtCache, options *sql.TxOptions) (context.Context, tx, error) {
	_, ok := ctx.Value(txKey{}).(txContext)
	if ok {
		// don't actually nest transactions
		return ctx, noopTx{}, nil
	}
	tx, err := targetDB.BeginTx(ctx, options)
	if err != nil {
		return ctx, nil, err
	}
	return context.WithValue(ctx, txKey{}, txContext{tx: tx, cache: cache}), tx, nil
}

func (d *db) startQueryTimer() time.Time {
	if d.metrics == nil {
		return time.Time{}
	}
	return time.Now()
}

func (d *db) samplePoolWait(isRead bool) {
	if d.metrics == nil {
		return
	}
	if isRead && d.readSQLDB != nil && d.readSQLDB != d.sqlDB {
		d.readerWait.sample(d.readSQLDB, "reader", d.metrics)
		return
	}
	d.writerWait.sample(d.sqlDB, "writer", d.metrics)
}

func (d *db) finishDBQuery(op string, start time.Time, isRead bool) {
	if d.metrics == nil {
		return
	}
	d.metrics.IncDBQuery(d.stmt.TableName(), op)
	d.samplePoolWait(isRead)
	if !start.IsZero() {
		elapsed := time.Since(start)
		threshold := d.slowQueryThreshold
		if threshold <= 0 {
			threshold = defaultSlowQueryThreshold
		}
		if elapsed >= threshold {
			d.metrics.RecordSlowQuery(d.stmt.TableName(), op, elapsed)
		}
	}
}

func (d *db) get(ctx context.Context, namespace, name string) (*record, error) {
	start := d.startQueryTimer()
	row, err := d.queryRowPreparedRead(ctx, d.stmt.GetSQL(), namespace, name)
	if err != nil {
		d.finishDBQuery("get", start, true)
		return nil, err
	}
	rec, err := d.scanSingleRow(row)
	d.finishDBQuery("get", start, true)
	if err == nil {
		if rec.deleted != 0 {
			return nil, errors.NewNotFound(d.gvk, name)
		}
		return rec, nil
	}
	if err != sql.ErrNoRows {
		return nil, err
	}

	// Preserve cross-namespace lookup when callers pass empty namespace on a
	// namespaced (or unscoped test) table.
	if namespace == "" && !d.clusterScoped {
		byNameStart := d.startQueryTimer()
		row, err = d.queryRowPreparedRead(ctx, d.stmt.GetByNameSQL(), name)
		if err != nil {
			d.finishDBQuery("get_by_name", byNameStart, true)
			return nil, err
		}
		rec, err = d.scanSingleRow(row)
		d.finishDBQuery("get_by_name", byNameStart, true)
		if err == nil {
			if rec.deleted != 0 {
				return nil, errors.NewNotFound(d.gvk, name)
			}
			return rec, nil
		}
		if err != sql.ErrNoRows {
			return nil, err
		}
	}

	return nil, errors.NewNotFound(d.gvk, name)
}

type rowScanner interface {
	Scan(dest ...any) error
}

// scanRecord decodes the 8 core Revision columns into a record.
func scanRecord(scanner rowScanner) (record, error) {
	var (
		r       record
		created sql.NullInt16
	)
	if err := scanner.Scan(
		&r.id, &r.name, &r.namespace, &r.previousID, &r.uid, &created, &r.deleted, &r.value,
	); err != nil {
		return record{}, err
	}
	if created.Valid {
		r.created = created.Int16
	}
	return r, nil
}

// scanListRecord decodes tableMeta plus the 8 core Revision columns from a list row.
func scanListRecord(scanner rowScanner, meta *tableMeta) (record, error) {
	var (
		r       record
		created sql.NullInt16
	)
	if err := scanner.Scan(
		&meta.ListID,
		&meta.CompactionID,
		&r.id, &r.name, &r.namespace, &r.previousID, &r.uid, &created, &r.deleted, &r.value,
	); err != nil {
		return record{}, err
	}
	if created.Valid {
		r.created = created.Int16
	}
	return r, nil
}

func (d *db) scanSingleRow(row *sql.Row) (*record, error) {
	r, err := scanRecord(row)
	if err != nil {
		return nil, err
	}
	return &r, nil
}

type tableMeta struct {
	ListID       int64
	CompactionID int64
}

// list after=true will return all records after rev, whereas after=false it will return just the latest resourceVersion
// for each name,namespace pair for all records <= rev
func (d *db) list(ctx context.Context, namespace, name *string, rev int64, after bool, cont, limit int64, fieldSelector fields.Selector) (tableMeta, []record, error) {
	if kotel.Enabled(ctx, kotel.LevelVerbose) {
		var span trace.Span
		ctx, span = kotel.StartSpanLevelIfParent(ctx, tracer, kotel.LevelVerbose, "dbList")
		defer span.End()
	}

	if cont > 0 && rev <= 0 {
		panic("rev must be set when cont is set")
	}
	if after && cont != 0 {
		panic("cont must be zero when after is true")
	}

	var (
		fieldFilters []statements.FieldFilter
		fieldVals    []any
	)
	if fieldSelector != nil {
		for _, r := range fieldSelector.Requirements() {
			col, ok := d.extraFieldColumns[r.Field]
			if !ok {
				continue
			}
			switch r.Operator {
			case selection.Equals, selection.DoubleEquals:
				fieldFilters = append(fieldFilters, statements.FieldFilter{
					Column: col,
					Op:     statements.FieldOpEquals,
				})
				fieldVals = append(fieldVals, r.Value)
			case selection.NotEquals:
				fieldFilters = append(fieldFilters, statements.FieldFilter{
					Column: col,
					Op:     statements.FieldOpNotEquals,
				})
				fieldVals = append(fieldVals, r.Value)
			}
		}
	}

	query, args := d.buildListQuery(namespace, name, rev, after, cont, limit, fieldFilters, fieldVals)

	// Prepare statements before opening the read transaction so single-connection
	// SQLite pools cannot deadlock calling PrepareContext while holding a tx.
	if _, err := d.prepareReadStmt(ctx, query); err != nil {
		return tableMeta{}, nil, err
	}
	if _, err := d.prepareReadStmt(ctx, d.stmt.TableMetaSQL()); err != nil {
		return tableMeta{}, nil, err
	}

	ctx, tx, err := d.beginReadTx(ctx, &sql.TxOptions{
		// Repeatable read is needed to ensure that the ListID is consistent across multiple queries
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  true,
	})
	if err != nil {
		return tableMeta{}, nil, err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	meta, records, err := d.doList(ctx, query, args)
	if err != nil {
		return tableMeta{}, nil, err
	}

	// Fetch table metadata whenever the query returned no rows (so meta was never
	// populated by rows.Scan) before overwriting ListID with the requested revision.
	// Repeatable-read isolation ensures the metadata reflects the same snapshot.
	if len(records) == 0 || meta.ListID == 0 {
		meta, err = d.getTableMeta(ctx)
		if err != nil {
			return tableMeta{}, nil, err
		}
	}

	// Any specific revision older than the compaction watermark may have had
	// intermediate revisions or tombstones purged, so both historical List and
	// Watch streams must fail with 410 Gone.
	if rev > 0 && rev < meta.CompactionID {
		return meta, nil, errors.NewCompactionError(uint(rev), uint(meta.CompactionID))
	}

	if rev > 0 && !after {
		// Set the ListID to the requested revision
		meta.ListID = rev
	}

	return meta, records, tx.Commit()
}

func (d *db) getTableMeta(ctx context.Context) (meta tableMeta, _ error) {
	start := d.startQueryTimer()
	row, err := d.queryRowPreparedRead(ctx, d.stmt.TableMetaSQL())
	if err != nil {
		d.finishDBQuery("tablemeta", start, true)
		return meta, err
	}
	err = row.Scan(&meta.ListID, &meta.CompactionID)
	d.finishDBQuery("tablemeta", start, true)
	return meta, err
}

func (d *db) buildListQuery(namespace, name *string, rev int64, after bool, cont, limit int64, fieldFilters []statements.FieldFilter, fieldVals []any) (string, []any) {
	spec := statements.ListQuerySpec{
		After:        after,
		HasNamespace: namespace != nil,
		HasName:      name != nil,
		HasRev:       !after && rev > 0,
		HasCont:      !after && cont > 0,
		HasLimit:     limit > 0,
		FieldFilters: fieldFilters,
	}

	args := make([]any, 0, 5+len(fieldVals))
	if spec.HasNamespace {
		args = append(args, *namespace)
	}
	if spec.HasName {
		args = append(args, *name)
	}
	if after {
		args = append(args, rev)
	} else {
		if spec.HasRev {
			args = append(args, rev)
		}
		if spec.HasCont {
			args = append(args, cont)
		}
	}
	args = append(args, fieldVals...)
	if spec.HasLimit {
		args = append(args, limit+1)
	}

	return d.stmt.BuildListSQL(spec), args
}

func (d *db) doList(ctx context.Context, query string, args []any) (meta tableMeta, _ []record, _ error) {
	start := d.startQueryTimer()
	rows, err := d.queryPreparedRead(ctx, query, args...)
	if err != nil {
		d.finishDBQuery("list", start, true)
		return meta, nil, err
	}
	defer func() {
		_ = rows.Close()
		d.finishDBQuery("list", start, true)
	}()

	var records []record
	for rows.Next() {
		r, err := scanListRecord(rows, &meta)
		if err != nil {
			return meta, nil, err
		}
		records = append(records, r)
	}
	if err := rows.Err(); err != nil {
		return meta, nil, err
	}
	return meta, records, nil
}

func (d *db) notifySQL() string {
	return d.stmt.NotifyWithOriginSQL(d.originID)
}

func (d *db) prepareWriteStmts(ctx context.Context, includeClearCreated bool) error {
	if _, err := d.prepareStmt(ctx, d.stmt.InsertSQL()); err != nil {
		return err
	}
	if _, err := d.prepareStmt(ctx, d.stmt.GetSQL()); err != nil {
		return err
	}
	if includeClearCreated {
		if _, err := d.prepareStmt(ctx, d.stmt.ClearCreatedSQL()); err != nil {
			return err
		}
	}
	if d.notify {
		if _, err := d.prepareStmt(ctx, d.notifySQL()); err != nil {
			return err
		}
	}
	return nil
}

func (d *db) insert(ctx context.Context, rec record) (id int64, _ error) {
	if kotel.Enabled(ctx, kotel.LevelVerbose) {
		var span trace.Span
		ctx, span = kotel.StartSpanLevelIfParent(ctx, tracer, kotel.LevelVerbose, "dbInsert")
		defer span.End()
	}

	if err := d.prepareWriteStmts(ctx, false); err != nil {
		return 0, err
	}

	ctx, tx, err := d.beginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
	})
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	id, err = d.doInsert(ctx, rec)
	if err != nil {
		return 0, err
	}

	return id, tx.Commit()
}

type sqlError interface {
	SQLState() string
}

type sqlCode interface {
	Code() int
}

func bytesEqualTrimNewline(a, b []byte) bool {
	return bytes.Equal(bytes.TrimRight(a, "\n"), bytes.TrimRight(b, "\n"))
}

func (d *db) doInsert(ctx context.Context, rec record) (id int64, err error) {
	if rec.vals == nil {
		rec.vals = make([]any, len(d.extraFieldNames))
	} else if len(rec.vals) != len(d.extraFieldNames) {
		panic("vals must have the same length as extraFieldNames")
	}

	_, err = d.execContext(ctx, d.stmt.TableLockSQL())
	if err != nil {
		return 0, err
	}

	if rec.id != 0 {
		panic("id must be zero")
	}
	if rec.created == 1 && rec.previousID != nil {
		panic("previousID must be nil when created is true")
	}
	if rec.created == 0 && rec.previousID == nil {
		panic("previousID must be set when created is false")
	}

	// only check on update, on create DB constraints errors
	if rec.created == 0 {
		existing, err := d.get(ctx, rec.namespace, rec.name)
		if apierrors.IsNotFound(err) {
			return 0, errors.NewResourceVersionMismatch(d.gvk, rec.name)
		} else if err != nil {
			return 0, err
		} else if existing.id != *rec.previousID {
			return 0, errors.NewResourceVersionMismatch(d.gvk, rec.name)
		} else if existing.uid != rec.uid {
			return 0, errors.NewUIDMismatch(rec.name, existing.uid, rec.uid)
		} else if rec.deleted == 0 && bytesEqualTrimNewline(existing.value, rec.value) {
			return existing.id, nil
		}
		if rec.onChanged != nil {
			updatedVal, err := rec.onChanged()
			if err != nil {
				return 0, err
			}
			rec.value = updatedVal
		}
	}

	var createdAny any
	if rec.created == 1 {
		createdAny = 1
	}

	// Pass string(rec.value) so SQLite stores TEXT storage class rather than BLOB.
	start := d.startQueryTimer()
	args := append([]any{rec.name, rec.namespace, rec.previousID, rec.uid, createdAny, rec.deleted, string(rec.value)}, rec.vals...)
	row, err := d.queryRowPrepared(ctx, d.stmt.InsertSQL(), args...)
	if err == nil {
		err = row.Scan(&id)
	}
	d.finishDBQuery("insert", start, false)
	if d.getDialect().IsAlreadyExists(err) {
		return 0, errors.NewAlreadyExists(d.gvk, rec.name)
	} else if err != nil {
		return 0, err
	}

	// Every row this store holds is written here, so this is the only place that
	// announces. It runs in the same transaction, so nobody is told about a row
	// before they can read it and a rollback announces nothing.
	if d.notify {
		if _, err = d.execPrepared(ctx, d.notifySQL()); err != nil {
			return 0, err
		}
	}
	return
}

func (d *db) delete(ctx context.Context, r record) (int64, error) {
	if kotel.Enabled(ctx, kotel.LevelVerbose) {
		var span trace.Span
		ctx, span = kotel.StartSpanLevelIfParent(ctx, tracer, kotel.LevelVerbose, "dbDelete")
		defer span.End()
	}

	if err := d.prepareWriteStmts(ctx, true); err != nil {
		return 0, err
	}

	ctx, tx, err := d.beginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
	})
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	if r.previousID == nil {
		panic("previousID must be set")
	}

	r.created = 0
	r.deleted = 1

	id, err := d.doInsert(ctx, r)
	if err != nil {
		return 0, err
	}

	if _, err := d.execPrepared(ctx, d.stmt.ClearCreatedSQL(), r.namespace, r.name, id); err != nil {
		return 0, err
	}

	return id, tx.Commit()
}

func (d *db) compact(ctx context.Context) (resultCount int64, _ error) {
	return d.compactWithOptions(ctx, 0, true)
}

func (d *db) estimateCompactBytes(ctx context.Context, query string) int64 {
	if query == "" {
		return 0
	}
	var bytes int64
	_ = d.queryRowContext(ctx, query).Scan(&bytes)
	return bytes
}

func (d *db) estimateCompactPurgeBytes(ctx context.Context) int64 {
	return d.estimateCompactBytes(ctx, d.stmt.CompactEstimatePurgeBytesSQL())
}

func (d *db) estimateCompactStripBytes(ctx context.Context) int64 {
	return d.estimateCompactBytes(ctx, d.stmt.CompactEstimateStripBytesSQL())
}

func (d *db) compactWithOptions(ctx context.Context, batchYield time.Duration, updateWatermark bool) (resultCount int64, _ error) {
	if kotel.Enabled(ctx, kotel.LevelVerbose) {
		var span trace.Span
		ctx, span = kotel.StartSpanLevelIfParent(ctx, tracer, kotel.LevelVerbose, "dbCompact")
		defer span.End()
	}

	var reclaimedBytes int64
	for {
		var batchBytes int64
		if d.metrics != nil {
			batchBytes = d.estimateCompactPurgeBytes(ctx)
		}
		result, err := d.execContext(ctx, d.stmt.CompactSQL())
		if err != nil {
			return resultCount, err
		}
		count, err := result.RowsAffected()
		resultCount += count
		if err != nil {
			return resultCount, err
		} else if count == 0 {
			break
		}
		if d.metrics != nil {
			reclaimedBytes += batchBytes
		}
		if batchYield > 0 && !sleepContext(ctx, batchYield) {
			return resultCount, ctx.Err()
		}
	}

	// Zero out JSON payloads on historical created=1 rows older than the latest
	// revision (rn > 1) and within the compaction watermark, releasing ~50% disk
	// space while preserving UNIQUE (name, namespace, created).
	if stripSQL := d.stmt.CompactStripSQL(); stripSQL != "" {
		for {
			var batchBytes int64
			if d.metrics != nil {
				batchBytes = d.estimateCompactStripBytes(ctx)
			}
			result, err := d.execContext(ctx, stripSQL)
			if err != nil {
				return resultCount, err
			}
			count, err := result.RowsAffected()
			if err != nil {
				return resultCount, err
			} else if count == 0 {
				break
			}
			if d.metrics != nil {
				reclaimedBytes += batchBytes
			}
			if batchYield > 0 && !sleepContext(ctx, batchYield) {
				return resultCount, ctx.Err()
			}
		}
	}

	if d.metrics != nil {
		if resultCount > 0 {
			d.metrics.AddCompactionRevisionsPurged(d.stmt.TableName(), resultCount)
		}
		if reclaimedBytes > 0 {
			d.metrics.AddCompactionBytesReclaimed(d.stmt.TableName(), reclaimedBytes)
		}
	}

	if updateWatermark {
		_, err := d.execContext(ctx, d.stmt.UpdateCompactionSQL())
		return resultCount, err
	}
	return resultCount, nil
}
