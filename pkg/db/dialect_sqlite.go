package db

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/archersmart/arkin/pkg/db/glogrus"
	"github.com/archersmart/arkin/pkg/db/statements"
	"github.com/glebarez/sqlite"
	"github.com/sirupsen/logrus"
	"gorm.io/gorm"
)

type sqliteDialect struct{}

func (sqliteDialect) IsPostgres() bool { return false }

func (sqliteDialect) OpenPools(dsn, _ string, cfg factoryOptions) (*openedPools, error) {
	syncMode, err := validateSQLiteSynchronous(cfg.sqlitePragmas.Synchronous)
	if err != nil {
		return nil, err
	}

	rawDSN := strings.TrimPrefix(dsn, "sqlite://")
	gdb, err := gorm.Open(sqlite.Open(sqliteWriterDSN(rawDSN)), &gorm.Config{
		// Single-process SQLite skips GORM's per-statement implicit transaction wrapper.
		SkipDefaultTransaction: true,
		Logger: glogrus.New(glogrus.Config{
			SlowThreshold:             200 * time.Millisecond,
			IgnoreRecordNotFoundError: true,
			LogSQL:                    true,
		}),
	})
	if err != nil {
		return nil, err
	}

	sqlDB, err := gdb.DB()
	if err != nil {
		return nil, err
	}

	readSQLDB := sqlDB
	isMem := isSQLiteMemoryDSN(rawDSN)
	walActive := configureSQLiteWriter(sqlDB, isMem, rawDSN, cfg.sqlitePragmas, cfg.sqlitePragmasSet, syncMode)
	if !isMem && walActive && !cfg.disableReaderPool {
		if rdb, err := openSQLiteReaderPool(rawDSN, cfg.readerPoolSize, cfg.sqlitePragmas); err == nil {
			readSQLDB = rdb
		} else {
			logrus.Warnf("Failed to open SQLite WAL reader pool, falling back to writer pool: %v", err)
		}
	}

	return &openedPools{
		gormDB:   gdb,
		writerDB: sqlDB,
		readerDB: readSQLDB,
	}, nil
}

func (sqliteDialect) EnsureCompactionTable(ctx context.Context, sqlDB *sql.DB) error {
	_, err := sqlDB.ExecContext(ctx, statements.CreateCompactionTableSQL(false))
	return err
}

func (sqliteDialect) MigrateTable(ctx context.Context, d *db, extraColumnNames, indexFields []string) error {
	tableName := d.stmt.TableName()
	compositeIdxName := fmt.Sprintf("idx_%s_ns_name_id", tableName)
	fieldIdxName := fmt.Sprintf("idx_%s_field_names", tableName)

	var needCompaction bool
	if !d.compactionReady {
		exists, err := sqliteObjectExists(ctx, d, "table", "compaction")
		if err != nil {
			return err
		}
		needCompaction = !exists
	}

	tableExists, err := sqliteObjectExists(ctx, d, "table", tableName)
	if err != nil {
		return err
	}

	var (
		missingCols        []string
		hasCompositeIdx    bool
		needDropFieldIdx   bool
		needCreateFieldIdx bool
	)

	desiredIndexCols := normalizeIndexColumns(indexFields)

	if tableExists {
		existingCols, err := sqliteTableColumns(ctx, d, tableName)
		if err != nil {
			return err
		}
		for _, name := range extraColumnNames {
			col := strings.ToLower(statements.NormalizeColumnName(name))
			if _, ok := existingCols[col]; !ok {
				missingCols = append(missingCols, name)
			}
		}

		hasCompositeIdx, err = sqliteObjectExists(ctx, d, "index", compositeIdxName)
		if err != nil {
			return err
		}

		hasFieldIdx, err := sqliteObjectExists(ctx, d, "index", fieldIdxName)
		if err != nil {
			return err
		}
		if hasFieldIdx {
			if len(desiredIndexCols) == 0 {
				needDropFieldIdx = true
			} else {
				currentCols, err := sqliteIndexColumns(ctx, d, fieldIdxName)
				if err != nil {
					return err
				}
				if !slices.Equal(currentCols, desiredIndexCols) {
					needDropFieldIdx = true
					needCreateFieldIdx = true
				}
			}
		} else if len(desiredIndexCols) > 0 {
			needCreateFieldIdx = true
		}
	} else {
		missingCols = extraColumnNames
		if len(desiredIndexCols) > 0 {
			needCreateFieldIdx = true
		}
	}

	var ddl []string
	if needCompaction {
		ddl = append(ddl, d.stmt.CreateCompactionSQL())
	}
	if !tableExists {
		ddl = append(ddl, d.stmt.CreateSQL())
	}
	if !hasCompositeIdx {
		ddl = append(ddl, d.stmt.CreateCompositeIndexSQL())
	}
	for _, name := range missingCols {
		ddl = append(ddl, d.stmt.AddColumnSQL(name))
	}
	if needDropFieldIdx {
		ddl = append(ddl, d.stmt.DropFieldsIndexSQL())
	}
	if needCreateFieldIdx {
		if idxSQL := d.stmt.AddFieldsIndexSQL(indexFields); idxSQL != "" {
			ddl = append(ddl, idxSQL)
		}
	}

	if len(ddl) == 0 {
		return nil
	}

	txCtx, tx, err := d.beginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	for _, q := range ddl {
		if _, err := d.execContext(txCtx, q); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	d.closeStmts()
	return nil
}

func (sqliteDialect) IsAlreadyExists(err error) bool {
	sqliteErr, ok := err.(sqlCode)
	return ok && sqliteErr.Code() == 2067
}

func (sqliteDialect) BatchYield() time.Duration {
	return defaultSQLiteBatchYield
}

func (sqliteDialect) TryMaintenanceLock(context.Context, *sql.DB, string) (bool, func(), error) {
	return true, func() {}, nil
}

// WatchPollDelay returns 0 on single-process SQLite because all engine-mediated
// writes push directly into the per-table Watch Ring Buffer and wake subscribers
// in memory with zero idle polling.
func (sqliteDialect) WatchPollDelay(*Listener) time.Duration {
	return 0
}

func sqliteObjectExists(ctx context.Context, d *db, objType, name string) (bool, error) {
	var exists int
	err := d.queryRowContext(ctx,
		"SELECT 1 FROM sqlite_master WHERE type = $1 AND name = $2",
		objType, name,
	).Scan(&exists)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func sqliteTableColumns(ctx context.Context, d *db, tableName string) (map[string]struct{}, error) {
	rows, err := d.queryContext(ctx, fmt.Sprintf(`PRAGMA table_info("%s")`, tableName))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	cols := make(map[string]struct{})
	for rows.Next() {
		var (
			cid       int
			name      string
			colType   string
			notNull   int
			dfltValue sql.NullString
			pk        int
		)
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dfltValue, &pk); err != nil {
			return nil, err
		}
		cols[strings.ToLower(name)] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return cols, nil
}

func sqliteIndexColumns(ctx context.Context, d *db, indexName string) ([]string, error) {
	rows, err := d.queryContext(ctx, fmt.Sprintf(`PRAGMA index_info("%s")`, indexName))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var cols []string
	for rows.Next() {
		var (
			seqno int
			cid   int
			name  sql.NullString
		)
		if err := rows.Scan(&seqno, &cid, &name); err != nil {
			return nil, err
		}
		cols = append(cols, strings.ToLower(name.String))
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return cols, nil
}

func isSQLiteMemoryDSN(rawDSN string) bool {
	trimmed := strings.TrimSpace(rawDSN)
	if trimmed == "" || trimmed == ":memory:" {
		return true
	}
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "file::memory:") {
		return true
	}
	if _, query, ok := strings.Cut(trimmed, "?"); ok {
		vals, err := url.ParseQuery(query)
		if err == nil {
			for _, m := range vals["mode"] {
				if strings.EqualFold(m, "memory") {
					return true
				}
			}
		}
	}
	return false
}

func validateSQLiteSynchronous(raw string) (string, error) {
	trimmed := strings.ToUpper(strings.TrimSpace(raw))
	switch trimmed {
	case "", "NORMAL", "FULL", "EXTRA", "1", "2", "3":
		return trimmed, nil
	default:
		return "", fmt.Errorf("invalid or unsafe SQLite synchronous mode %q (supported: NORMAL, FULL, EXTRA)", raw)
	}
}

func sqliteDSNHasPragma(rawDSN, pragmaName string) bool {
	_, queryPart, hasQuery := strings.Cut(rawDSN, "?")
	if !hasQuery {
		return false
	}
	params, err := url.ParseQuery(queryPart)
	if err != nil {
		return false
	}
	lowerName := strings.ToLower(pragmaName)
	for _, p := range params["_pragma"] {
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(p)), lowerName) {
			return true
		}
	}
	return false
}

func sqliteWriterDSN(rawDSN string) string {
	if strings.TrimSpace(rawDSN) == "" {
		return rawDSN
	}
	pathPart, queryPart, hasQuery := strings.Cut(rawDSN, "?")
	params := url.Values{}
	if hasQuery {
		if parsed, err := url.ParseQuery(queryPart); err == nil {
			params = parsed
		}
	}
	// Default write transactions to BEGIN IMMEDIATE so concurrent writers never
	// fail immediately with SQLITE_BUSY during a deferred lock upgrade.
	if !params.Has("_txlock") {
		params.Set("_txlock", "immediate")
	}
	return pathPart + "?" + params.Encode()
}

func sqliteReaderDSN(rawDSN string, pragmas SQLitePragmas) string {
	pathPart, queryPart, hasQuery := strings.Cut(rawDSN, "?")
	params := url.Values{}
	if hasQuery {
		if parsed, err := url.ParseQuery(queryPart); err == nil {
			params = parsed
		}
	}
	// Avoid write-oriented mode or txlock parameters if caller passed them.
	if modes := params["mode"]; len(modes) > 0 {
		params.Set("mode", "ro")
	}
	params.Del("_txlock")
	params.Add("_pragma", "query_only(ON)")
	if pragmas.BusyTimeout > 0 {
		params.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", pragmas.BusyTimeout.Milliseconds()))
	}
	if pragmas.CacheSizeKB != 0 {
		params.Add("_pragma", fmt.Sprintf("cache_size(%d)", pragmas.CacheSizeKB))
	}
	if pragmas.TempStoreMemory {
		params.Add("_pragma", "temp_store(MEMORY)")
	}
	return pathPart + "?" + params.Encode()
}

func configureSQLiteWriter(sqlDB *sql.DB, isMemory bool, rawDSN string, pragmas SQLitePragmas, pragmasExplicit bool, syncMode string) (walActive bool) {
	sqlDB.SetConnMaxLifetime(0)
	sqlDB.SetMaxIdleConns(1)
	sqlDB.SetMaxOpenConns(1)

	if pragmas.BusyTimeout > 0 && (pragmasExplicit || !sqliteDSNHasPragma(rawDSN, "busy_timeout")) {
		_, _ = sqlDB.Exec(fmt.Sprintf("PRAGMA busy_timeout = %d", pragmas.BusyTimeout.Milliseconds()))
	}
	if pragmas.CacheSizeKB != 0 {
		_, _ = sqlDB.Exec(fmt.Sprintf("PRAGMA cache_size = %d", pragmas.CacheSizeKB))
	}
	if pragmas.TempStoreMemory {
		_, _ = sqlDB.Exec("PRAGMA temp_store = MEMORY")
	}
	if syncMode != "" {
		_, _ = sqlDB.Exec("PRAGMA synchronous = " + syncMode)
	}

	if isMemory {
		return false
	}

	var journalMode string
	if err := sqlDB.QueryRow("PRAGMA journal_mode").Scan(&journalMode); err == nil {
		if !strings.EqualFold(journalMode, "wal") {
			_ = sqlDB.QueryRow("PRAGMA journal_mode = WAL").Scan(&journalMode)
		}
		walActive = strings.EqualFold(journalMode, "wal")
	}
	return walActive
}

func openSQLiteReaderPool(rawDSN string, poolSize int, pragmas SQLitePragmas) (*sql.DB, error) {
	readerDSN := sqliteReaderDSN(rawDSN, pragmas)
	readDB, err := sql.Open("sqlite", readerDSN)
	if err != nil {
		return nil, err
	}
	readDB.SetConnMaxLifetime(0)
	readDB.SetMaxOpenConns(poolSize)
	readDB.SetMaxIdleConns(poolSize)

	if err := readDB.Ping(); err != nil {
		_ = readDB.Close()
		return nil, err
	}
	return readDB, nil
}
