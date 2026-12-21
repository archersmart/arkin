package db

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/archersmart/arkin/pkg/db/glogrus"
	"github.com/archersmart/arkin/pkg/db/statements"
	"github.com/archersmart/arkin/pkg/strategy"
	"github.com/archersmart/arkin/pkg/types"
	"github.com/glebarez/sqlite"
	"github.com/sirupsen/logrus"
	pgdriver "gorm.io/driver/postgres"
	"gorm.io/gorm"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
)

var (
	maxConnections     = 5
	maxIdleConnections = 2
	maxConnLifetime    = 3 * time.Minute

	// watchPollInterval is how often a watch lists again when nothing has woken it
	// and the change listener is connected. Every process announces its own writes
	// then, so this poll is only a safety net for the notify path.
	watchPollInterval = 2 * time.Minute

	// fallbackWatchPollInterval is the same wait with no connected listener, when
	// polling is the only way to see another process's writes.
	fallbackWatchPollInterval = 2 * time.Second

	// notifyDebounce bounds how often notifications from other processes wake the
	// watches on one table. The first notification after a quiet moment is never
	// held back, so it does not affect how quickly an isolated change is seen. It
	// caps what a continuously written table costs every other process: at one
	// second that is one list a second, against one every two seconds for the poll
	// it replaces.
	notifyDebounce = time.Second

	// notifyDisabled turns the whole LISTEN/NOTIFY path off, leaving watches on the
	// short poll, so that an operator can get the old behavior without a rollback.
	notifyDisabled bool
)

func init() {
	if x, err := strconv.Atoi(os.Getenv("KINM_DB_CONNECTIONS")); err == nil && x > 0 {
		maxConnections = x
		maxIdleConnections = x
	}
	if x, err := strconv.Atoi(os.Getenv("KINM_DB_MAX_IDLE_CONNECTIONS")); err == nil && x > 0 {
		maxIdleConnections = x
	}
	if x, err := strconv.Atoi(os.Getenv("KINM_DB_MAX_CONNECTIONS")); err == nil && x > 0 {
		maxConnections = x
	}
	if x, err := strconv.Atoi(os.Getenv("KINM_DB_MAX_CONNECTION_LIFETIME_SECONDS")); err == nil && x > 0 {
		maxConnLifetime = time.Duration(x) * time.Second
	}
	if x, err := strconv.Atoi(os.Getenv("KINM_DB_WATCH_POLL_SECONDS")); err == nil && x > 0 {
		watchPollInterval = time.Duration(x) * time.Second
	}
	if x, err := strconv.Atoi(os.Getenv("KINM_DB_NOTIFY_DEBOUNCE_MILLISECONDS")); err == nil && x > 0 {
		notifyDebounce = time.Duration(x) * time.Millisecond
	}
	if x, err := strconv.ParseBool(os.Getenv("KINM_DB_DISABLE_NOTIFY")); err == nil {
		notifyDisabled = x
	}
}

type Factory struct {
	DB               *gorm.DB
	SQLDB            *sql.DB
	readSQLDB        *sql.DB
	schema           *runtime.Scheme
	migrationTimeout time.Duration
	postgres         bool
	listener         *Listener
	compactor        *compactor
	originID         string
	opts             factoryOptions
	writerWait       *poolWaitTracker
	readerWait       *poolWaitTracker

	compactionMu    sync.Mutex
	compactionReady bool

	tablesMu sync.Mutex
	tables   map[string]*tableState

	closeOnce sync.Once
}

func generateOriginID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return strconv.FormatInt(time.Now().UnixNano(), 36)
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

func NewFactory(schema *runtime.Scheme, dsn string, opts ...FactoryOption) (*Factory, error) {
	cfg := defaultFactoryOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	f := &Factory{
		schema:     schema,
		originID:   generateOriginID(),
		opts:       cfg,
		tables:     make(map[string]*tableState),
		writerWait: &poolWaitTracker{},
		readerWait: &poolWaitTracker{},
	}

	var (
		gdb                    gorm.Dialector
		postgres               bool
		skipDefaultTransaction bool
		sqliteRawDSN           string
		sqliteSyncMode         string
	)
	switch {
	case strings.HasPrefix(dsn, "sqlite://"):
		var err error
		sqliteSyncMode, err = validateSQLiteSynchronous(cfg.sqlitePragmas.Synchronous)
		if err != nil {
			return nil, err
		}
		// One process, so the in process broadcast already covers every write.
		skipDefaultTransaction = true
		sqliteRawDSN = strings.TrimPrefix(dsn, "sqlite://")
		gdb = sqlite.Open(sqliteWriterDSN(sqliteRawDSN))
	case strings.HasPrefix(dsn, "postgresql://"):
		dsn = strings.Replace(dsn, "postgresql://", "postgres://", 1)
		fallthrough
	case strings.HasPrefix(dsn, "postgres://"):
		gdb = pgdriver.Open(dsn)
		postgres = true
	default:
		return nil, fmt.Errorf("unsupported database: %s", dsn)
	}
	db, err := gorm.Open(gdb, &gorm.Config{
		SkipDefaultTransaction: skipDefaultTransaction,
		Logger: glogrus.New(glogrus.Config{
			SlowThreshold:             200 * time.Millisecond,
			IgnoreRecordNotFoundError: true,
			LogSQL:                    true,
		}),
	})
	if err != nil {
		return nil, err
	}

	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	readSQLDB := sqlDB
	if postgres {
		sqlDB.SetConnMaxLifetime(maxConnLifetime)
		sqlDB.SetMaxIdleConns(maxIdleConnections)
		sqlDB.SetMaxOpenConns(maxConnections)
	} else {
		isMem := isSQLiteMemoryDSN(sqliteRawDSN)
		walActive := configureSQLiteWriter(sqlDB, isMem, sqliteRawDSN, cfg.sqlitePragmas, cfg.sqlitePragmasSet, sqliteSyncMode)
		if !isMem && walActive && !cfg.disableReaderPool {
			if rdb, err := openSQLiteReaderPool(sqliteRawDSN, cfg.readerPoolSize, cfg.sqlitePragmas); err == nil {
				readSQLDB = rdb
			} else {
				logrus.Warnf("Failed to open SQLite WAL reader pool, falling back to writer pool: %v", err)
			}
		}
	}
	f.DB = db
	f.SQLDB = sqlDB
	f.readSQLDB = readSQLDB
	f.postgres = postgres

	if postgres && !notifyDisabled {
		// One connection of its own, outside the pool, reconnecting by itself. A
		// database that is not reachable yet is not an error, because watches poll
		// until it answers.
		f.listener = NewListenerWithOrigin(dsn, f.originID)
		f.listener.Start()
	}

	if !cfg.disableCompaction {
		f.compactor = newCompactor(sqlDB, postgres, cfg.compactionInterval)
		f.compactor.Start()
	}

	return f, nil
}

// Refresh wakes every watch in this process so that each one lists again. Call it
// when the process is promoted to leader. As a standby its watches were waiting on
// notifications, and if a peer was not sending them, for instance during a rolling
// upgrade, the cache behind those watches can be up to a poll interval behind. A
// leader should not start acting on that. Without a listener there is nothing to
// do, because the watches are already on the short poll.
func (f *Factory) Refresh() {
	f.tablesMu.Lock()
	tables := make([]*tableState, 0, len(f.tables))
	for _, ts := range f.tables {
		if !ts.closed {
			tables = append(tables, ts)
		}
	}
	f.tablesMu.Unlock()

	for _, ts := range tables {
		ts.invalidateCache()
		ts.syncFromDB(context.Background())
	}
	if f.listener != nil {
		f.listener.broadcastAll()
	}
}

// Invalidate clears the in-memory Read Cache for the specified Kind or table
// name (case-insensitive) so the next read reloads cleanly from the database.
// Call this after mutating a cached table directly via Factory.SQLDB.
func (f *Factory) Invalidate(kind string) {
	norm := normalizeKindName(kind)
	if norm == "" {
		return
	}

	f.tablesMu.Lock()
	var targets []*tableState
	for _, ts := range f.tables {
		if ts.closed {
			continue
		}
		if normalizeKindName(ts.tableName) == norm || normalizeKindName(ts.gvkKind) == norm {
			targets = append(targets, ts)
		}
	}
	f.tablesMu.Unlock()

	for _, ts := range targets {
		ts.invalidateCache()
	}
}

// InvalidateAll clears the in-memory Read Cache for every registered Kind so
// subsequent reads reload cleanly from the database.
func (f *Factory) InvalidateAll() {
	f.tablesMu.Lock()
	targets := make([]*tableState, 0, len(f.tables))
	for _, ts := range f.tables {
		if !ts.closed {
			targets = append(targets, ts)
		}
	}
	f.tablesMu.Unlock()

	for _, ts := range targets {
		ts.invalidateCache()
	}
}

// Close releases the unified compactor, change listener, and database
// connection pools owned by the factory. Strategy.Destroy never closes shared pools.
func (f *Factory) Close() {
	f.closeOnce.Do(func() {
		if f.compactor != nil {
			f.compactor.Close()
		}
		if f.listener != nil {
			f.listener.Close()
		}

		f.tablesMu.Lock()
		tables := make([]*tableState, 0, len(f.tables))
		for k, ts := range f.tables {
			ts.closed = true
			tables = append(tables, ts)
			delete(f.tables, k)
		}
		f.tablesMu.Unlock()

		for _, ts := range tables {
			ts.stopPeerSync()
			ts.db.closeStmts()
		}

		if f.readSQLDB != nil && f.readSQLDB != f.SQLDB {
			_ = f.readSQLDB.Close()
		}
		if f.SQLDB != nil {
			_ = f.SQLDB.Close()
		}
	})
}

func (f *Factory) Scheme() *runtime.Scheme {
	return f.schema
}

func (f *Factory) Name() string {
	return "Kinm DB"
}

func (f *Factory) Check(req *http.Request) error {
	err := f.SQLDB.PingContext(req.Context())
	if err != nil {
		logrus.Warnf("Failed to ping database: %v", err)
	}

	return err
}

type TableNamer interface {
	TableName() string
}

func (f *Factory) ensureCompactionTable(ctx context.Context) error {
	f.compactionMu.Lock()
	defer f.compactionMu.Unlock()
	if f.compactionReady {
		return nil
	}
	if _, err := f.SQLDB.ExecContext(ctx, statements.CreateCompactionTableSQL(f.postgres)); err != nil {
		return err
	}
	if f.postgres {
		if err := ensurePostgresColumnBigIntOnDB(ctx, f.SQLDB, "compaction", "id"); err != nil {
			return err
		}
	}
	f.compactionReady = true
	return nil
}

func (f *Factory) releaseTableState(ts *tableState) {
	f.tablesMu.Lock()
	ts.refCount--
	shouldClose := ts.refCount <= 0 && !ts.closed
	if shouldClose {
		ts.closed = true
		delete(f.tables, ts.tableName)
	}
	f.tablesMu.Unlock()

	if shouldClose {
		if f.compactor != nil {
			f.compactor.Unregister(ts.tableName)
		}
		ts.stopPeerSync()
		ts.db.closeStmts()
	}
}

func (f *Factory) NewDBStrategy(obj types.Object) (strategy.CompleteStrategy, error) {
	gvk, err := apiutil.GVKForObject(obj, f.schema)
	if err != nil {
		return nil, err
	}

	tableName := strings.ToLower(gvk.Kind)
	if tn, ok := obj.(TableNamer); ok {
		tableName = tn.TableName()
	}

	ctx := context.Background()
	if f.migrationTimeout != 0 {
		// If configured, set a timeout for the migration
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, f.migrationTimeout)
		defer cancel()
	}
	if err := f.ensureCompactionTable(ctx); err != nil {
		return nil, err
	}

	objTemplate, objListTemplate, fieldNames, indexFields, namespaceScoped, err := inspectObjectTemplates(f.schema, gvk)
	if err != nil {
		return nil, err
	}

	f.tablesMu.Lock()
	if ts, ok := f.tables[tableName]; ok && !ts.closed {
		ts.refCount++
		f.tablesMu.Unlock()
		return newStrategyHandle(ts, objTemplate, objListTemplate, f.schema, namespaceScoped, func() {
			f.releaseTableState(ts)
		}), nil
	}

	ts, err := newTableState(ctx, tableStateConfig{
		sqlDB:           f.SQLDB,
		readSQLDB:       f.readSQLDB,
		gvk:             gvk,
		objTemplate:     objTemplate,
		tableName:       tableName,
		fieldNames:      fieldNames,
		indexFields:     indexFields,
		clusterScoped:   !namespaceScoped,
		postgres:        f.postgres,
		listener:        f.listener,
		originID:        f.originID,
		ringSize:        f.opts.watchRingSize,
		compactionReady: true,
	})
	if err != nil {
		f.tablesMu.Unlock()
		return nil, err
	}
	ts.metrics = f.opts.metrics
	ts.db.metrics = f.opts.metrics
	ts.db.slowQueryThreshold = f.opts.slowQueryThreshold
	ts.db.writerWait = f.writerWait
	ts.db.readerWait = f.readerWait
	if f.opts.readCache.enabledFor(tableName, gvk.Kind) {
		ts.cache = newReadCache(f.opts.readCache.MaxEntriesPerKind)
	}
	if specs := f.fieldIndexesFor(tableName, gvk.Kind); len(specs) > 0 {
		if err := ensureFieldIndexesOnDB(ctx, f.SQLDB, tableName, ts.db.extraFieldColumns, specs); err != nil {
			ts.stopPeerSync()
			ts.db.closeStmts()
			f.tablesMu.Unlock()
			return nil, err
		}
	}
	if policy, ok := f.retentionPolicyFor(tableName, gvk.Kind); ok {
		rs, err := newRetentionState(policy, ts.db.extraFieldColumns, f.opts.compactionInterval)
		if err != nil {
			ts.stopPeerSync()
			ts.db.closeStmts()
			f.tablesMu.Unlock()
			return nil, err
		}
		ts.retention = rs
	}
	ts.refCount = 1
	f.tables[tableName] = ts
	f.tablesMu.Unlock()

	if f.compactor != nil {
		f.compactor.Register(ts)
	}

	return newStrategyHandle(ts, objTemplate, objListTemplate, f.schema, namespaceScoped, func() {
		f.releaseTableState(ts)
	}), nil
}
