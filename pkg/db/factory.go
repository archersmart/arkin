package db

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/archersmart/arkin/pkg/strategy"
	"github.com/archersmart/arkin/pkg/types"
	"github.com/sirupsen/logrus"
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
	dialect          dialect
	listener         *Listener
	compactor        *compactor
	originID         string
	opts             factoryOptions
	writerWait       *poolWaitTracker
	readerWait       *poolWaitTracker

	compactionMu    sync.Mutex
	compactionReady bool

	tablesMu sync.Mutex
	tables   map[string]*tableEngine

	closeOnce sync.Once
}

func generateOriginID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return strconv.FormatInt(time.Now().UnixNano(), 36)
}

func NewFactory(schema *runtime.Scheme, dsn string, opts ...FactoryOption) (*Factory, error) {
	cfg := defaultFactoryOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	d, err := dialectForDSN(dsn)
	if err != nil {
		return nil, err
	}

	originID := generateOriginID()
	pools, err := d.OpenPools(dsn, originID, cfg)
	if err != nil {
		return nil, err
	}

	f := &Factory{
		DB:         pools.gormDB,
		SQLDB:      pools.writerDB,
		readSQLDB:  pools.readerDB,
		schema:     schema,
		dialect:    d,
		listener:   pools.listener,
		originID:   originID,
		opts:       cfg,
		tables:     make(map[string]*tableEngine),
		writerWait: &poolWaitTracker{},
		readerWait: &poolWaitTracker{},
	}

	if !cfg.disableCompaction {
		f.compactor = newCompactor(d, cfg.compactionInterval)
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
	tables := make([]*tableEngine, 0, len(f.tables))
	for _, te := range f.tables {
		if !te.closed {
			tables = append(tables, te)
		}
	}
	f.tablesMu.Unlock()

	for _, te := range tables {
		te.InvalidateCache()
		te.syncFromDB(context.Background())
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
	var targets []*tableEngine
	for _, te := range f.tables {
		if te.closed {
			continue
		}
		if normalizeKindName(te.TableName()) == norm || normalizeKindName(te.GVKKind()) == norm {
			targets = append(targets, te)
		}
	}
	f.tablesMu.Unlock()

	for _, te := range targets {
		te.InvalidateCache()
	}
}

// InvalidateAll clears the in-memory Read Cache for every registered Kind so
// subsequent reads reload cleanly from the database.
func (f *Factory) InvalidateAll() {
	f.tablesMu.Lock()
	targets := make([]*tableEngine, 0, len(f.tables))
	for _, te := range f.tables {
		if !te.closed {
			targets = append(targets, te)
		}
	}
	f.tablesMu.Unlock()

	for _, te := range targets {
		te.InvalidateCache()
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
		tables := make([]*tableEngine, 0, len(f.tables))
		for k, te := range f.tables {
			te.closed = true
			tables = append(tables, te)
			delete(f.tables, k)
		}
		f.tablesMu.Unlock()

		for _, te := range tables {
			te.Close()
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
	if err := f.dialect.EnsureCompactionTable(ctx, f.SQLDB); err != nil {
		return err
	}
	f.compactionReady = true
	return nil
}

func (f *Factory) releaseTableEngine(te *tableEngine) {
	f.tablesMu.Lock()
	te.refCount--
	shouldClose := te.refCount <= 0 && !te.closed
	if shouldClose {
		te.closed = true
		delete(f.tables, te.TableName())
	}
	f.tablesMu.Unlock()

	if shouldClose {
		if f.compactor != nil {
			f.compactor.Unregister(te.TableName())
		}
		te.Close()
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
	if te, ok := f.tables[tableName]; ok && !te.closed {
		te.refCount++
		f.tablesMu.Unlock()
		return newStrategyHandle(te, f.schema, func() {
			f.releaseTableEngine(te)
		}), nil
	}

	var retPolicy *RetentionPolicy
	if p, ok := f.retentionPolicyFor(tableName, gvk.Kind); ok {
		retPolicy = &p
	}

	te, err := newTableEngine(ctx, tableEngineConfig{
		sqlDB:                    f.SQLDB,
		readSQLDB:                f.readSQLDB,
		gvk:                      gvk,
		objTemplate:              objTemplate,
		objListTemplate:          objListTemplate,
		tableName:                tableName,
		fieldNames:               fieldNames,
		indexFields:              indexFields,
		fieldIndexSpecs:          f.fieldIndexesFor(tableName, gvk.Kind),
		clusterScoped:            !namespaceScoped,
		dialect:                  f.dialect,
		listener:                 f.listener,
		originID:                 f.originID,
		ringSize:                 f.opts.watchRingSize,
		compactionReady:          true,
		metrics:                  f.opts.metrics,
		slowQueryThreshold:       f.opts.slowQueryThreshold,
		writerWait:               f.writerWait,
		readerWait:               f.readerWait,
		readCacheEnabled:         f.opts.readCache.enabledFor(tableName, gvk.Kind),
		readCacheMaxEntries:      f.opts.readCache.MaxEntriesPerKind,
		retentionPolicy:          retPolicy,
		retentionDefaultInterval: f.opts.compactionInterval,
	})
	if err != nil {
		f.tablesMu.Unlock()
		return nil, err
	}
	te.refCount = 1
	f.tables[tableName] = te
	f.tablesMu.Unlock()

	if f.compactor != nil {
		f.compactor.Register(te)
	}

	return newStrategyHandle(te, f.schema, func() {
		f.releaseTableEngine(te)
	}), nil
}
