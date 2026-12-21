package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"iter"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	dberrors "github.com/archersmart/arkin/pkg/db/errors"
	"github.com/archersmart/arkin/pkg/db/statements"
	"github.com/archersmart/arkin/pkg/types"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/klog/v2"
)

type tableEngineConfig struct {
	sqlDB                    *sql.DB
	readSQLDB                *sql.DB
	gvk                      schema.GroupVersionKind
	objTemplate              types.Object
	objListTemplate          types.ObjectList
	tableName                string
	fieldNames               []string
	indexFields              []string
	fieldIndexSpecs          []FieldIndexSpec
	clusterScoped            bool
	dialect                  dialect
	listener                 *Listener
	originID                 string
	ringSize                 int
	compactionReady          bool
	metrics                  MetricsRecorder
	slowQueryThreshold       time.Duration
	writerWait               *poolWaitTracker
	readerWait               *poolWaitTracker
	readCacheEnabled         bool
	readCacheMaxEntries      int
	retentionPolicy          *RetentionPolicy
	retentionDefaultInterval time.Duration
}

// tableEngine is the single per-Resource owner of SQL operations, write
// serialization, opt-in Read Cache, Watch Stream fanout, Revision Watermark
// compaction phases, and retention sweeps.
type tableEngine struct {
	tableName       string
	gvkKind         string
	gvkStr          string
	namespaceScoped bool
	dialect         dialect
	db              db
	objTemplate     types.Object
	objListTemplate types.ObjectList
	watch           *watchHub
	cache           *readCache
	retention       *retentionState
	metrics         MetricsRecorder

	writeMu  sync.Mutex
	dirty    atomic.Int32
	listener *Listener

	refCount int
	closed   bool
}

func newTableEngine(ctx context.Context, cfg tableEngineConfig) (*tableEngine, error) {
	d := cfg.dialect
	if d == nil {
		d = sqliteDialectInstance
	}

	newDB := db{
		sqlDB:              cfg.sqlDB,
		readSQLDB:          cfg.readSQLDB,
		stmt:               statements.New(cfg.tableName, cfg.fieldNames, d.IsPostgres()),
		dialect:            d,
		gvk:                cfg.gvk,
		notify:             cfg.listener != nil,
		originID:           cfg.originID,
		clusterScoped:      cfg.clusterScoped,
		compactionReady:    cfg.compactionReady,
		metrics:            cfg.metrics,
		slowQueryThreshold: cfg.slowQueryThreshold,
		writerWait:         cfg.writerWait,
		readerWait:         cfg.readerWait,
	}

	if err := newDB.migrate(ctx, cfg.fieldNames, cfg.indexFields); err != nil {
		return nil, err
	}

	if len(cfg.fieldIndexSpecs) > 0 {
		if err := ensureFieldIndexesOnDB(ctx, cfg.sqlDB, cfg.tableName, newDB.extraFieldColumns, cfg.fieldIndexSpecs); err != nil {
			newDB.closeStmts()
			return nil, err
		}
	}

	var retState *retentionState
	if cfg.retentionPolicy != nil {
		var err error
		retState, err = newRetentionState(*cfg.retentionPolicy, newDB.extraFieldColumns, cfg.retentionDefaultInterval)
		if err != nil {
			newDB.closeStmts()
			return nil, err
		}
	}

	var rc *readCache
	if cfg.readCacheEnabled {
		rc = newReadCache(cfg.readCacheMaxEntries)
	}

	te := &tableEngine{
		tableName:       cfg.tableName,
		gvkKind:         cfg.gvk.Kind,
		gvkStr:          cfg.gvk.String(),
		namespaceScoped: !cfg.clusterScoped,
		dialect:         d,
		db:              newDB,
		objTemplate:     cfg.objTemplate,
		objListTemplate: cfg.objListTemplate,
		cache:           rc,
		retention:       retState,
		metrics:         cfg.metrics,
		listener:        cfg.listener,
	}

	te.watch = newWatchHub(watchHubConfig{
		tableName: cfg.tableName,
		capacity:  cfg.ringSize,
		newObj:    te.New,
		decodeRecord: func(rec record) (watch.Event, error) {
			return decodeRecordEvent(te.New(), rec)
		},
		loadAfter: func(loadCtx context.Context, since int64) (tableMeta, []record, error) {
			return te.db.list(loadCtx, nil, nil, since, true, 0, 0, nil)
		},
		getTableMeta: te.db.getTableMeta,
		newFallbackLister: func(listCtx context.Context, namespace string, opts storage.ListOptions) (string, iter.Seq2[record, error], error) {
			return newLister(listCtx, &te.db, namespace, opts, true)
		},
		onPeerSyncInvalidate: te.InvalidateCache,
		onPeerSyncApplied:    te.markDirty,
		onFanout:             te.incWatchFanoutEvent,
		onDBFallback:         te.incWatchDBFallback,
		pollDelay:            te.WatchPollDelay,
		listener:             cfg.listener,
	})

	return te, nil
}

func (te *tableEngine) TableName() string     { return te.tableName }
func (te *tableEngine) GVKKind() string       { return te.gvkKind }
func (te *tableEngine) GVKString() string     { return te.gvkStr }
func (te *tableEngine) NamespaceScoped() bool { return te.namespaceScoped }

func (te *tableEngine) New() types.Object {
	return te.objTemplate.DeepCopyObject().(types.Object)
}

func (te *tableEngine) NewList() types.ObjectList {
	return te.objListTemplate.DeepCopyObject().(types.ObjectList)
}

func (te *tableEngine) Close() {
	te.watch.Close()
	te.db.closeStmts()
}

func (te *tableEngine) Refresh(ctx context.Context) {
	te.InvalidateCache()
	te.watch.syncFromDB(ctx)
}

func (te *tableEngine) publish(rev int64, namespace, name string, ev watch.Event) {
	te.watch.Publish(rev, namespace, name, ev)
	te.markDirty()
}

func (te *tableEngine) markDirty() {
	te.dirty.Store(compactionNeedsWatermark)
}

func (te *tableEngine) NeedsCompaction() bool {
	return te.dirty.Load() != compactionClean
}

// CompactStep atomically claims the table's dirty phase, acquires any backend
// maintenance lock, and compacts + strips historical rows. Returns true if work ran.
func (te *tableEngine) CompactStep(ctx context.Context) bool {
	var updateWatermark bool
	switch {
	case te.dirty.CompareAndSwap(compactionNeedsWatermark, compactionNeedsCompact):
		updateWatermark = true
	case te.dirty.CompareAndSwap(compactionNeedsCompact, compactionClean):
		updateWatermark = false
	default:
		return false
	}

	restoreDirty := func() {
		if updateWatermark {
			te.dirty.Store(compactionNeedsWatermark)
		} else {
			te.dirty.CompareAndSwap(compactionClean, compactionNeedsCompact)
		}
	}

	acquired, release, err := te.dialect.TryMaintenanceLock(ctx, te.db.sqlDB, te.tableName)
	if err != nil {
		if ctx.Err() == nil {
			klog.V(4).Infof("compactor maintenance lock error for %q: %v", te.tableName, err)
			restoreDirty()
		}
		return false
	}
	if !acquired {
		restoreDirty()
		return false
	}
	defer release()

	count, err := te.db.compactWithOptions(ctx, te.dialect.BatchYield(), updateWatermark)
	if err != nil {
		if ctx.Err() == nil {
			klog.Errorf("failed to compact %q: %v", te.tableName, err)
			restoreDirty()
		}
		return false
	}
	if count > 0 {
		klog.Infof("compacted %q: %d revisions", te.tableName, count)
	}
	return true
}

func (te *tableEngine) RetentionNextDue(now time.Time) (time.Time, bool) {
	if te.retention == nil {
		return time.Time{}, false
	}
	return te.retention.nextDue(now), true
}

func (te *tableEngine) HasRetention() bool {
	return te.retention != nil
}

func (te *tableEngine) RetentionIsDue(now time.Time) bool {
	return te.retention != nil && te.retention.isDue(now)
}

// RunRetention acquires any backend maintenance lock and executes one retention pass.
func (te *tableEngine) RunRetention(ctx context.Context, now time.Time) bool {
	if te.retention == nil {
		return false
	}

	acquired, release, err := te.dialect.TryMaintenanceLock(ctx, te.db.sqlDB, "retention:"+te.tableName)
	if err != nil {
		if ctx.Err() == nil {
			klog.V(4).Infof("retention maintenance lock error for %q: %v", te.tableName, err)
		}
		return false
	}
	if !acquired {
		return false
	}
	defer release()

	purgedRows, _, err := te.runRetentionPass(ctx, now)
	if err != nil {
		if ctx.Err() == nil {
			klog.Errorf("failed to run retention for %q: %v", te.tableName, err)
		}
		return false
	}
	if purgedRows > 0 {
		klog.Infof("retention purged %q: %d revisions", te.tableName, purgedRows)
		return true
	}
	return false
}

func (te *tableEngine) WatchPollDelay() time.Duration {
	if te.dialect == nil {
		return 0
	}
	return te.dialect.WatchPollDelay(te.listener)
}

func (te *tableEngine) incReadCacheHit() {
	if te.metrics != nil {
		te.metrics.IncReadCacheHit(te.tableName)
	}
}

func (te *tableEngine) incReadCacheMiss() {
	if te.metrics != nil {
		te.metrics.IncReadCacheMiss(te.tableName)
	}
}

func (te *tableEngine) incWatchFanoutEvent(n int64) {
	if te.metrics != nil {
		te.metrics.IncWatchFanoutEvent(te.tableName, n)
	}
}

func (te *tableEngine) incWatchDBFallback() {
	if te.metrics != nil {
		te.metrics.IncWatchDBFallback(te.tableName)
	}
}

func (te *tableEngine) InvalidateCache() {
	if te.cache != nil {
		te.cache.Invalidate()
	}
}

// ensureCacheLoaded lazily loads all currently live Resources into the Read Cache
// on first access or after Invalidate(). Returns true when a DB load occurred.
func (te *tableEngine) ensureCacheLoaded(ctx context.Context) (bool, error) {
	if te.cache == nil || te.cache.isLoaded() {
		return false, nil
	}

	te.writeMu.Lock()
	defer te.writeMu.Unlock()

	if te.cache.isLoaded() {
		return false, nil
	}

	gen := te.cache.gen.Load()
	meta, records, err := te.db.list(ctx, nil, nil, 0, false, 0, 0, nil)
	if err != nil {
		return true, err
	}

	resources := make([]cacheEntry, 0, len(records))
	for _, rec := range records {
		obj := te.New()
		if err := rec.Unmarshal(obj); err != nil {
			return true, err
		}
		resources = append(resources, cacheEntry{
			rev:       rec.id,
			namespace: rec.namespace,
			name:      rec.name,
			obj:       obj,
		})
	}

	te.cache.LoadCurrentState(gen, meta.ListID, resources)
	return true, nil
}

func (te *tableEngine) Create(ctx context.Context, object types.Object) (types.Object, error) {
	if object.GetUID() == "" {
		return nil, fmt.Errorf("object must have a UID")
	}

	// On create all objects have a generation of 1
	object.SetGeneration(1)
	// All stored objects have a resource version of 0
	object.SetResourceVersion("0")

	val, err := json.Marshal(object)
	if err != nil {
		return nil, err
	}

	var vals []any
	if o, ok := object.(types.Fields); ok {
		vals = make([]any, 0, len(o.FieldNames()))
		for _, f := range o.FieldNames() {
			vals = append(vals, o.Get(f))
		}
	}

	te.writeMu.Lock()
	defer te.writeMu.Unlock()

	id, err := te.db.insert(ctx, record{
		name:      object.GetName(),
		namespace: object.GetNamespace(),
		uid:       string(object.GetUID()),
		created:   1,
		vals:      vals,
		value:     val,
	})
	if err != nil {
		return nil, err
	}

	result, err := te.canonicalizePersisted(id, val)
	if err != nil {
		return nil, err
	}

	if te.cache != nil {
		te.cache.ApplyWrite(id, result)
	}
	te.publish(id, result.GetNamespace(), result.GetName(), watch.Event{
		Type:   watch.Added,
		Object: result.DeepCopyObject(),
	})
	return result, nil
}

func (te *tableEngine) canonicalizePersisted(id int64, persistedJSON []byte) (types.Object, error) {
	canonical := te.New()
	if err := (&record{id: id, value: persistedJSON}).Unmarshal(canonical); err != nil {
		return nil, err
	}
	return canonical, nil
}

func (te *tableEngine) Get(ctx context.Context, namespace, name string) (types.Object, error) {
	if te.cache != nil {
		loadedFromDB, err := te.ensureCacheLoaded(ctx)
		if err != nil {
			return nil, err
		}
		if loadedFromDB {
			te.incReadCacheMiss()
		}
		cachedObj, found, authoritative := te.cache.Get(namespace, name, te.db.clusterScoped)
		if found {
			if !loadedFromDB {
				te.incReadCacheHit()
			}
			return cachedObj.DeepCopyObject().(types.Object), nil
		}
		if authoritative {
			if !loadedFromDB {
				te.incReadCacheHit()
			}
			return nil, dberrors.NewNotFound(te.db.gvk, name)
		}
		if !loadedFromDB {
			te.incReadCacheMiss()
		}
		// Capture cache generation before hitting the DB so PutBounded rejects
		// storing a stale snapshot if any concurrent Update/Delete/Invalidate lands.
		gen := te.cache.gen.Load()
		rec, err := te.db.get(ctx, namespace, name)
		if err != nil {
			return nil, err
		}
		result := te.New()
		if err := rec.Unmarshal(result); err != nil {
			return nil, err
		}
		te.cache.PutBounded(gen, rec.id, result)
		return result, nil
	}

	rec, err := te.db.get(ctx, namespace, name)
	if err != nil {
		return nil, err
	}
	result := te.New()
	if err := rec.Unmarshal(result); err != nil {
		return nil, err
	}
	return result, nil
}

func (te *tableEngine) Update(ctx context.Context, obj types.Object, updateGeneration bool) (types.Object, error) {
	var (
		fieldNames      []string
		vals            []any
		resourceVersion int64
		err             error
	)

	if obj.GetResourceVersion() != "" {
		resourceVersion, err = strconv.ParseInt(obj.GetResourceVersion(), 10, 64)
		if err != nil {
			return nil, err
		}
	}

	obj = obj.DeepCopyObject().(types.Object)
	// All stored objects have a resource version of 0
	obj.SetResourceVersion("0")

	// Marshal BEFORE bumping Generation so doInsert can detect a true no-op Update.
	val, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}

	if o, ok := obj.(types.Fields); ok {
		fieldNames = o.FieldNames()
		for _, f := range fieldNames {
			vals = append(vals, o.Get(f))
		}
	}

	rec := record{
		name:       obj.GetName(),
		namespace:  obj.GetNamespace(),
		previousID: &resourceVersion,
		uid:        string(obj.GetUID()),
		vals:       vals,
		value:      val,
	}

	persistedVal := val
	if updateGeneration {
		rec.onChanged = func() ([]byte, error) {
			obj.SetGeneration(obj.GetGeneration() + 1)
			nextVal, marshalErr := json.Marshal(obj)
			if marshalErr != nil {
				return nil, marshalErr
			}
			persistedVal = nextVal
			return nextVal, nil
		}
	}

	te.writeMu.Lock()
	defer te.writeMu.Unlock()

	isDelete := obj.GetDeletionTimestamp() != nil && len(obj.GetFinalizers()) == 0
	var id int64
	if isDelete {
		id, err = te.db.delete(ctx, rec)
	} else {
		id, err = te.db.insert(ctx, rec)
	}
	if err != nil {
		return nil, err
	}

	// Only publish to the ring buffer and wake watches if a new Revision was
	// actually committed (id != resourceVersion filters out no-op deduplicated updates).
	if id != resourceVersion {
		result, canonErr := te.canonicalizePersisted(id, persistedVal)
		if canonErr != nil {
			return nil, canonErr
		}
		evType := watch.Modified
		if isDelete {
			evType = watch.Deleted
			if te.cache != nil {
				te.cache.ApplyDelete(id, result.GetNamespace(), result.GetName())
			}
		} else if te.cache != nil {
			te.cache.ApplyWrite(id, result)
		}
		te.publish(id, result.GetNamespace(), result.GetName(), watch.Event{
			Type:   evType,
			Object: result.DeepCopyObject(),
		})
		return result, nil
	}
	obj.SetResourceVersion(strconv.FormatInt(id, 10))
	return obj, nil
}

func (te *tableEngine) Delete(ctx context.Context, obj types.Object) (types.Object, error) {
	if obj.GetDeletionTimestamp() == nil {
		now := metav1.Now()
		obj.SetDeletionTimestamp(&now)
	}
	return te.Update(ctx, obj, false)
}

func prepareListOptions(opts storage.ListOptions) (storage.ListOptions, error) {
	if opts.ResourceVersionMatch != "" {
		return opts, fmt.Errorf("resource version match is not supported")
	}

	if opts.Predicate.Label == nil {
		opts.Predicate.Label = labels.Everything()
	}
	if opts.Predicate.Field == nil {
		opts.Predicate.Field = fields.Everything()
	}
	if opts.Predicate.GetAttrs == nil {
		opts.Predicate.GetAttrs = storage.DefaultNamespaceScopedAttr
	}

	return opts, nil
}

func (te *tableEngine) List(ctx context.Context, namespace string, opts storage.ListOptions) (types.ObjectList, error) {
	var (
		objs       []runtime.Object
		listResult = te.NewList()
		err        error
	)

	opts, err = prepareListOptions(opts)
	if err != nil {
		return nil, err
	}

	if te.cache != nil {
		if res, served, err := te.tryListFromCache(ctx, namespace, opts); err != nil {
			return nil, err
		} else if served {
			return res, nil
		}
	}

	listResourceVersion, iter, err := newLister(ctx, &te.db, namespace, opts, false)
	if err != nil {
		return nil, err
	}

	for rec, err := range iter {
		if err != nil {
			return nil, err
		}

		obj := te.New()
		if err := rec.Unmarshal(obj); err != nil {
			return nil, err
		}

		if match, err := opts.Predicate.Matches(obj); err != nil {
			return nil, err
		} else if !match {
			continue
		}

		if opts.Predicate.Limit > 0 && len(objs) >= int(opts.Predicate.Limit) {
			listResult.SetContinue(listResourceVersion + ":" + objs[len(objs)-1].(types.Object).GetResourceVersion())
			break
		}
		objs = append(objs, obj)
	}

	listResult.SetResourceVersion(listResourceVersion)
	return listResult, meta.SetList(listResult, objs)
}

func (te *tableEngine) tryListFromCache(ctx context.Context, namespace string, opts storage.ListOptions) (types.ObjectList, bool, error) {
	var (
		rev, contRev, contAfter int64
		err                     error
	)

	if opts.ResourceVersion != "" {
		rev, err = strconv.ParseInt(opts.ResourceVersion, 10, 64)
		if err != nil {
			return nil, false, fmt.Errorf("invalid resource version %q, failed to parse: %w", opts.ResourceVersion, err)
		}
	}

	if opts.Predicate.Continue != "" {
		contRev, contAfter, err = parseContinueToken(opts.Predicate.Continue)
		if err != nil {
			return nil, false, err
		}
	}

	// Historical List (rev > 0) ALWAYS bypasses Read Cache and queries DB directly
	// for exact point-in-time snapshot semantics and 410 Gone watermark checks.
	if rev > 0 {
		te.incReadCacheMiss()
		return nil, false, nil
	}

	var (
		entries      []cacheEntry
		latestRev    int64
		ok           bool
		loadedFromDB bool
	)

	if opts.Predicate.Continue != "" {
		entries, latestRev, ok = te.cache.ListCurrentState(namespace, getName(opts), contRev, contAfter)
		if !ok {
			te.incReadCacheMiss()
			return nil, false, nil
		}
		te.incReadCacheHit()
	} else {
		loadedFromDB, err = te.ensureCacheLoaded(ctx)
		if err != nil {
			return nil, false, err
		}
		entries, latestRev, ok = te.cache.ListCurrentState(namespace, getName(opts), 0, 0)
		if !ok {
			if !loadedFromDB {
				te.incReadCacheMiss()
			}
			return nil, false, nil
		}
		if loadedFromDB {
			te.incReadCacheMiss()
		} else {
			te.incReadCacheHit()
		}
	}

	listResourceVersion := strconv.FormatInt(latestRev, 10)
	listResult := te.NewList()
	var objs []runtime.Object

	for _, entry := range entries {
		match, err := opts.Predicate.Matches(entry.obj)
		if err != nil {
			return nil, false, err
		}
		if !match {
			continue
		}

		if opts.Predicate.Limit > 0 && len(objs) >= int(opts.Predicate.Limit) {
			listResult.SetContinue(listResourceVersion + ":" + objs[len(objs)-1].(types.Object).GetResourceVersion())
			break
		}
		objs = append(objs, entry.obj.DeepCopyObject())
	}

	listResult.SetResourceVersion(listResourceVersion)
	return listResult, true, meta.SetList(listResult, objs)
}

func (te *tableEngine) Watch(ctx context.Context, namespace string, opts storage.ListOptions) (<-chan watch.Event, error) {
	opts, err := prepareListOptions(opts)
	if err != nil {
		return nil, err
	}

	if opts.Predicate.Continue != "" {
		return nil, fmt.Errorf("continue is not supported in watch")
	}

	if opts.Predicate.Limit != 0 {
		return nil, fmt.Errorf("limit is not supported in watch")
	}

	if opts.ResourceVersion == "0" {
		opts.ResourceVersion = ""
	}

	resourceVersion, lister, err := newLister(ctx, &te.db, namespace, opts, opts.ResourceVersion != "")
	if err != nil {
		return nil, err
	}

	cursor, err := strconv.ParseInt(resourceVersion, 10, 64)
	if err != nil {
		return nil, err
	}

	return te.watch.Subscribe(ctx, namespace, opts, cursor, lister), nil
}
