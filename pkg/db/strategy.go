package db

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"fmt"
	"iter"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	dberrors "github.com/archersmart/arkin/pkg/db/errors"
	"github.com/archersmart/arkin/pkg/db/statements"
	kotel "github.com/archersmart/arkin/pkg/otel"
	"github.com/archersmart/arkin/pkg/strategy"
	"github.com/archersmart/arkin/pkg/types"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilwait "k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/klog/v2"
)

const (
	compactionInterval     = 15 * time.Minute
	compactionJitterFactor = 1.0
	watchChanBufferSize    = 64
)

var (
	_ strategy.CompleteStrategy = (*Strategy)(nil)
	_ types.NamespaceScoper     = (*Strategy)(nil)

	tracer = otel.Tracer("kinm/db")

	// watchBookmarkInterval controls how often ProgressNotify watches emit a
	// bookmark event when idle.
	watchBookmarkInterval = time.Minute
)

type tableState struct {
	tableName   string
	gvkKind     string
	db          db
	gvkStr      string
	postgres    bool
	objTemplate types.Object
	ring        *watchRing
	cache       *readCache
	retention   *retentionState
	metrics     MetricsRecorder

	broadcastLock sync.Mutex
	broadcast     chan struct{}

	writeMu sync.Mutex
	syncMu  sync.Mutex
	dirty   atomic.Int32

	listener   *Listener
	unregister func()

	peerSyncCh chan struct{}
	peerCancel context.CancelFunc
	peerDone   chan struct{}
	stopOnce   sync.Once

	refCount int
	closed   bool
}

func (ts *tableState) newObj() types.Object {
	return ts.objTemplate.DeepCopyObject().(types.Object)
}

func decodeRecordEvent(obj types.Object, rec record) (watch.Event, error) {
	if err := rec.Unmarshal(obj); err != nil {
		return watch.Event{}, err
	}
	switch {
	case rec.created == 1:
		return watch.Event{Type: watch.Added, Object: obj}, nil
	case rec.deleted == 1:
		return watch.Event{Type: watch.Deleted, Object: obj}, nil
	default:
		return watch.Event{Type: watch.Modified, Object: obj}, nil
	}
}

func (ts *tableState) decodeRecord(rec record) (watch.Event, error) {
	return decodeRecordEvent(ts.newObj(), rec)
}

func (ts *tableState) triggerPeerSync() {
	if ts.peerSyncCh == nil {
		ts.broadcastChange()
		return
	}
	select {
	case ts.peerSyncCh <- struct{}{}:
	default:
	}
}

func (ts *tableState) runPeerSync(ctx context.Context) {
	defer close(ts.peerDone)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ts.peerSyncCh:
			ts.syncFromDB(ctx)
		}
	}
}

func (ts *tableState) stopPeerSync() {
	ts.stopOnce.Do(func() {
		if ts.unregister != nil {
			ts.unregister()
		}
		if ts.peerCancel != nil {
			ts.peerCancel()
			<-ts.peerDone
		}
	})
}

// syncFromDB executes a single per-table listafter query to pull peer-committed
// revisions into the local ring buffer and fans out to all local watchers in
// memory (O(1) DB query amplification).
func (ts *tableState) syncFromDB(ctx context.Context) {
	ts.syncMu.Lock()
	defer ts.syncMu.Unlock()

	if ctx.Err() != nil {
		return
	}

	since, initialized := ts.ring.HeadRev()
	if !initialized {
		ts.broadcastChange()
		return
	}

	meta, records, err := ts.db.list(ctx, nil, nil, since, true, 0, 0, nil)
	if err != nil {
		if apierrors.IsResourceExpired(err) {
			ts.invalidateCache()
			if latestMeta, metaErr := ts.db.getTableMeta(ctx); metaErr == nil {
				ts.ring.Reset(latestMeta.ListID)
			} else {
				ts.ring.Reset(meta.ListID)
			}
		}
		ts.broadcastChange()
		return
	}

	if len(records) == 0 {
		if meta.ListID > since {
			ts.invalidateCache()
			ts.ring.PushSynced(since, nil, meta.ListID)
		}
		ts.broadcastChange()
		return
	}

	entries := make([]ringEntry, 0, len(records))
	for _, rec := range records {
		ev, decErr := ts.decodeRecord(rec)
		if decErr != nil {
			// Reset ring so watchers fall back to DB and observe the error directly.
			ts.invalidateCache()
			ts.ring.Reset(meta.ListID)
			ts.broadcastChange()
			return
		}
		entries = append(entries, ringEntry{
			rev:       rec.id,
			namespace: rec.namespace,
			name:      rec.name,
			event:     ev,
		})
	}

	ts.invalidateCache()
	ts.ring.PushSynced(since, entries, meta.ListID)
	ts.markDirty()
	ts.broadcastChange()
}

func (ts *tableState) publish(rev int64, namespace, name string, ev watch.Event) {
	ts.ring.Push(ringEntry{
		rev:       rev,
		namespace: namespace,
		name:      name,
		event:     ev,
	})
	ts.markDirty()
	ts.broadcastChange()
}

func (ts *tableState) broadcastChange() {
	ts.broadcastLock.Lock()
	defer ts.broadcastLock.Unlock()
	close(ts.broadcast)
	ts.broadcast = make(chan struct{})
}

func (ts *tableState) waitChange() <-chan struct{} {
	ts.broadcastLock.Lock()
	defer ts.broadcastLock.Unlock()
	return ts.broadcast
}

func (ts *tableState) markDirty() {
	ts.dirty.Store(compactionNeedsWatermark)
}

func (ts *tableState) incReadCacheHit() {
	if ts != nil && ts.metrics != nil {
		ts.metrics.IncReadCacheHit(ts.tableName)
	}
}

func (ts *tableState) incReadCacheMiss() {
	if ts != nil && ts.metrics != nil {
		ts.metrics.IncReadCacheMiss(ts.tableName)
	}
}

func (ts *tableState) incWatchFanoutEvent(count int64) {
	if ts != nil && ts.metrics != nil {
		ts.metrics.IncWatchFanoutEvent(ts.tableName, count)
	}
}

func (ts *tableState) incWatchDBFallback() {
	if ts != nil && ts.metrics != nil {
		ts.metrics.IncWatchDBFallback(ts.tableName)
	}
}

func (ts *tableState) invalidateCache() {
	if ts != nil && ts.cache != nil {
		ts.cache.Invalidate()
	}
}

func (ts *tableState) ensureCacheLoaded(ctx context.Context) (loadedFromDB bool, err error) {
	if ts == nil || ts.cache == nil {
		return false, nil
	}
	if ts.cache.isLoaded() {
		return false, nil
	}

	ts.writeMu.Lock()
	defer ts.writeMu.Unlock()

	if ts.cache.isLoaded() {
		return false, nil
	}

	gen := ts.cache.gen.Load()
	meta, records, err := ts.db.list(ctx, nil, nil, 0, false, 0, 0, nil)
	if err != nil {
		return true, err
	}

	resources := make([]cacheEntry, 0, len(records))
	for _, rec := range records {
		obj := ts.newObj()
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

	ts.cache.LoadCurrentState(gen, meta.ListID, resources)
	return true, nil
}

type Strategy struct {
	db              db
	state           *tableState
	gvkStr          string
	namespaceScoped bool
	postgres        bool
	objTemplate     types.Object
	objListTemplate types.ObjectList
	scheme          *runtime.Scheme
	listener        *Listener
	onDestroy       func()
	destroyOnce     sync.Once
}

type record struct {
	id               int64
	name, namespace  string
	previousID       *int64
	uid              string
	vals             []any
	created, deleted int16
	value            []byte
	onChanged        func() ([]byte, error)
}

func (r *record) Unmarshal(obj types.Object) error {
	if err := json.Unmarshal(r.value, obj); err != nil {
		return err
	}
	obj.SetResourceVersion(strconv.FormatInt(r.id, 10))
	return nil
}

func inspectObjectTemplates(scheme *runtime.Scheme, gvk schema.GroupVersionKind) (types.Object, types.ObjectList, []string, []string, bool, error) {
	objTemplate, err := scheme.New(gvk)
	if err != nil {
		return nil, nil, nil, nil, false, err
	}
	objListTemplate, err := scheme.New(gvk.GroupVersion().WithKind(gvk.Kind + "List"))
	if err != nil {
		return nil, nil, nil, nil, false, err
	}

	var fieldNames []string
	if o, ok := objTemplate.(types.Fields); ok {
		fieldNames = o.FieldNames()
	}

	var indexFields []string
	if o, ok := objTemplate.(types.FieldsIndexer); ok {
		indexFields = o.IndexFields()
	}

	namespaceScoped := true
	if o, ok := objTemplate.(types.NamespaceScoper); ok {
		namespaceScoped = o.NamespaceScoped()
	}

	return objTemplate.(types.Object), objListTemplate.(types.ObjectList), fieldNames, indexFields, namespaceScoped, nil
}

type tableStateConfig struct {
	sqlDB           *sql.DB
	readSQLDB       *sql.DB
	gvk             schema.GroupVersionKind
	objTemplate     types.Object
	tableName       string
	fieldNames      []string
	indexFields     []string
	clusterScoped   bool
	postgres        bool
	listener        *Listener
	originID        string
	ringSize        int
	compactionReady bool
}

func newTableState(ctx context.Context, cfg tableStateConfig) (*tableState, error) {
	newDB := db{
		sqlDB:           cfg.sqlDB,
		readSQLDB:       cfg.readSQLDB,
		stmt:            statements.New(cfg.tableName, cfg.fieldNames, cfg.postgres),
		gvk:             cfg.gvk,
		notify:          cfg.listener != nil,
		originID:        cfg.originID,
		clusterScoped:   cfg.clusterScoped,
		compactionReady: cfg.compactionReady,
	}

	if err := newDB.migrate(ctx, cfg.fieldNames, cfg.indexFields); err != nil {
		return nil, err
	}

	ts := &tableState{
		tableName:   cfg.tableName,
		gvkKind:     cfg.gvk.Kind,
		db:          newDB,
		gvkStr:      cfg.gvk.String(),
		postgres:    cfg.postgres,
		objTemplate: cfg.objTemplate,
		ring:        newWatchRing(cfg.ringSize),
		broadcast:   make(chan struct{}),
		listener:    cfg.listener,
	}

	if cfg.listener != nil {
		peerCtx, peerCancel := context.WithCancel(context.Background())
		ts.peerSyncCh = make(chan struct{}, 1)
		ts.peerCancel = peerCancel
		ts.peerDone = make(chan struct{})
		go ts.runPeerSync(peerCtx)

		// A peer notification wakes a single per-table loader that populates the
		// ring buffer once and fans out to all local watches.
		ts.unregister = cfg.listener.Register(cfg.tableName, ts.triggerPeerSync)
	}

	return ts, nil
}

func newStrategyHandle(ts *tableState, objTemplate types.Object, objListTemplate types.ObjectList, scheme *runtime.Scheme, namespaceScoped bool, onDestroy func()) *Strategy {
	return &Strategy{
		db:              ts.db,
		state:           ts,
		gvkStr:          ts.gvkStr,
		namespaceScoped: namespaceScoped,
		postgres:        ts.postgres,
		objTemplate:     objTemplate,
		objListTemplate: objListTemplate,
		scheme:          scheme,
		listener:        ts.listener,
		onDestroy:       onDestroy,
	}
}

// New builds the strategy for one table.
//
// postgres selects the Postgres statements. It is passed in rather than inferred
// from the pool, because a Postgres pool may hold one connection and then looks
// like sqlite.
//
// A non-nil listener makes writes to this table announce themselves to other
// processes and makes this process act on theirs. sqlite passes nil.
func New(ctx context.Context, sqlDB *sql.DB, gvk schema.GroupVersionKind, scheme *runtime.Scheme, tableName string, postgres bool, listener *Listener) (*Strategy, error) {
	return newDBStrategy(ctx, sqlDB, sqlDB, gvk, scheme, tableName, postgres, listener, false)
}

func newDBStrategy(ctx context.Context, sqlDB, readSQLDB *sql.DB, gvk schema.GroupVersionKind, scheme *runtime.Scheme, tableName string, postgres bool, listener *Listener, compactionReady bool) (*Strategy, error) {
	objTemplate, objListTemplate, fieldNames, indexFields, namespaceScoped, err := inspectObjectTemplates(scheme, gvk)
	if err != nil {
		return nil, err
	}

	ts, err := newTableState(ctx, tableStateConfig{
		sqlDB:           sqlDB,
		readSQLDB:       readSQLDB,
		gvk:             gvk,
		objTemplate:     objTemplate,
		tableName:       tableName,
		fieldNames:      fieldNames,
		indexFields:     indexFields,
		clusterScoped:   !namespaceScoped,
		postgres:        postgres,
		listener:        listener,
		ringSize:        defaultWatchRingSize,
		compactionReady: compactionReady,
	})
	if err != nil {
		return nil, err
	}

	compactCtx, cancel := context.WithCancel(ctx)
	go func() {
		// Spread each table's first compaction across one full interval centered on
		// the existing cadence. Later compactions retain that fixed cadence.
		timer := time.NewTimer(initialCompactionDelay())
		defer timer.Stop()
		for {
			select {
			case <-compactCtx.Done():
				return
			case <-timer.C:
				timer.Reset(compactionInterval)
				if count, err := ts.db.compact(compactCtx); err != nil {
					klog.Errorf("failed to compact %q: %v", tableName, err)
				} else if count > 0 {
					klog.Infof("compacted %q: %d records", tableName, count)
				}
			}
		}
	}()

	return newStrategyHandle(ts, objTemplate, objListTemplate, scheme, namespaceScoped, func() {
		ts.stopPeerSync()
		cancel()
		ts.db.closeStmts()
	}), nil
}

func (s *Strategy) NamespaceScoped() bool {
	return s.namespaceScoped
}

func initialCompactionDelay() time.Duration {
	return utilwait.Jitter(compactionInterval, compactionJitterFactor) - compactionInterval/2
}

func (s *Strategy) Create(ctx context.Context, object types.Object) (types.Object, error) {
	if kotel.Enabled(ctx, kotel.LevelBasic) {
		var span trace.Span
		ctx, span = kotel.StartSpanIfParent(ctx, tracer, "dbStrategyCreate", trace.WithAttributes(kotel.ObjectToAttributes(object, attribute.String("gvk", s.gvkStr))...))
		defer span.End()
	}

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

	if s.state != nil {
		s.state.writeMu.Lock()
		defer s.state.writeMu.Unlock()
	}

	id, err := s.db.insert(ctx, record{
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

	result := object.DeepCopyObject().(types.Object)
	result.SetResourceVersion(strconv.FormatInt(id, 10))

	if s.state != nil {
		if s.state.cache != nil {
			s.state.cache.ApplyWrite(id, result)
		}
		s.state.publish(id, result.GetNamespace(), result.GetName(), watch.Event{
			Type:   watch.Added,
			Object: result.DeepCopyObject(),
		})
	}
	return result, nil
}

func (s *Strategy) New() types.Object {
	return s.objTemplate.DeepCopyObject().(types.Object)
}

func (s *Strategy) Get(ctx context.Context, namespace, name string) (types.Object, error) {
	if kotel.Enabled(ctx, kotel.LevelBasic) {
		attrs := []attribute.KeyValue{attribute.String("gvk", s.gvkStr)}
		if namespace != "" {
			attrs = append(attrs, attribute.String("namespace", namespace))
		}
		var span trace.Span
		ctx, span = kotel.StartSpanIfParent(ctx, tracer, "dbStrategyGet", trace.WithAttributes(attrs...))
		defer span.End()
	}

	if s.state != nil && s.state.cache != nil {
		loadedFromDB, err := s.state.ensureCacheLoaded(ctx)
		if err != nil {
			return nil, err
		}
		if loadedFromDB {
			s.state.incReadCacheMiss()
		}
		cachedObj, found, authoritative := s.state.cache.Get(namespace, name, s.state.db.clusterScoped)
		if found {
			if !loadedFromDB {
				s.state.incReadCacheHit()
			}
			return cachedObj.DeepCopyObject().(types.Object), nil
		}
		if authoritative {
			if !loadedFromDB {
				s.state.incReadCacheHit()
			}
			return nil, dberrors.NewNotFound(s.db.gvk, name)
		}
		if !loadedFromDB {
			s.state.incReadCacheMiss()
		}
		// Capture cache generation before hitting the DB so PutBounded rejects
		// storing a stale snapshot if any concurrent Update/Delete/Invalidate lands.
		gen := s.state.cache.gen.Load()
		rec, err := s.db.get(ctx, namespace, name)
		if err != nil {
			return nil, err
		}
		result := s.New()
		if err := rec.Unmarshal(result); err != nil {
			return nil, err
		}
		s.state.cache.PutBounded(gen, rec.id, result)
		return result, nil
	}

	rec, err := s.db.get(ctx, namespace, name)
	if err != nil {
		return nil, err
	}
	result := s.New()
	if err := rec.Unmarshal(result); err != nil {
		return nil, err
	}
	return result, nil
}

func (s *Strategy) Update(ctx context.Context, obj types.Object) (types.Object, error) {
	if kotel.Enabled(ctx, kotel.LevelBasic) {
		var span trace.Span
		ctx, span = kotel.StartSpanIfParent(ctx, tracer, "dbStrategyUpdate", trace.WithAttributes(kotel.ObjectToAttributes(obj, attribute.String("gvk", s.gvkStr))...))
		defer span.End()
	}

	return s.doUpdate(ctx, obj, true)
}

func (s *Strategy) doUpdate(ctx context.Context, obj types.Object, updateGeneration bool) (types.Object, error) {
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

	if updateGeneration {
		rec.onChanged = func() ([]byte, error) {
			obj.SetGeneration(obj.GetGeneration() + 1)
			return json.Marshal(obj)
		}
	}

	if s.state != nil {
		s.state.writeMu.Lock()
		defer s.state.writeMu.Unlock()
	}

	isDelete := obj.GetDeletionTimestamp() != nil && len(obj.GetFinalizers()) == 0
	var id int64
	if isDelete {
		id, err = s.db.delete(ctx, rec)
	} else {
		id, err = s.db.insert(ctx, rec)
	}
	if err != nil {
		return nil, err
	}

	obj.SetResourceVersion(strconv.FormatInt(id, 10))

	// Only publish to the ring buffer and wake watches if a new Revision was
	// actually committed (id != resourceVersion filters out no-op deduplicated updates).
	if s.state != nil && id != resourceVersion {
		evType := watch.Modified
		if isDelete {
			evType = watch.Deleted
			if s.state.cache != nil {
				s.state.cache.ApplyDelete(id, obj.GetNamespace(), obj.GetName())
			}
		} else if s.state.cache != nil {
			s.state.cache.ApplyWrite(id, obj)
		}
		s.state.publish(id, obj.GetNamespace(), obj.GetName(), watch.Event{
			Type:   evType,
			Object: obj.DeepCopyObject(),
		})
	}
	return obj, nil
}

func (s *Strategy) UpdateStatus(ctx context.Context, obj types.Object) (types.Object, error) {
	if kotel.Enabled(ctx, kotel.LevelBasic) {
		var span trace.Span
		ctx, span = kotel.StartSpanIfParent(ctx, tracer, "dbStrategyUpdateStatus", trace.WithAttributes(kotel.ObjectToAttributes(obj, attribute.String("gvk", s.gvkStr))...))
		defer span.End()
	}

	return s.doUpdate(ctx, obj, false)
}

func (s *Strategy) prepareList(opts storage.ListOptions) (storage.ListOptions, error) {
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

func (s *Strategy) List(ctx context.Context, namespace string, opts storage.ListOptions) (types.ObjectList, error) {
	if kotel.Enabled(ctx, kotel.LevelBasic) {
		var span trace.Span
		ctx, span = kotel.StartSpanIfParent(ctx, tracer, "dbStrategyList", trace.WithAttributes(kotel.ListOptionsToAttributes(opts, attribute.String("gvk", s.gvkStr), attribute.String("namespace", namespace))...))
		defer span.End()
	}

	var (
		objs       []runtime.Object
		listResult = s.NewList()
		err        error
	)

	opts, err = s.prepareList(opts)
	if err != nil {
		return nil, err
	}

	if s.state != nil && s.state.cache != nil {
		if res, served, err := s.tryListFromCache(ctx, namespace, opts); err != nil {
			return nil, err
		} else if served {
			return res, nil
		}
	}

	listResourceVersion, iter, err := newLister(ctx, &s.db, namespace, opts, false)
	if err != nil {
		return nil, err
	}

	for rec, err := range iter {
		if err != nil {
			return nil, err
		}

		obj := s.New()
		if err := rec.Unmarshal(obj); err != nil {
			return nil, err
		}

		if match, err := opts.Predicate.Matches(obj); err != nil {
			return nil, err
		} else if !match {
			continue
		}

		// We check this at the end because the next object could possibly not match the predicate so
		// we don't want to do continue token to them result in the next call being an empty list.
		if opts.Predicate.Limit > 0 && len(objs) >= int(opts.Predicate.Limit) {
			listResult.SetContinue(listResourceVersion + ":" + objs[len(objs)-1].(types.Object).GetResourceVersion())
			break
		}
		objs = append(objs, obj)
	}

	listResult.SetResourceVersion(listResourceVersion)
	return listResult, meta.SetList(listResult, objs)
}

func (s *Strategy) tryListFromCache(ctx context.Context, namespace string, opts storage.ListOptions) (types.ObjectList, bool, error) {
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
		s.state.incReadCacheMiss()
		return nil, false, nil
	}

	var (
		entries      []cacheEntry
		latestRev    int64
		ok           bool
		loadedFromDB bool
	)

	if opts.Predicate.Continue != "" {
		entries, latestRev, ok = s.state.cache.ListCurrentState(namespace, getName(opts), contRev, contAfter)
		if !ok {
			s.state.incReadCacheMiss()
			return nil, false, nil
		}
		s.state.incReadCacheHit()
	} else {
		loadedFromDB, err = s.state.ensureCacheLoaded(ctx)
		if err != nil {
			return nil, false, err
		}
		entries, latestRev, ok = s.state.cache.ListCurrentState(namespace, getName(opts), 0, 0)
		if !ok {
			if !loadedFromDB {
				s.state.incReadCacheMiss()
			}
			return nil, false, nil
		}
		if loadedFromDB {
			s.state.incReadCacheMiss()
		} else {
			s.state.incReadCacheHit()
		}
	}

	listResourceVersion := strconv.FormatInt(latestRev, 10)
	listResult := s.NewList()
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

func (s *Strategy) NewList() types.ObjectList {
	return s.objListTemplate.DeepCopyObject().(types.ObjectList)
}

func (s *Strategy) Delete(ctx context.Context, obj types.Object) (types.Object, error) {
	if kotel.Enabled(ctx, kotel.LevelBasic) {
		var span trace.Span
		ctx, span = kotel.StartSpanIfParent(ctx, tracer, "dbStrategyDelete", trace.WithAttributes(kotel.ObjectToAttributes(obj, attribute.String("gvk", s.gvkStr))...))
		defer span.End()
	}

	if obj.GetDeletionTimestamp() == nil {
		now := metav1.Now()
		obj.SetDeletionTimestamp(&now)
	}

	return s.doUpdate(ctx, obj, false)
}

func (s *Strategy) Watch(ctx context.Context, namespace string, opts storage.ListOptions) (<-chan watch.Event, error) {
	if kotel.Enabled(ctx, kotel.LevelBasic) {
		var span trace.Span
		ctx, span = kotel.StartSpanIfParent(ctx, tracer, "dbStrategyWatch", trace.WithAttributes(kotel.ListOptionsToAttributes(opts, attribute.String("gvk", s.gvkStr), attribute.String("namespace", namespace))...))
		defer span.End()
	}

	opts, err := s.prepareList(opts)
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

	// If resourceVersion is set we immediately go to watch phase and skip the historical list
	resourceVersion, lister, err := newLister(ctx, &s.db, namespace, opts, opts.ResourceVersion != "")
	if err != nil {
		return nil, err
	}

	cursor, err := strconv.ParseInt(resourceVersion, 10, 64)
	if err != nil {
		return nil, err
	}
	opts.ResourceVersion = resourceVersion

	ch := make(chan watch.Event, watchChanBufferSize)
	go s.streamWatch(ctx, namespace, opts, cursor, lister, ch)
	return ch, nil
}

func sendWatchEvent(ctx context.Context, ch chan<- watch.Event, ev watch.Event) bool {
	select {
	case ch <- ev:
		return true
	case <-ctx.Done():
		return false
	}
}

func toWatchEventError(err error) watch.Event {
	if _, ok := err.(apierrors.APIStatus); !ok {
		err = apierrors.NewInternalError(err)
	}
	status := err.(apierrors.APIStatus).Status()
	return watch.Event{
		Type:   watch.Error,
		Object: &status,
	}
}

func (s *Strategy) toWatchEvent(rec record) (watch.Event, error) {
	return decodeRecordEvent(s.New(), rec)
}

func (s *Strategy) broadcastChange() {
	if s.state != nil {
		s.state.broadcastChange()
	}
}

func (s *Strategy) waitChange() <-chan struct{} {
	if s.state != nil {
		return s.state.waitChange()
	}
	return nil
}

func (s *Strategy) waitForWatchWakeup(ctx context.Context, ch chan<- watch.Event, cursor int64, changed <-chan struct{}, bookmarks <-chan time.Time) (ok bool, polled bool) {
	var pollC <-chan time.Time
	if delay := s.watchPollDelay(); delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		pollC = timer.C
	}

	select {
	case <-ctx.Done():
		return false, false
	case <-bookmarks:
		bm := s.New()
		bm.SetResourceVersion(strconv.FormatInt(cursor, 10))
		if !sendWatchEvent(ctx, ch, watch.Event{Type: watch.Bookmark, Object: bm}) {
			return false, false
		}
		return true, false
	case <-changed:
		return true, false
	case <-pollC:
		return true, true
	}
}

func (s *Strategy) streamWatch(ctx context.Context, namespace string, opts storage.ListOptions, cursor int64, lister iter.Seq2[record, error], ch chan watch.Event) {
	defer close(ch)

	var bookmarks <-chan time.Time
	if opts.ProgressNotify || opts.Predicate.AllowWatchBookmarks {
		ticker := time.NewTicker(watchBookmarkInterval)
		defer ticker.Stop()
		bookmarks = ticker.C
	}

	// Drain initial list or listafter snapshot returned by Watch().
	for rec, err := range lister {
		if err != nil {
			sendWatchEvent(ctx, ch, toWatchEventError(err))
			return
		}
		event, err := s.toWatchEvent(rec)
		if err != nil {
			sendWatchEvent(ctx, ch, toWatchEventError(err))
			return
		}
		if ok, err := opts.Predicate.Matches(event.Object); err != nil {
			sendWatchEvent(ctx, ch, toWatchEventError(err))
			return
		} else if ok {
			if !sendWatchEvent(ctx, ch, event) {
				return
			}
		}
	}

	// Seed the ring buffer with the initial Revision Number so idle watches can
	// park immediately with zero additional DB queries.
	if s.state != nil {
		s.state.ring.Seed(cursor)
	}

	forceDBSync := false
	for {
		if ctx.Err() != nil {
			return
		}

		// Capture the broadcast channel before reading the ring or DB so a write
		// committing concurrently cannot be missed.
		changed := s.waitChange()

		if s.state != nil && !forceDBSync {
			if entries, headRev, ok := s.state.ring.ReadAfter(cursor); ok {
				for _, entry := range entries {
					if namespace != "" && entry.namespace != namespace {
						continue
					}
					match, err := opts.Predicate.Matches(entry.event.Object)
					if err != nil {
						sendWatchEvent(ctx, ch, toWatchEventError(err))
						return
					}
					if !match {
						continue
					}
					ev := watch.Event{
						Type:   entry.event.Type,
						Object: entry.event.Object.DeepCopyObject(),
					}
					if !sendWatchEvent(ctx, ch, ev) {
						return
					}
					s.state.incWatchFanoutEvent(1)
				}
				cursor = headRev
				if len(entries) > 0 {
					continue
				}
				okWake, polled := s.waitForWatchWakeup(ctx, ch, cursor, changed, bookmarks)
				if !okWake {
					return
				}
				if polled {
					s.state.syncFromDB(ctx)
				}
				continue
			}
		}
		forceDBSync = false

		// Slow-consumer fallback or Postgres safety-net poll: query DB listafter.
		s.state.incWatchDBFallback()
		opts.ResourceVersion = strconv.FormatInt(cursor, 10)
		newResourceVersion, dbLister, err := newLister(ctx, &s.db, namespace, opts, true)
		if err != nil {
			sendWatchEvent(ctx, ch, toWatchEventError(err))
			return
		}
		newCursor, err := strconv.ParseInt(newResourceVersion, 10, 64)
		if err != nil {
			sendWatchEvent(ctx, ch, toWatchEventError(err))
			return
		}

		for rec, err := range dbLister {
			if err != nil {
				sendWatchEvent(ctx, ch, toWatchEventError(err))
				return
			}
			event, err := s.toWatchEvent(rec)
			if err != nil {
				sendWatchEvent(ctx, ch, toWatchEventError(err))
				return
			}
			if ok, err := opts.Predicate.Matches(event.Object); err != nil {
				sendWatchEvent(ctx, ch, toWatchEventError(err))
				return
			} else if ok {
				if !sendWatchEvent(ctx, ch, event) {
					return
				}
			}
		}

		if newCursor == cursor {
			okWake, polled := s.waitForWatchWakeup(ctx, ch, cursor, changed, bookmarks)
			if !okWake {
				return
			}
			if polled {
				forceDBSync = true
			}
		}

		cursor = newCursor
	}
}

// watchPollDelay is how long a watch waits before polling the DB as a safety net.
//
// On single-process SQLite (!postgres), all engine-mediated writes push directly
// into the per-table watch ring buffer and wake subscribers in memory, so idle
// polling is disabled (returns 0).
//
// On Postgres, a connected listener covers other processes so the poll stays at
// watchPollInterval with jitter; without a connected listener it falls back to
// fallbackWatchPollInterval.
func (s *Strategy) watchPollDelay() time.Duration {
	if !s.postgres {
		return 0
	}
	if s.listener == nil || !s.listener.Connected() {
		return fallbackWatchPollInterval
	}
	// Every table in a process starts watching at about the same moment, so spread
	// the polls out.
	return watchPollInterval + rand.N(watchPollInterval/4)
}

func (s *Strategy) Destroy() {
	s.destroyOnce.Do(func() {
		if s.onDestroy != nil {
			s.onDestroy()
		}
	})
}

func (s *Strategy) Scheme() *runtime.Scheme {
	return s.scheme
}
