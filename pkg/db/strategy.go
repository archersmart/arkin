package db

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"strconv"
	"sync"
	"time"

	kotel "github.com/archersmart/arkin/pkg/otel"
	"github.com/archersmart/arkin/pkg/strategy"
	"github.com/archersmart/arkin/pkg/types"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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

// Strategy is a thin public handle delegating per-Resource operations to one
// shared tableEngine. Multiple handles for the same Kind share the same engine.
type Strategy struct {
	engine      *tableEngine
	scheme      *runtime.Scheme
	onDestroy   func()
	destroyOnce sync.Once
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

func newStrategyHandle(engine *tableEngine, scheme *runtime.Scheme, onDestroy func()) *Strategy {
	return &Strategy{
		engine:    engine,
		scheme:    scheme,
		onDestroy: onDestroy,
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

	engine, err := newTableEngine(ctx, tableEngineConfig{
		sqlDB:           sqlDB,
		readSQLDB:       readSQLDB,
		gvk:             gvk,
		objTemplate:     objTemplate,
		objListTemplate: objListTemplate,
		tableName:       tableName,
		fieldNames:      fieldNames,
		indexFields:     indexFields,
		clusterScoped:   !namespaceScoped,
		dialect:         dialectFor(postgres),
		listener:        listener,
		ringSize:        defaultWatchRingSize,
		compactionReady: compactionReady,
	})
	if err != nil {
		return nil, err
	}

	compactCtx, cancel := context.WithCancel(ctx)
	go func() {
		timer := time.NewTimer(initialCompactionDelay())
		defer timer.Stop()

		for {
			select {
			case <-compactCtx.Done():
				return
			case <-timer.C:
				if count, err := engine.db.compact(compactCtx); err != nil {
					if compactCtx.Err() == nil {
						klog.Errorf("failed to compact %q: %v", tableName, err)
					}
				} else if count > 0 {
					klog.Infof("compacted %q: %d revisions", tableName, count)
				}
				timer.Reset(compactionInterval)
			}
		}
	}()

	return newStrategyHandle(engine, scheme, func() {
		cancel()
		engine.Close()
	}), nil
}

func initialCompactionDelay() time.Duration {
	return utilwait.Jitter(compactionInterval, compactionJitterFactor) - compactionInterval/2
}

func (s *Strategy) NamespaceScoped() bool {
	return s.engine.NamespaceScoped()
}

func (s *Strategy) New() types.Object {
	return s.engine.New()
}

func (s *Strategy) NewList() types.ObjectList {
	return s.engine.NewList()
}

func (s *Strategy) Create(ctx context.Context, object types.Object) (types.Object, error) {
	if kotel.Enabled(ctx, kotel.LevelBasic) {
		var span trace.Span
		ctx, span = kotel.StartSpanIfParent(ctx, tracer, "dbStrategyCreate", trace.WithAttributes(kotel.ObjectToAttributes(object, attribute.String("gvk", s.engine.GVKString()))...))
		defer span.End()
	}
	return s.engine.Create(ctx, object)
}

func (s *Strategy) Get(ctx context.Context, namespace, name string) (types.Object, error) {
	if kotel.Enabled(ctx, kotel.LevelBasic) {
		attrs := []attribute.KeyValue{attribute.String("gvk", s.engine.GVKString())}
		if namespace != "" {
			attrs = append(attrs, attribute.String("namespace", namespace))
		}
		var span trace.Span
		ctx, span = kotel.StartSpanIfParent(ctx, tracer, "dbStrategyGet", trace.WithAttributes(attrs...))
		defer span.End()
	}
	return s.engine.Get(ctx, namespace, name)
}

func (s *Strategy) Update(ctx context.Context, obj types.Object) (types.Object, error) {
	if kotel.Enabled(ctx, kotel.LevelBasic) {
		var span trace.Span
		ctx, span = kotel.StartSpanIfParent(ctx, tracer, "dbStrategyUpdate", trace.WithAttributes(kotel.ObjectToAttributes(obj, attribute.String("gvk", s.engine.GVKString()))...))
		defer span.End()
	}
	return s.engine.Update(ctx, obj, true)
}

func (s *Strategy) UpdateStatus(ctx context.Context, obj types.Object) (types.Object, error) {
	if kotel.Enabled(ctx, kotel.LevelBasic) {
		var span trace.Span
		ctx, span = kotel.StartSpanIfParent(ctx, tracer, "dbStrategyUpdateStatus", trace.WithAttributes(kotel.ObjectToAttributes(obj, attribute.String("gvk", s.engine.GVKString()))...))
		defer span.End()
	}
	return s.engine.Update(ctx, obj, false)
}

func (s *Strategy) List(ctx context.Context, namespace string, opts storage.ListOptions) (types.ObjectList, error) {
	if kotel.Enabled(ctx, kotel.LevelBasic) {
		var span trace.Span
		ctx, span = kotel.StartSpanIfParent(ctx, tracer, "dbStrategyList", trace.WithAttributes(kotel.ListOptionsToAttributes(opts, attribute.String("gvk", s.engine.GVKString()), attribute.String("namespace", namespace))...))
		defer span.End()
	}
	return s.engine.List(ctx, namespace, opts)
}

func (s *Strategy) Delete(ctx context.Context, obj types.Object) (types.Object, error) {
	if kotel.Enabled(ctx, kotel.LevelBasic) {
		var span trace.Span
		ctx, span = kotel.StartSpanIfParent(ctx, tracer, "dbStrategyDelete", trace.WithAttributes(kotel.ObjectToAttributes(obj, attribute.String("gvk", s.engine.GVKString()))...))
		defer span.End()
	}
	return s.engine.Delete(ctx, obj)
}

func (s *Strategy) Watch(ctx context.Context, namespace string, opts storage.ListOptions) (<-chan watch.Event, error) {
	if kotel.Enabled(ctx, kotel.LevelBasic) {
		var span trace.Span
		ctx, span = kotel.StartSpanIfParent(ctx, tracer, "dbStrategyWatch", trace.WithAttributes(kotel.ListOptionsToAttributes(opts, attribute.String("gvk", s.engine.GVKString()), attribute.String("namespace", namespace))...))
		defer span.End()
	}
	return s.engine.Watch(ctx, namespace, opts)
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

func sendWatchEvent(ctx context.Context, ch chan<- watch.Event, ev watch.Event) bool {
	select {
	case ch <- ev:
		return true
	case <-ctx.Done():
		return false
	}
}

func toWatchEventError(err error) watch.Event {
	var status = apierrors.NewInternalError(err).Status()
	if apiErr, ok := err.(apierrors.APIStatus); ok {
		status = apiErr.Status()
	}
	return watch.Event{
		Type:   watch.Error,
		Object: &status,
	}
}
