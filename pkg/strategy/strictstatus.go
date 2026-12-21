package strategy

import (
	"context"
	"reflect"

	"github.com/archersmart/arkin/pkg/types"
	"k8s.io/apimachinery/pkg/runtime"
)

// StatusCopier can be implemented by a Resource to copy only its Status field
// from src into the receiver without reflection.
type StatusCopier interface {
	CopyStatusFrom(src types.Object)
}

// StrictStatusOption configures strict /status isolation behavior.
type StrictStatusOption func(*strictStatusConfig)

type strictStatusConfig struct {
	copyStatus func(dst, src types.Object)
}

// WithStatusCopyFunc supplies a custom function that copies only the Status
// fields from src into dst.
func WithStatusCopyFunc(fn func(dst, src types.Object)) StrictStatusOption {
	return func(c *strictStatusConfig) {
		c.copyStatus = fn
	}
}

// NewStrictStatusUpdater wraps a StatusUpdater so that UpdateStatus fetches the
// persisted Resource and updates only Status (preserving Spec and all metadata
// fields such as Labels, Annotations, Finalizers, DeletionTimestamp,
// OwnerReferences, and Generation while retaining ResourceVersion concurrency
// checks).
func NewStrictStatusUpdater(base StatusUpdater, opts ...StrictStatusOption) StatusUpdater {
	var cfg strictStatusConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &strictStatusUpdater{
		StatusUpdater:   base,
		cfg:             cfg,
		namespaceScoped: resolveNamespaceScoped(base),
	}
}

// WithStrictStatusIsolation wraps a CompleteStrategy with strict /status
// isolation on UpdateStatus while delegating all other operations to base.
func WithStrictStatusIsolation(base CompleteStrategy, opts ...StrictStatusOption) CompleteStrategy {
	var cfg strictStatusConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &strictStatusStrategy{
		CompleteStrategy: base,
		cfg:              cfg,
		namespaceScoped:  resolveNamespaceScoped(base),
	}
}

type strictStatusUpdater struct {
	StatusUpdater
	cfg             strictStatusConfig
	namespaceScoped bool
}

func (s *strictStatusUpdater) NamespaceScoped() bool {
	return s.namespaceScoped
}

func (s *strictStatusUpdater) UpdateStatus(ctx context.Context, obj types.Object) (types.Object, error) {
	return updateStatusStrictly(ctx, s.StatusUpdater, s.cfg, obj)
}

type strictStatusStrategy struct {
	CompleteStrategy
	cfg             strictStatusConfig
	namespaceScoped bool
}

func (s *strictStatusStrategy) NamespaceScoped() bool {
	return s.namespaceScoped
}

func (s *strictStatusStrategy) UpdateStatus(ctx context.Context, obj types.Object) (types.Object, error) {
	return updateStatusStrictly(ctx, s.CompleteStrategy, s.cfg, obj)
}

func updateStatusStrictly(ctx context.Context, base StatusUpdater, cfg strictStatusConfig, incoming types.Object) (types.Object, error) {
	current, err := base.Get(ctx, incoming.GetNamespace(), incoming.GetName())
	if err != nil {
		return nil, err
	}

	merged := current.DeepCopyObject().(types.Object)
	// Preserve caller's ResourceVersion so the underlying store still enforces
	// optimistic concurrency (409 Conflict on stale ResourceVersion).
	if rv := incoming.GetResourceVersion(); rv != "" {
		merged.SetResourceVersion(rv)
	}

	srcCopy := incoming.DeepCopyObject().(types.Object)
	copyStatusField(merged, srcCopy, cfg.copyStatus)

	return base.UpdateStatus(ctx, merged)
}

func copyStatusField(dst, src types.Object, customCopy func(dst, src types.Object)) {
	if customCopy != nil {
		customCopy(dst, src)
		return
	}
	if copier, ok := dst.(StatusCopier); ok {
		copier.CopyStatusFrom(src)
		return
	}
	if uDst, ok := dst.(runtime.Unstructured); ok {
		if uSrc, ok := src.(runtime.Unstructured); ok {
			dstMap := uDst.UnstructuredContent()
			srcMap := uSrc.UnstructuredContent()
			if dstMap == nil {
				return
			}
			if statusVal, exists := srcMap["status"]; exists {
				dstMap["status"] = runtime.DeepCopyJSONValue(statusVal)
			} else {
				delete(dstMap, "status")
			}
			return
		}
	}

	dv := reflect.ValueOf(dst)
	sv := reflect.ValueOf(src)
	if dv.Kind() != reflect.Pointer || sv.Kind() != reflect.Pointer || dv.IsNil() || sv.IsNil() {
		return
	}
	de := dv.Elem()
	se := sv.Elem()
	if de.Kind() != reflect.Struct || se.Kind() != reflect.Struct || de.Type() != se.Type() {
		return
	}
	dstField := de.FieldByName("Status")
	srcField := se.FieldByName("Status")
	if dstField.IsValid() && dstField.CanSet() && srcField.IsValid() && srcField.Type().AssignableTo(dstField.Type()) {
		dstField.Set(srcField)
	}
}
