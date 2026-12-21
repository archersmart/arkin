package strategy

import (
	"context"
	"reflect"

	"github.com/archersmart/arkin/pkg/types"
	"github.com/archersmart/arkin/pkg/validator"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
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

type strictStatusProvider interface {
	updateStatusWithExisting(ctx context.Context, current, incoming types.Object) (types.Object, error)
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
// checks). Optional hook interfaces implemented by base are discovered through
// strategy unwrapping.
func NewStrictStatusUpdater(base StatusUpdater, opts ...StrictStatusOption) StatusUpdater {
	return &strictStatusUpdater{
		StatusUpdater:    base,
		strictStatusBase: newStrictStatusBase(base, opts),
	}
}

// WithStrictStatusIsolation wraps a CompleteStrategy with strict /status
// isolation on UpdateStatus while delegating all other operations and exposing
// base for optional hook discovery by adapters.
func WithStrictStatusIsolation(base CompleteStrategy, opts ...StrictStatusOption) CompleteStrategy {
	wrapped := &strictStatusStrategy{
		CompleteStrategy: base,
		strictStatusBase: newStrictStatusBase(base, opts),
	}
	if gtl, ok := lookupHook[GetToLister](base); ok {
		return &strictStatusStrategyWithGetToLister{
			strictStatusStrategy: wrapped,
			GetToLister:          gtl,
		}
	}
	return wrapped
}

// strictStatusBase holds strict /status configuration and exposes the wrapped
// strategy via strategyUnwrapper so Create/Update/List/Watch/Table/Delete
// adapters discover optional hooks without a manual forwarding proxy.
type strictStatusBase struct {
	base  StatusUpdater
	cfg   strictStatusConfig
	scope cachedScoper
	table *TableAdapter
}

func newStrictStatusBase(base StatusUpdater, opts []StrictStatusOption) strictStatusBase {
	var cfg strictStatusConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return strictStatusBase{
		base:  base,
		cfg:   cfg,
		scope: newCachedScoper(base),
		table: NewTable(base),
	}
}

func (b *strictStatusBase) unwrapStrategy() any   { return b.base }
func (b *strictStatusBase) NamespaceScoped() bool { return b.scope.namespaceScopedFor(b.base) }

func (b *strictStatusBase) updateStatusWithExisting(ctx context.Context, current, incoming types.Object) (types.Object, error) {
	return b.base.UpdateStatus(ctx, mergeStrictStatus(current, incoming, b.cfg))
}

func (b *strictStatusBase) PrepareForCreate(ctx context.Context, obj runtime.Object) {
	if o, ok := lookupHook[PrepareForCreator](b.base); ok {
		o.PrepareForCreate(ctx, obj)
	}
}

func (b *strictStatusBase) Validate(ctx context.Context, obj runtime.Object) field.ErrorList {
	if o, ok := lookupHook[Validator](b.base); ok {
		return o.Validate(ctx, obj)
	}
	return nil
}

func (b *strictStatusBase) ValidateName(ctx context.Context, obj runtime.Object) field.ErrorList {
	if o, ok := lookupHook[NameValidator](b.base); ok {
		return o.ValidateName(ctx, obj)
	}
	return validator.ValidDNSSubdomain.ValidateName(ctx, obj)
}

func (b *strictStatusBase) WarningsOnCreate(ctx context.Context, obj runtime.Object) []string {
	if o, ok := lookupHook[WarningsOnCreator](b.base); ok {
		return o.WarningsOnCreate(ctx, obj)
	}
	return nil
}

func (b *strictStatusBase) PrepareForUpdate(ctx context.Context, obj, old runtime.Object) {
	if o, ok := lookupHook[PrepareForUpdater](b.base); ok {
		o.PrepareForUpdate(ctx, obj, old)
	}
}

func (b *strictStatusBase) ValidateUpdate(ctx context.Context, obj, old runtime.Object) field.ErrorList {
	if o, ok := lookupHook[ValidateUpdater](b.base); ok {
		return o.ValidateUpdate(ctx, obj, old)
	}
	return nil
}

func (b *strictStatusBase) WarningsOnUpdate(ctx context.Context, obj, old runtime.Object) []string {
	if o, ok := lookupHook[WarningsOnUpdater](b.base); ok {
		return o.WarningsOnUpdate(ctx, obj, old)
	}
	return nil
}

func (b *strictStatusBase) ConvertToTable(ctx context.Context, object runtime.Object, tableOptions runtime.Object) (*metav1.Table, error) {
	return b.table.ConvertToTable(ctx, object, tableOptions)
}

func (b *strictStatusBase) GetAttr(obj runtime.Object) (labels.Set, fields.Set, error) {
	if o, ok := lookupHook[GetAttr](b.base); ok {
		return o.GetAttr(obj)
	}
	return types.DefaultGetAttr(b)(obj)
}

func (b *strictStatusBase) ValidateDelete(ctx context.Context, obj runtime.Object) *apierrors.StatusError {
	if o, ok := lookupHook[ValidateDeleter](b.base); ok {
		return o.ValidateDelete(ctx, obj)
	}
	return nil
}

type strictStatusUpdater struct {
	StatusUpdater
	strictStatusBase
}

func (s *strictStatusUpdater) UpdateStatus(ctx context.Context, obj types.Object) (types.Object, error) {
	return updateStatusStrictly(ctx, s.StatusUpdater, s.cfg, obj)
}

type strictStatusStrategy struct {
	CompleteStrategy
	strictStatusBase
}

func (s *strictStatusStrategy) UpdateStatus(ctx context.Context, obj types.Object) (types.Object, error) {
	return updateStatusStrictly(ctx, s.CompleteStrategy, s.cfg, obj)
}

type strictStatusStrategyWithGetToLister struct {
	*strictStatusStrategy
	GetToLister
}

func mergeStrictStatus(current, incoming types.Object, cfg strictStatusConfig) types.Object {
	merged := current.DeepCopyObject().(types.Object)
	// Preserve caller's ResourceVersion so the underlying store still enforces
	// optimistic concurrency (409 Conflict on stale ResourceVersion).
	if rv := incoming.GetResourceVersion(); rv != "" {
		merged.SetResourceVersion(rv)
	}

	srcCopy := incoming.DeepCopyObject().(types.Object)
	copyStatusField(merged, srcCopy, cfg.copyStatus)
	return merged
}

func updateStatusStrictly(ctx context.Context, base StatusUpdater, cfg strictStatusConfig, incoming types.Object) (types.Object, error) {
	current, err := base.Get(ctx, incoming.GetNamespace(), incoming.GetName())
	if err != nil {
		return nil, err
	}
	return base.UpdateStatus(ctx, mergeStrictStatus(current, incoming, cfg))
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
