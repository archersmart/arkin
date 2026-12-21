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
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apiserver/pkg/registry/rest"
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
// checks). Optional hook interfaces implemented by base (Validator,
// ValidateUpdater, PrepareForCreator, PrepareForUpdater, TableConvertor,
// NamespaceScoper, etc.) are preserved and forwarded.
func NewStrictStatusUpdater(base StatusUpdater, opts ...StrictStatusOption) StatusUpdater {
	var cfg strictStatusConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &strictStatusUpdater{
		StatusUpdater:     base,
		strictStatusHooks: newStrictStatusHooks(base),
		cfg:               cfg,
	}
}

// WithStrictStatusIsolation wraps a CompleteStrategy with strict /status
// isolation on UpdateStatus while delegating all other operations and optional
// hook interfaces (Validator, ValidateUpdater, PrepareForCreator,
// PrepareForUpdater, NameValidator, WarningsOnCreator, WarningsOnUpdater,
// ValidateDeleter, Destroyer, TableConvertor, NamespaceScoper, GetAttr,
// GetToLister) to base.
func WithStrictStatusIsolation(base CompleteStrategy, opts ...StrictStatusOption) CompleteStrategy {
	var cfg strictStatusConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	wrapped := &strictStatusStrategy{
		CompleteStrategy:  base,
		strictStatusHooks: newStrictStatusHooks(base),
		cfg:               cfg,
	}
	if gtl, ok := base.(GetToLister); ok {
		return &strictStatusStrategyWithGetToLister{
			strictStatusStrategy: wrapped,
			GetToLister:          gtl,
		}
	}
	return wrapped
}

// strictStatusHooks forwards optional strategy extension interfaces to base
// while preserving exact default adapter behavior when base does not implement
// a given hook.
type strictStatusHooks struct {
	base                  any
	namespaceScoped       bool
	defaultTableConverter rest.TableConvertor
}

func newStrictStatusHooks(base any) strictStatusHooks {
	return strictStatusHooks{
		base:                  base,
		namespaceScoped:       resolveNamespaceScoped(base),
		defaultTableConverter: rest.NewDefaultTableConvertor(schema.GroupResource{}),
	}
}

func (h *strictStatusHooks) NamespaceScoped() bool {
	return h.namespaceScoped
}

func (h *strictStatusHooks) PrepareForCreate(ctx context.Context, obj runtime.Object) {
	if o, ok := h.base.(PrepareForCreator); ok {
		o.PrepareForCreate(ctx, obj)
	}
}

func (h *strictStatusHooks) Validate(ctx context.Context, obj runtime.Object) field.ErrorList {
	if o, ok := h.base.(Validator); ok {
		return o.Validate(ctx, obj)
	}
	return nil
}

func (h *strictStatusHooks) ValidateName(ctx context.Context, obj runtime.Object) field.ErrorList {
	if o, ok := h.base.(NameValidator); ok {
		return o.ValidateName(ctx, obj)
	}
	return validator.ValidDNSSubdomain.ValidateName(ctx, obj)
}

func (h *strictStatusHooks) WarningsOnCreate(ctx context.Context, obj runtime.Object) []string {
	if o, ok := h.base.(WarningsOnCreator); ok {
		return o.WarningsOnCreate(ctx, obj)
	}
	return nil
}

func (h *strictStatusHooks) PrepareForUpdate(ctx context.Context, obj, old runtime.Object) {
	if o, ok := h.base.(PrepareForUpdater); ok {
		o.PrepareForUpdate(ctx, obj, old)
	}
}

func (h *strictStatusHooks) ValidateUpdate(ctx context.Context, obj, old runtime.Object) field.ErrorList {
	if o, ok := h.base.(ValidateUpdater); ok {
		return o.ValidateUpdate(ctx, obj, old)
	}
	return nil
}

func (h *strictStatusHooks) WarningsOnUpdate(ctx context.Context, obj, old runtime.Object) []string {
	if o, ok := h.base.(WarningsOnUpdater); ok {
		return o.WarningsOnUpdate(ctx, obj, old)
	}
	return nil
}

func (h *strictStatusHooks) ValidateDelete(ctx context.Context, obj runtime.Object) *apierrors.StatusError {
	if o, ok := h.base.(ValidateDeleter); ok {
		return o.ValidateDelete(ctx, obj)
	}
	return nil
}

func (h *strictStatusHooks) ConvertToTable(ctx context.Context, object runtime.Object, tableOptions runtime.Object) (*metav1.Table, error) {
	if o, ok := h.base.(rest.TableConvertor); ok && o != nil {
		return o.ConvertToTable(ctx, object, tableOptions)
	}
	return h.defaultTableConverter.ConvertToTable(ctx, object, tableOptions)
}

func (h *strictStatusHooks) GetAttr(obj runtime.Object) (labels.Set, fields.Set, error) {
	if o, ok := h.base.(GetAttr); ok {
		return o.GetAttr(obj)
	}
	return types.DefaultGetAttr(h)(obj)
}

type strictStatusUpdater struct {
	StatusUpdater
	strictStatusHooks
	cfg strictStatusConfig
}

func (s *strictStatusUpdater) UpdateStatus(ctx context.Context, obj types.Object) (types.Object, error) {
	return updateStatusStrictly(ctx, s.StatusUpdater, s.cfg, obj)
}

type strictStatusStrategy struct {
	CompleteStrategy
	strictStatusHooks
	cfg strictStatusConfig
}

func (s *strictStatusStrategy) UpdateStatus(ctx context.Context, obj types.Object) (types.Object, error) {
	return updateStatusStrictly(ctx, s.CompleteStrategy, s.cfg, obj)
}

type strictStatusStrategyWithGetToLister struct {
	*strictStatusStrategy
	GetToLister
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
