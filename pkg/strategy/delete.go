package strategy

import (
	"context"

	"github.com/archersmart/arkin/pkg/types"
	apierror "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/rest"
)

type ValidateDeleter interface {
	ValidateDelete(ctx context.Context, obj runtime.Object) *apierror.StatusError
}

type Deleter interface {
	Getter

	Delete(ctx context.Context, obj types.Object) (types.Object, error)
}

var _ rest.GracefulDeleter = (*DeleteAdapter)(nil)

func NewDelete(scheme *runtime.Scheme, strategy Deleter) *DeleteAdapter {
	return &DeleteAdapter{
		scheme:   scheme,
		strategy: strategy,
	}
}

type DeleteAdapter struct {
	scheme          *runtime.Scheme
	strategy        Deleter
	ValidateDeleter ValidateDeleter
}

func (a *DeleteAdapter) ObjectKinds(obj runtime.Object) ([]schema.GroupVersionKind, bool, error) {
	return a.scheme.ObjectKinds(obj)
}

func (a *DeleteAdapter) Recognizes(gvk schema.GroupVersionKind) bool {
	return a.scheme.Recognizes(gvk)
}

func (a *DeleteAdapter) Delete(ctx context.Context, name string, deleteValidation rest.ValidateObjectFunc, options *metav1.DeleteOptions) (runtime.Object, bool, error) {
	ns, _ := genericapirequest.NamespaceFrom(ctx)
	obj, err := a.strategy.Get(ctx, ns, name)
	if err != nil {
		return nil, false, err
	}

	// support older consumers of delete by treating "nil" as delete immediately
	if options == nil {
		options = metav1.NewDeleteOptions(0)
	}

	graceful, gracefulPending, err := rest.BeforeDelete(a, ctx, obj, options)
	if err != nil {
		return nil, false, err
	}
	if gracefulPending {
		return obj, false, nil
	}

	if deleteValidation != nil {
		err = deleteValidation(ctx, obj)
		if err != nil {
			return nil, false, err
		}
	}

	if !graceful && !obj.GetDeletionTimestamp().IsZero() {
		return obj, false, nil
	}

	if a.ValidateDeleter != nil {
		if err := a.ValidateDeleter.ValidateDelete(ctx, obj); err != nil {
			return nil, false, err
		}
	}

	if obj.GetDeletionTimestamp().IsZero() {
		now := metav1.Now()
		obj.SetDeletionTimestamp(&now)
	}

	if len(options.DryRun) != 0 && options.DryRun[0] == metav1.DryRunAll {
		return obj, false, nil
	}

	newObj, err := a.strategy.Delete(ctx, obj)
	if err != nil {
		return newObj, false, err
	}

	// Report immediate deletion only when no graceful delete or pending finalizers remain.
	deletedImmediately := !graceful && len(obj.GetFinalizers()) == 0 && (newObj == nil || len(newObj.GetFinalizers()) == 0)
	return newObj, deletedImmediately, nil
}
