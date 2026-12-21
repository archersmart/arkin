package strategy

import (
	"context"

	"github.com/archersmart/arkin/pkg/types"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/registry/rest"
)

var _ rest.Storage = (*Status)(nil)

type StatusUpdater interface {
	Getter
	Creater

	UpdateStatus(ctx context.Context, obj types.Object) (types.Object, error)
}

type Status struct {
	*TableAdapter
	update *UpdateAdapter
	get    *GetAdapter
}

func NewStatus(scheme *runtime.Scheme, strategy StatusUpdater) *Status {
	return &Status{
		TableAdapter: NewTable(strategy),
		update:       NewUpdateStatus(scheme, strategy),
		get:          NewGet(strategy),
	}
}

func (s *Status) New() runtime.Object {
	return s.update.New()
}

func (s *Status) Destroy() {
}

func (s *Status) Get(ctx context.Context, name string, options *metav1.GetOptions) (runtime.Object, error) {
	return s.get.Get(ctx, name, options)
}

func (s *Status) Update(ctx context.Context, name string, objInfo rest.UpdatedObjectInfo, createValidation rest.ValidateObjectFunc, updateValidation rest.ValidateObjectUpdateFunc, forceAllowCreate bool, options *metav1.UpdateOptions) (runtime.Object, bool, error) {
	return s.update.Update(ctx, name, objInfo, createValidation, updateValidation, false, options)
}
