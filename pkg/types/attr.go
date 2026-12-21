package types

import (
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/storage"
)

func DefaultGetAttr(scoper NamespaceScoper) storage.AttrFunc {
	baseFunc := storage.DefaultNamespaceScopedAttr
	if scoper != nil && !scoper.NamespaceScoped() {
		baseFunc = storage.DefaultClusterScopedAttr
	}
	return func(obj runtime.Object) (labels.Set, fields.Set, error) {
		ls, fs, err := baseFunc(obj)
		if err != nil {
			return nil, nil, err
		}

		if f, ok := obj.(Fields); ok {
			if fs == nil {
				fs = fields.Set{}
			}
			for _, field := range f.FieldNames() {
				fs[field] = f.Get(field)
			}
		}

		return ls, fs, nil
	}
}
