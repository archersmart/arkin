package strategy

import (
	"context"

	"github.com/archersmart/arkin/pkg/types"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage"
)

var _ rest.Lister = (*ListAdapter)(nil)

type GetAttr interface {
	GetAttr(obj runtime.Object) (labels.Set, fields.Set, error)
}

type GetToLister interface {
	GetToList(ctx context.Context, namespace, name string) (types.ObjectList, error)
}

type Lister interface {
	List(ctx context.Context, namespace string, opts storage.ListOptions) (types.ObjectList, error)
	New() types.Object
	NewList() types.ObjectList
}

type ListAdapter struct {
	*TableAdapter
	strategy Lister
	scoper   cachedScoper
}

func NewList(strategy Lister) *ListAdapter {
	return &ListAdapter{
		TableAdapter: NewTable(strategy),
		strategy:     strategy,
		scoper:       newCachedScoper(strategy),
	}
}

func (l *ListAdapter) List(ctx context.Context, options *metainternalversion.ListOptions) (runtime.Object, error) {
	label, field := selectorsFromListOptions(options)
	out, err := l.ListPredicate(ctx, l.predicate(label, field), options)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (l *ListAdapter) NamespaceScoped() bool {
	if l == nil {
		return true
	}
	return l.scoper.namespaceScopedFor(l.strategy)
}

func (l *ListAdapter) predicate(label labels.Selector, field fields.Selector) storage.SelectionPredicate {
	return buildSelectionPredicate(l.strategy, l, label, field)
}

// ListPredicate returns a list of all the items matching the given
// SelectionPredicate.
func (l *ListAdapter) ListPredicate(ctx context.Context, p storage.SelectionPredicate, options *metainternalversion.ListOptions) (runtime.Object, error) {
	if options == nil {
		// By default we should serve the request from etcd.
		options = &metainternalversion.ListOptions{ResourceVersion: ""}
	}
	p.Limit = options.Limit
	p.Continue = options.Continue
	ns, _ := request.NamespaceFrom(ctx)
	storageOpts := storage.ListOptions{
		ResourceVersion:      options.ResourceVersion,
		ResourceVersionMatch: options.ResourceVersionMatch,
		Predicate:            p,
	}
	if name, ok := p.MatchesSingle(); ok {
		if gtl, ok := lookupHook[GetToLister](l.strategy); ok {
			return gtl.GetToList(ctx, ns, name)
		}
	}

	return l.strategy.List(ctx, ns, storageOpts)
}

func (l *ListAdapter) NewList() runtime.Object {
	return l.strategy.NewList()
}
