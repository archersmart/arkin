package strategy

import (
	"github.com/archersmart/arkin/pkg/types"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apiserver/pkg/storage"
)

// strategyUnwrapper allows strategy wrappers to expose their underlying
// strategy so adapters can discover optional hook interfaces cleanly.
type strategyUnwrapper interface {
	unwrapStrategy() any
}

func lookupHook[T any](s any) (T, bool) {
	for cur := s; cur != nil; {
		if target, ok := cur.(T); ok {
			return target, true
		}
		unwrapper, ok := cur.(strategyUnwrapper)
		if !ok {
			break
		}
		next := unwrapper.unwrapStrategy()
		if next == cur {
			break
		}
		cur = next
	}
	var zero T
	return zero, false
}

func selectorsFromListOptions(options *metainternalversion.ListOptions) (labels.Selector, fields.Selector) {
	label := labels.Everything()
	if options != nil && options.LabelSelector != nil {
		label = options.LabelSelector
	}
	field := fields.Everything()
	if options != nil && options.FieldSelector != nil {
		field = options.FieldSelector
	}
	return label, field
}

func buildSelectionPredicate(strategy any, scoper types.NamespaceScoper, label labels.Selector, field fields.Selector) storage.SelectionPredicate {
	result := storage.SelectionPredicate{
		Label: label,
		Field: field,
	}
	if attr, ok := lookupHook[GetAttr](strategy); ok {
		result.GetAttrs = attr.GetAttr
	} else {
		result.GetAttrs = types.DefaultGetAttr(scoper)
	}
	return result
}
