package strategy

import "github.com/archersmart/arkin/pkg/types"

type ScoperAdapter struct {
	strategy        Newer
	namespaceScoped bool
	scopedCached    bool
}

func NewScoper(strategy Newer) *ScoperAdapter {
	adapter := &ScoperAdapter{
		strategy: strategy,
	}
	if strategy != nil {
		adapter.namespaceScoped = resolveNamespaceScoped(strategy)
		adapter.scopedCached = true
	}
	return adapter
}

func (s *ScoperAdapter) NamespaceScoped() bool {
	if s == nil {
		return true
	}
	if s.scopedCached {
		return s.namespaceScoped
	}
	if s.strategy != nil {
		return resolveNamespaceScoped(s.strategy)
	}
	return true
}

func resolveNamespaceScoped(strategy any) bool {
	if strategy == nil {
		return true
	}
	if o, ok := strategy.(types.NamespaceScoper); ok {
		return o.NamespaceScoped()
	}
	if n, ok := strategy.(Newer); ok {
		if o, ok := n.New().(types.NamespaceScoper); ok {
			return o.NamespaceScoped()
		}
	}
	return true
}
