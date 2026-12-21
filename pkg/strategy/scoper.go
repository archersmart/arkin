package strategy

import "github.com/archersmart/arkin/pkg/types"

type cachedScoper struct {
	namespaceScoped bool
	cached          bool
}

func newCachedScoper(strategy any) cachedScoper {
	if strategy == nil {
		return cachedScoper{}
	}
	return cachedScoper{
		namespaceScoped: resolveNamespaceScoped(strategy),
		cached:          true,
	}
}

func (c cachedScoper) namespaceScopedFor(strategy any) bool {
	if c.cached {
		return c.namespaceScoped
	}
	return resolveNamespaceScoped(strategy)
}

type ScoperAdapter struct {
	strategy Newer
	scoper   cachedScoper
}

func NewScoper(strategy Newer) *ScoperAdapter {
	return &ScoperAdapter{
		strategy: strategy,
		scoper:   newCachedScoper(strategy),
	}
}

func (s *ScoperAdapter) NamespaceScoped() bool {
	if s == nil {
		return true
	}
	return s.scoper.namespaceScopedFor(s.strategy)
}

func resolveNamespaceScoped(strategy any) bool {
	if strategy == nil {
		return true
	}
	if o, ok := lookupHook[types.NamespaceScoper](strategy); ok {
		return o.NamespaceScoped()
	}
	if n, ok := lookupHook[Newer](strategy); ok {
		if o, ok := n.New().(types.NamespaceScoper); ok {
			return o.NamespaceScoped()
		}
	}
	return true
}
