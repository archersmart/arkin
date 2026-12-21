package stores

import (
	"github.com/archersmart/arkin/pkg/strategy"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/registry/rest"
)

// Status re-exports strategy.Status so pkg/stores and pkg/strategy share one
// canonical /status subresource implementation.
type Status = strategy.Status

func NewStatus(scheme *runtime.Scheme, updater strategy.StatusUpdater) rest.Storage {
	return strategy.NewStatus(scheme, updater)
}
