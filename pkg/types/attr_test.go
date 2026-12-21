package types

import (
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

type countingScoper struct {
	namespaced bool
	calls      atomic.Int64
}

func (c *countingScoper) NamespaceScoped() bool {
	c.calls.Add(1)
	return c.namespaced
}

type attrTestObject struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Phase             string `json:"phase,omitempty"`
}

func (o *attrTestObject) DeepCopyObject() runtime.Object {
	cp := *o
	return &cp
}

func (o *attrTestObject) FieldNames() []string {
	return []string{"spec.phase"}
}

func (o *attrTestObject) Has(field string) bool {
	return field == "spec.phase"
}

func (o *attrTestObject) Get(field string) string {
	if field == "spec.phase" {
		return o.Phase
	}
	return ""
}

func TestDefaultGetAttrNamespacedAndClusterScoped(t *testing.T) {
	obj := &attrTestObject{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "widget-1",
			Namespace: "ns-a",
			Labels:    map[string]string{"app": "arkin"},
		},
		Phase: "Running",
	}

	nsScoper := &countingScoper{namespaced: true}
	nsAttr := DefaultGetAttr(nsScoper)

	for range 10 {
		ls, fs, err := nsAttr(obj)
		require.NoError(t, err)
		require.Equal(t, "arkin", ls.Get("app"))
		require.Equal(t, "widget-1", fs.Get("metadata.name"))
		require.Equal(t, "ns-a", fs.Get("metadata.namespace"))
		require.Equal(t, "Running", fs.Get("spec.phase"))
	}
	require.Equal(t, int64(1), nsScoper.calls.Load(), "NamespaceScoped should be resolved once when building DefaultGetAttr")

	clusterScoper := &countingScoper{namespaced: false}
	clusterAttr := DefaultGetAttr(clusterScoper)

	ls, fs, err := clusterAttr(obj)
	require.NoError(t, err)
	require.Equal(t, "arkin", ls.Get("app"))
	require.Equal(t, "widget-1", fs.Get("metadata.name"))
	require.False(t, fs.Has("metadata.namespace"))
	require.Equal(t, "Running", fs.Get("spec.phase"))
	require.Equal(t, int64(1), clusterScoper.calls.Load())
}
