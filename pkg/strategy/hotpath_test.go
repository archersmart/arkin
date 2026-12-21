package strategy

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/archersmart/arkin/pkg/types"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/storage"
)

type clusterScopedWidget struct {
	testWidget
}

func (c *clusterScopedWidget) NamespaceScoped() bool {
	return false
}

func (c *clusterScopedWidget) DeepCopyObject() runtime.Object {
	cp := *c
	c.ObjectMeta.DeepCopyInto(&cp.ObjectMeta)
	return &cp
}

type countingStrategy struct {
	newCalls    atomic.Int64
	createCalls atomic.Int64
	failFirst   int
	cluster     bool
}

func (s *countingStrategy) New() types.Object {
	s.newCalls.Add(1)
	if s.cluster {
		return &clusterScopedWidget{}
	}
	return &testWidget{}
}

func (s *countingStrategy) NewList() types.ObjectList {
	return &testWidgetList{}
}

func (s *countingStrategy) Create(_ context.Context, obj types.Object) (types.Object, error) {
	n := s.createCalls.Add(1)
	if int(n) <= s.failFirst {
		return nil, apierrors.NewAlreadyExists(schema.GroupResource{Group: "test.arkin.io", Resource: "testwidgets"}, obj.GetName())
	}
	return obj, nil
}

func (s *countingStrategy) List(_ context.Context, _ string, _ storage.ListOptions) (types.ObjectList, error) {
	return &testWidgetList{}, nil
}

func (s *countingStrategy) Watch(_ context.Context, _ string, _ storage.ListOptions) (<-chan watch.Event, error) {
	ch := make(chan watch.Event)
	close(ch)
	return ch, nil
}

func TestAdaptersCacheNamespaceScoped(t *testing.T) {
	scheme := newTestWidgetScheme()

	t.Run("ListAdapter caches NamespaceScoped", func(t *testing.T) {
		st := &countingStrategy{cluster: true}
		adapter := NewList(st)
		afterConstruct := st.newCalls.Load()
		for range 20 {
			require.False(t, adapter.NamespaceScoped())
		}
		require.Equal(t, afterConstruct, st.newCalls.Load(), "ListAdapter.NamespaceScoped should not call strategy.New() after construction")
	})

	t.Run("WatchAdapter caches NamespaceScoped", func(t *testing.T) {
		st := &countingStrategy{cluster: true}
		adapter := NewWatch(st)
		afterConstruct := st.newCalls.Load()
		for range 20 {
			require.False(t, adapter.NamespaceScoped())
		}
		require.Equal(t, afterConstruct, st.newCalls.Load(), "WatchAdapter.NamespaceScoped should not call strategy.New() after construction")
	})

	t.Run("CreateAdapter caches NamespaceScoped", func(t *testing.T) {
		st := &countingStrategy{cluster: false}
		adapter := NewCreate(scheme, st)
		afterConstruct := st.newCalls.Load()
		for range 20 {
			require.True(t, adapter.NamespaceScoped())
		}
		require.Equal(t, afterConstruct, st.newCalls.Load(), "CreateAdapter.NamespaceScoped should not call strategy.New() after construction")
	})

	t.Run("ScoperAdapter caches NamespaceScoped", func(t *testing.T) {
		st := &countingStrategy{cluster: true}
		adapter := NewScoper(st)
		afterConstruct := st.newCalls.Load()
		for range 20 {
			require.False(t, adapter.NamespaceScoped())
		}
		require.Equal(t, afterConstruct, st.newCalls.Load(), "ScoperAdapter.NamespaceScoped should not call strategy.New() after construction")
	})
}

func TestCreateAdapterSkipsDeepCopyWithoutGenerateName(t *testing.T) {
	scheme := newTestWidgetScheme()
	ctx := genericapirequest.WithNamespace(context.Background(), "default")

	t.Run("explicit name skips DeepCopyObject", func(t *testing.T) {
		st := &countingStrategy{}
		adapter := NewCreate(scheme, st)

		copies := 0
		obj := &testWidget{
			ObjectMeta:    metav1.ObjectMeta{Name: "explicit-name", Namespace: "default"},
			deepCopyCalls: &copies,
		}
		out, err := adapter.Create(ctx, obj, nil, &metav1.CreateOptions{})
		require.NoError(t, err)
		require.Equal(t, "explicit-name", out.(types.Object).GetName())
		require.Equal(t, 0, copies, "Create without GenerateName must not DeepCopyObject")
	})

	t.Run("generateName retries on AlreadyExists using pristine copy", func(t *testing.T) {
		st := &countingStrategy{failFirst: 2}
		adapter := NewCreate(scheme, st)

		copies := 0
		obj := &testWidget{
			ObjectMeta:    metav1.ObjectMeta{GenerateName: "widget-", Namespace: "default"},
			deepCopyCalls: &copies,
		}
		out, err := adapter.Create(ctx, obj, nil, &metav1.CreateOptions{})
		require.NoError(t, err)
		require.Equal(t, int64(3), st.createCalls.Load())
		require.NotEmpty(t, out.(types.Object).GetName())
		require.GreaterOrEqual(t, copies, 1)
	})
}
