package strategy

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/archersmart/arkin/pkg/types"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
)

type inMemoryCompleteStrategy struct {
	scheme *runtime.Scheme
	stored types.Object
	rv     int
}

func (m *inMemoryCompleteStrategy) Create(_ context.Context, obj types.Object) (types.Object, error) {
	m.rv++
	cp := obj.DeepCopyObject().(types.Object)
	cp.SetResourceVersion(strconv.Itoa(m.rv))
	m.stored = cp
	return cp.DeepCopyObject().(types.Object), nil
}

func (m *inMemoryCompleteStrategy) New() types.Object { return &testWidget{} }

func (m *inMemoryCompleteStrategy) Get(_ context.Context, _, name string) (types.Object, error) {
	if m.stored == nil || m.stored.GetName() != name {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: "test.arkin.io", Resource: "testwidgets"}, name)
	}
	return m.stored.DeepCopyObject().(types.Object), nil
}

func (m *inMemoryCompleteStrategy) List(_ context.Context, _ string, _ storage.ListOptions) (types.ObjectList, error) {
	return &testWidgetList{}, nil
}

func (m *inMemoryCompleteStrategy) NewList() types.ObjectList { return &testWidgetList{} }

func (m *inMemoryCompleteStrategy) Update(_ context.Context, obj types.Object) (types.Object, error) {
	return m.writeWithConflictCheck(obj)
}

func (m *inMemoryCompleteStrategy) UpdateStatus(_ context.Context, obj types.Object) (types.Object, error) {
	return m.writeWithConflictCheck(obj)
}

func (m *inMemoryCompleteStrategy) writeWithConflictCheck(obj types.Object) (types.Object, error) {
	if m.stored == nil {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: "test.arkin.io", Resource: "testwidgets"}, obj.GetName())
	}
	if obj.GetResourceVersion() != "" && obj.GetResourceVersion() != m.stored.GetResourceVersion() {
		return nil, apierrors.NewConflict(schema.GroupResource{Group: "test.arkin.io", Resource: "testwidgets"}, obj.GetName(), nil)
	}
	m.rv++
	cp := obj.DeepCopyObject().(types.Object)
	cp.SetResourceVersion(strconv.Itoa(m.rv))
	m.stored = cp
	return cp.DeepCopyObject().(types.Object), nil
}

func (m *inMemoryCompleteStrategy) Delete(_ context.Context, obj types.Object) (types.Object, error) {
	m.stored = nil
	return obj, nil
}

func (m *inMemoryCompleteStrategy) Watch(_ context.Context, _ string, _ storage.ListOptions) (<-chan watch.Event, error) {
	ch := make(chan watch.Event)
	close(ch)
	return ch, nil
}

func (m *inMemoryCompleteStrategy) Destroy()                {}
func (m *inMemoryCompleteStrategy) Scheme() *runtime.Scheme { return m.scheme }

func TestWithStrictStatusIsolationPreservesSpecAndMetadata(t *testing.T) {
	scheme := newTestWidgetScheme()
	delTime := metav1.NewTime(time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC))
	ownerRef := metav1.OwnerReference{
		APIVersion: "test.arkin.io/v1",
		Kind:       "Parent",
		Name:       "parent-1",
		UID:        "parent-uid-1",
	}

	base := &inMemoryCompleteStrategy{
		scheme: scheme,
		rv:     1,
		stored: &testWidget{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "w1",
				Namespace:         "default",
				UID:               "uid-1",
				ResourceVersion:   "1",
				Generation:        7,
				Labels:            map[string]string{"env": "prod"},
				Annotations:       map[string]string{"note": "keep-me"},
				Finalizers:        []string{"arkin.io/protect"},
				DeletionTimestamp: &delTime,
				OwnerReferences:   []metav1.OwnerReference{ownerRef},
			},
			Spec:   testWidgetSpec{Message: "original-spec"},
			Status: testWidgetStatus{Phase: "Pending", Reasons: []string{"init"}},
		},
	}

	strict := WithStrictStatusIsolation(base)

	// Incoming status update attempts to clobber Spec and every metadata field.
	incoming := &testWidget{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "w1",
			Namespace:         "default",
			UID:               "uid-clobbered",
			ResourceVersion:   "1",
			Generation:        999,
			Labels:            map[string]string{"env": "hacked"},
			Annotations:       map[string]string{"note": "clobbered"},
			Finalizers:        nil,
			DeletionTimestamp: nil,
			OwnerReferences:   nil,
		},
		Spec:   testWidgetSpec{Message: "clobbered-spec"},
		Status: testWidgetStatus{Phase: "Ready", Reasons: []string{"healthy"}},
	}

	updatedObj, err := strict.UpdateStatus(context.Background(), incoming)
	require.NoError(t, err)

	updated := updatedObj.(*testWidget)
	// Status and ResourceVersion updated.
	require.Equal(t, "Ready", updated.Status.Phase)
	require.Equal(t, []string{"healthy"}, updated.Status.Reasons)
	require.Equal(t, "2", updated.ResourceVersion)

	// Spec and all metadata preserved from persisted object.
	require.Equal(t, "original-spec", updated.Spec.Message)
	require.Equal(t, int64(7), updated.Generation)
	require.Equal(t, map[string]string{"env": "prod"}, updated.Labels)
	require.Equal(t, map[string]string{"note": "keep-me"}, updated.Annotations)
	require.Equal(t, []string{"arkin.io/protect"}, updated.Finalizers)
	require.NotNil(t, updated.DeletionTimestamp)
	require.True(t, updated.DeletionTimestamp.Time.Equal(delTime.Time))
	require.Equal(t, []metav1.OwnerReference{ownerRef}, updated.OwnerReferences)

	// Mutating incoming slice after UpdateStatus must not alias persisted status.
	incoming.Status.Reasons[0] = "mutated-later"
	reloaded, err := strict.Get(context.Background(), "default", "w1")
	require.NoError(t, err)
	require.Equal(t, []string{"healthy"}, reloaded.(*testWidget).Status.Reasons)
}

func TestStrictStatusIsolationPreservesOptimisticConcurrency(t *testing.T) {
	scheme := newTestWidgetScheme()
	base := &inMemoryCompleteStrategy{
		scheme: scheme,
		rv:     5,
		stored: &testWidget{
			ObjectMeta: metav1.ObjectMeta{Name: "w1", Namespace: "default", ResourceVersion: "5"},
			Spec:       testWidgetSpec{Message: "v5"},
			Status:     testWidgetStatus{Phase: "Running"},
		},
	}

	updater := NewStrictStatusUpdater(base)
	_, err := updater.UpdateStatus(context.Background(), &testWidget{
		ObjectMeta: metav1.ObjectMeta{Name: "w1", Namespace: "default", ResourceVersion: "3"},
		Status:     testWidgetStatus{Phase: "Done"},
	})
	require.True(t, apierrors.IsConflict(err), "stale ResourceVersion must still trigger 409 Conflict")
}

func TestStrictStatusIsolationSupportsUnstructuredAndCustomCopy(t *testing.T) {
	t.Run("unstructured object", func(t *testing.T) {
		scheme := newTestWidgetScheme()
		u := &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": "test.arkin.io/v1",
				"kind":       "Dynamic",
				"metadata": map[string]any{
					"name":            "dyn-1",
					"namespace":       "default",
					"resourceVersion": "1",
					"finalizers":      []any{"arkin.io/keep"},
				},
				"spec":   map[string]any{"replicas": int64(3)},
				"status": map[string]any{"ready": int64(0)},
			},
		}
		base := &inMemoryCompleteStrategy{scheme: scheme, rv: 1, stored: u}
		strict := NewStrictStatusUpdater(base)

		incoming := &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": "test.arkin.io/v1",
				"kind":       "Dynamic",
				"metadata": map[string]any{
					"name":            "dyn-1",
					"namespace":       "default",
					"resourceVersion": "1",
				},
				"spec":   map[string]any{"replicas": int64(99)},
				"status": map[string]any{"ready": int64(3)},
			},
		}

		out, err := strict.UpdateStatus(context.Background(), incoming)
		require.NoError(t, err)
		got := out.(*unstructured.Unstructured)
		require.Equal(t, int64(3), got.Object["spec"].(map[string]any)["replicas"])
		require.Equal(t, int64(3), got.Object["status"].(map[string]any)["ready"])
		require.Equal(t, []string{"arkin.io/keep"}, got.GetFinalizers())
	})

	t.Run("custom copy function", func(t *testing.T) {
		scheme := newTestWidgetScheme()
		base := &inMemoryCompleteStrategy{
			scheme: scheme,
			rv:     1,
			stored: &testWidget{
				ObjectMeta: metav1.ObjectMeta{Name: "w2", Namespace: "default", ResourceVersion: "1"},
				Spec:       testWidgetSpec{Message: "keep"},
				Status:     testWidgetStatus{Phase: "Old"},
			},
		}
		called := false
		strict := WithStrictStatusIsolation(base, WithStatusCopyFunc(func(dst, src types.Object) {
			called = true
			dst.(*testWidget).Status = src.(*testWidget).Status
		}))

		out, err := strict.UpdateStatus(context.Background(), &testWidget{
			ObjectMeta: metav1.ObjectMeta{Name: "w2", Namespace: "default", ResourceVersion: "1"},
			Spec:       testWidgetSpec{Message: "clobber"},
			Status:     testWidgetStatus{Phase: "CustomUpdated"},
		})
		require.NoError(t, err)
		require.True(t, called)
		require.Equal(t, "keep", out.(*testWidget).Spec.Message)
		require.Equal(t, "CustomUpdated", out.(*testWidget).Status.Phase)
	})
}
