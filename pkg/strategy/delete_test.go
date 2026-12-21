package strategy

import (
	"context"
	"errors"
	"testing"

	"github.com/archersmart/arkin/pkg/types"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ktypes "k8s.io/apimachinery/pkg/types"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
)

type testWidget struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              testWidgetSpec   `json:"spec,omitempty"`
	Status            testWidgetStatus `json:"status,omitempty"`
	deepCopyCalls     *int
}

type testWidgetSpec struct {
	Message string `json:"message,omitempty"`
}

type testWidgetStatus struct {
	Phase   string   `json:"phase,omitempty"`
	Reasons []string `json:"reasons,omitempty"`
}

func (w *testWidget) DeepCopyObject() runtime.Object {
	if w.deepCopyCalls != nil {
		*w.deepCopyCalls++
	}
	cp := *w
	w.ObjectMeta.DeepCopyInto(&cp.ObjectMeta)
	if w.Status.Reasons != nil {
		cp.Status.Reasons = append([]string(nil), w.Status.Reasons...)
	}
	return &cp
}

type testWidgetList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []testWidget `json:"items"`
}

func (l *testWidgetList) DeepCopyObject() runtime.Object {
	cp := *l
	l.ListMeta.DeepCopyInto(&cp.ListMeta)
	if l.Items != nil {
		cp.Items = make([]testWidget, len(l.Items))
		for i := range l.Items {
			cp.Items[i] = *l.Items[i].DeepCopyObject().(*testWidget)
		}
	}
	return &cp
}

func newTestWidgetScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	gv := schema.GroupVersion{Group: "test.arkin.io", Version: "v1"}
	s.AddKnownTypes(gv, &testWidget{}, &testWidgetList{})
	metav1.AddToGroupVersion(s, gv)
	return s
}

type fakeDeleter struct {
	obj       types.Object
	deleteErr error
	deleted   int
}

func (f *fakeDeleter) Get(_ context.Context, _, _ string) (types.Object, error) {
	return f.obj.DeepCopyObject().(types.Object), nil
}

func (f *fakeDeleter) Delete(_ context.Context, obj types.Object) (types.Object, error) {
	f.deleted++
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	return obj, nil
}

func TestDeleteAdapterRespectsFinalizersAndErrors(t *testing.T) {
	scheme := newTestWidgetScheme()
	ctx := genericapirequest.WithNamespace(context.Background(), "default")

	t.Run("no finalizers deletes immediately", func(t *testing.T) {
		f := &fakeDeleter{
			obj: &testWidget{
				ObjectMeta: metav1.ObjectMeta{Name: "w1", Namespace: "default", UID: "uid-1", ResourceVersion: "1"},
			},
		}
		adapter := NewDelete(scheme, f)
		out, deletedImmediately, err := adapter.Delete(ctx, "w1", nil, &metav1.DeleteOptions{})
		require.NoError(t, err)
		require.True(t, deletedImmediately)
		require.Equal(t, 1, f.deleted)
		require.NotNil(t, out.(types.Object).GetDeletionTimestamp())
	})

	t.Run("with finalizers returns deletedImmediately false", func(t *testing.T) {
		f := &fakeDeleter{
			obj: &testWidget{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "w-fin",
					Namespace:       "default",
					UID:             "uid-2",
					ResourceVersion: "2",
					Finalizers:      []string{"arkin.io/cleanup"},
				},
			},
		}
		adapter := NewDelete(scheme, f)
		out, deletedImmediately, err := adapter.Delete(ctx, "w-fin", nil, &metav1.DeleteOptions{})
		require.NoError(t, err)
		require.False(t, deletedImmediately, "object with finalizers must not be reported as deleted immediately")
		require.Equal(t, 1, f.deleted)
		require.NotNil(t, out.(types.Object).GetDeletionTimestamp())
	})

	t.Run("delete error returns deletedImmediately false", func(t *testing.T) {
		f := &fakeDeleter{
			obj: &testWidget{
				ObjectMeta: metav1.ObjectMeta{Name: "w-err", Namespace: "default", UID: "uid-3", ResourceVersion: "3"},
			},
			deleteErr: errors.New("storage failure"),
		}
		adapter := NewDelete(scheme, f)
		_, deletedImmediately, err := adapter.Delete(ctx, "w-err", nil, &metav1.DeleteOptions{})
		require.Error(t, err)
		require.False(t, deletedImmediately)
	})

	t.Run("already terminating skips strategy delete", func(t *testing.T) {
		now := metav1.Now()
		f := &fakeDeleter{
			obj: &testWidget{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "w-term",
					Namespace:         "default",
					UID:               "uid-4",
					ResourceVersion:   "4",
					DeletionTimestamp: &now,
					Finalizers:        []string{"arkin.io/cleanup"},
				},
			},
		}
		adapter := NewDelete(scheme, f)
		_, deletedImmediately, err := adapter.Delete(ctx, "w-term", nil, &metav1.DeleteOptions{})
		require.NoError(t, err)
		require.False(t, deletedImmediately)
		require.Equal(t, 0, f.deleted)
	})

	t.Run("uid precondition mismatch returns conflict", func(t *testing.T) {
		f := &fakeDeleter{
			obj: &testWidget{
				ObjectMeta: metav1.ObjectMeta{Name: "w-uid", Namespace: "default", UID: "uid-actual", ResourceVersion: "5"},
			},
		}
		adapter := NewDelete(scheme, f)
		wrongUID := ktypes.UID("uid-wrong")
		_, deletedImmediately, err := adapter.Delete(ctx, "w-uid", nil, &metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{UID: &wrongUID},
		})
		require.True(t, apierrors.IsConflict(err))
		require.False(t, deletedImmediately)
		require.Equal(t, 0, f.deleted)
	})
}
