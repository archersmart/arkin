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
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apimachinery/pkg/watch"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage"
)

type inMemoryCompleteStrategy struct {
	scheme *runtime.Scheme
	stored types.Object
	rv     int
	gets   int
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
	m.gets++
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

type hookedCompleteStrategy struct {
	*inMemoryCompleteStrategy
	namespaceScoped      bool
	destroyed            bool
	prepareCreateCalled  bool
	prepareUpdateCalled  bool
	validateCalled       bool
	validateUpdateCalled bool
	validateNameCalled   bool
	validateDeleteCalled bool
	warnCreateCalled     bool
	warnUpdateCalled     bool
	convertToTableCalled bool
	getAttrCalled        bool
	getToListCalled      bool
}

func (h *hookedCompleteStrategy) NamespaceScoped() bool { return h.namespaceScoped }

func (h *hookedCompleteStrategy) Destroy() { h.destroyed = true }

func (h *hookedCompleteStrategy) PrepareForCreate(_ context.Context, obj runtime.Object) {
	h.prepareCreateCalled = true
	if w, ok := obj.(*testWidget); ok && w.Spec.Message == "" {
		w.Spec.Message = "prepared-default"
	}
}

func (h *hookedCompleteStrategy) Validate(_ context.Context, obj runtime.Object) field.ErrorList {
	h.validateCalled = true
	if w, ok := obj.(*testWidget); ok && w.Spec.Message == "forbidden" {
		return field.ErrorList{field.Invalid(field.NewPath("spec", "message"), w.Spec.Message, "forbidden")}
	}
	return nil
}

func (h *hookedCompleteStrategy) ValidateName(_ context.Context, obj runtime.Object) field.ErrorList {
	h.validateNameCalled = true
	if w, ok := obj.(*testWidget); ok && w.Name == "bad-custom-name" {
		return field.ErrorList{field.Invalid(field.NewPath("metadata", "name"), w.Name, "custom name rejected")}
	}
	return nil
}

func (h *hookedCompleteStrategy) WarningsOnCreate(_ context.Context, _ runtime.Object) []string {
	h.warnCreateCalled = true
	return []string{"create-warning"}
}

func (h *hookedCompleteStrategy) PrepareForUpdate(_ context.Context, obj, _ runtime.Object) {
	h.prepareUpdateCalled = true
	if w, ok := obj.(*testWidget); ok && w.Annotations == nil {
		w.Annotations = map[string]string{"prepared-update": "yes"}
	}
}

func (h *hookedCompleteStrategy) ValidateUpdate(_ context.Context, obj, _ runtime.Object) field.ErrorList {
	h.validateUpdateCalled = true
	if w, ok := obj.(*testWidget); ok && w.Spec.Message == "immutable-violation" {
		return field.ErrorList{field.Invalid(field.NewPath("spec", "message"), w.Spec.Message, "immutable")}
	}
	return nil
}

func (h *hookedCompleteStrategy) WarningsOnUpdate(_ context.Context, _, _ runtime.Object) []string {
	h.warnUpdateCalled = true
	return []string{"update-warning"}
}

func (h *hookedCompleteStrategy) ValidateDelete(_ context.Context, _ runtime.Object) *apierrors.StatusError {
	h.validateDeleteCalled = true
	return nil
}

func (h *hookedCompleteStrategy) ConvertToTable(_ context.Context, _ runtime.Object, _ runtime.Object) (*metav1.Table, error) {
	h.convertToTableCalled = true
	return &metav1.Table{
		ColumnDefinitions: []metav1.TableColumnDefinition{{Name: "CustomCol", Type: "string"}},
	}, nil
}

func (h *hookedCompleteStrategy) GetAttr(_ runtime.Object) (labels.Set, fields.Set, error) {
	h.getAttrCalled = true
	return labels.Set{"custom": "label"}, fields.Set{"custom": "field"}, nil
}

func (h *hookedCompleteStrategy) GetToList(_ context.Context, _, _ string) (types.ObjectList, error) {
	h.getToListCalled = true
	return &testWidgetList{}, nil
}

func TestWithStrictStatusIsolationPreservesOptionalInterfaces(t *testing.T) {
	scheme := newTestWidgetScheme()
	base := &hookedCompleteStrategy{
		inMemoryCompleteStrategy: &inMemoryCompleteStrategy{
			scheme: scheme,
			rv:     1,
			stored: &testWidget{
				ObjectMeta: metav1.ObjectMeta{Name: "w1", ResourceVersion: "1"},
				Spec:       testWidgetSpec{Message: "ok"},
			},
		},
		namespaceScoped: false, // cluster-scoped
	}

	wrapped := WithStrictStatusIsolation(base)

	// Compile-time / runtime assertions that optional interfaces remain active through wrapper.
	_, ok := wrapped.(Creater)
	require.True(t, ok)
	_, ok = wrapped.(Updater)
	require.True(t, ok)
	_, ok = wrapped.(Deleter)
	require.True(t, ok)
	_, ok = wrapped.(Watcher)
	require.True(t, ok)
	_, ok = wrapped.(Lister)
	require.True(t, ok)
	_, ok = wrapped.(Getter)
	require.True(t, ok)
	_, ok = wrapped.(Destroyer)
	require.True(t, ok)

	scoper, ok := wrapped.(types.NamespaceScoper)
	require.True(t, ok)
	require.False(t, scoper.NamespaceScoped(), "wrapped cluster-scoped strategy must remain cluster-scoped")

	// 1. CreateAdapter must invoke PrepareForCreator, NameValidator, Validator, WarningsOnCreator, and NamespaceScoper.
	createAdapter := NewCreate(scheme, wrapped)
	require.False(t, createAdapter.NamespaceScoped())

	createObj := &testWidget{ObjectMeta: metav1.ObjectMeta{Name: "w2"}}
	createAdapter.PrepareForCreate(context.Background(), createObj)
	require.True(t, base.prepareCreateCalled, "PrepareForCreator must be forwarded through WithStrictStatusIsolation")
	require.Equal(t, "prepared-default", createObj.Spec.Message)

	errs := createAdapter.Validate(context.Background(), &testWidget{
		ObjectMeta: metav1.ObjectMeta{Name: "bad-custom-name"},
		Spec:       testWidgetSpec{Message: "forbidden"},
	})
	require.True(t, base.validateNameCalled, "NameValidator must be forwarded")
	require.True(t, base.validateCalled, "Validator must be forwarded through WithStrictStatusIsolation")
	require.Len(t, errs, 2)

	warns := createAdapter.WarningsOnCreate(context.Background(), createObj)
	require.True(t, base.warnCreateCalled)
	require.Equal(t, []string{"create-warning"}, warns)

	// 2. UpdateAdapter must invoke PrepareForUpdater, ValidateUpdater, WarningsOnUpdater.
	updateAdapter := NewUpdate(scheme, wrapped)
	updObj := &testWidget{
		ObjectMeta: metav1.ObjectMeta{Name: "w1"},
		Spec:       testWidgetSpec{Message: "immutable-violation"},
	}
	updateAdapter.PrepareForUpdate(context.Background(), updObj, base.stored)
	require.True(t, base.prepareUpdateCalled, "PrepareForUpdater must be forwarded")
	require.Equal(t, "yes", updObj.Annotations["prepared-update"])

	updErrs := updateAdapter.ValidateUpdate(context.Background(), updObj, base.stored)
	require.True(t, base.validateUpdateCalled, "ValidateUpdater must be forwarded through WithStrictStatusIsolation")
	require.Len(t, updErrs, 1)

	updWarns := updateAdapter.WarningsOnUpdate(context.Background(), updObj, base.stored)
	require.True(t, base.warnUpdateCalled)
	require.Equal(t, []string{"update-warning"}, updWarns)

	// 3. TableAdapter and Status store must invoke custom TableConvertor.
	tableAdapter := NewTable(wrapped)
	tbl, err := tableAdapter.ConvertToTable(context.Background(), base.stored, nil)
	require.NoError(t, err)
	require.True(t, base.convertToTableCalled, "TableConvertor must be forwarded through WithStrictStatusIsolation")
	require.Equal(t, "CustomCol", tbl.ColumnDefinitions[0].Name)

	base.convertToTableCalled = false
	statusStore := NewStatus(scheme, wrapped)
	tbl2, err := statusStore.ConvertToTable(context.Background(), base.stored, nil)
	require.NoError(t, err)
	require.True(t, base.convertToTableCalled, "Status store must invoke wrapped TableConvertor")
	require.Equal(t, "CustomCol", tbl2.ColumnDefinitions[0].Name)

	// 4. ListAdapter / WatchAdapter must forward GetAttr and GetToLister.
	listAdapter := NewList(wrapped)
	pred := listAdapter.predicate(labels.Everything(), fields.Everything())
	lbls, flds, err := pred.GetAttrs(base.stored)
	require.NoError(t, err)
	require.True(t, base.getAttrCalled)
	require.Equal(t, "label", lbls["custom"])
	require.Equal(t, "field", flds["custom"])

	gtl, ok := wrapped.(GetToLister)
	require.True(t, ok)
	_, err = gtl.GetToList(context.Background(), "", "w1")
	require.NoError(t, err)
	require.True(t, base.getToListCalled)

	// 5. ValidateDeleter and Destroyer forwarding.
	vd, ok := wrapped.(ValidateDeleter)
	require.True(t, ok)
	require.Nil(t, vd.ValidateDelete(context.Background(), base.stored))
	require.True(t, base.validateDeleteCalled)

	wrapped.Destroy()
	require.True(t, base.destroyed)
}

func TestWithStrictStatusIsolationMinimalBasePreservesDefaults(t *testing.T) {
	scheme := newTestWidgetScheme()
	minimal := &inMemoryCompleteStrategy{
		scheme: scheme,
		rv:     1,
		stored: &testWidget{
			ObjectMeta: metav1.ObjectMeta{Name: "w1", Namespace: "default", ResourceVersion: "1"},
		},
	}

	wrapped := WithStrictStatusIsolation(minimal)

	// Default DNS subdomain NameValidator must stay active when base does not implement NameValidator.
	createAdapter := NewCreate(scheme, wrapped)
	errs := createAdapter.Validate(context.Background(), &testWidget{
		ObjectMeta: metav1.ObjectMeta{Name: "INVALID_NAME!", Namespace: "default"},
	})
	require.NotEmpty(t, errs, "default DNS subdomain name validation must stay active for minimal strategies")

	// Default TableConvertor must stay active when base does not implement rest.TableConvertor.
	tc, ok := wrapped.(rest.TableConvertor)
	require.True(t, ok)
	tbl, err := tc.ConvertToTable(context.Background(), minimal.stored, nil)
	require.NoError(t, err)
	require.NotNil(t, tbl)

	// Minimal base does NOT implement GetToLister, so wrapper must NOT claim GetToLister.
	_, isGTL := wrapped.(GetToLister)
	require.False(t, isGTL)

	// NewStrictStatusUpdater on hooked base also preserves TableConvertor and ValidateUpdater.
	hooked := &hookedCompleteStrategy{
		inMemoryCompleteStrategy: minimal,
		namespaceScoped:          true,
	}
	statusUpdater := NewStrictStatusUpdater(hooked)
	statusStore := NewStatus(scheme, statusUpdater)
	tblCustom, err := statusStore.ConvertToTable(context.Background(), minimal.stored, nil)
	require.NoError(t, err)
	require.True(t, hooked.convertToTableCalled)
	require.Equal(t, "CustomCol", tblCustom.ColumnDefinitions[0].Name)
}

func TestStatusStoreStrictIsolationAvoidsRedundantGet(t *testing.T) {
	scheme := newTestWidgetScheme()
	base := &inMemoryCompleteStrategy{
		scheme: scheme,
		rv:     1,
		stored: &testWidget{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "w1",
				Namespace:       "default",
				ResourceVersion: "1",
				Labels:          map[string]string{"env": "prod"},
			},
			Spec:   testWidgetSpec{Message: "original"},
			Status: testWidgetStatus{Phase: "Pending"},
		},
	}

	strict := WithStrictStatusIsolation(base)
	statusStore := NewStatus(scheme, strict)

	objInfo := rest.DefaultUpdatedObjectInfo(&testWidget{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "w1",
			Namespace:       "default",
			ResourceVersion: "1",
			Labels:          map[string]string{"env": "clobbered"},
		},
		Spec:   testWidgetSpec{Message: "clobbered"},
		Status: testWidgetStatus{Phase: "Ready"},
	})

	reqCtx := genericapirequest.WithNamespace(context.Background(), "default")
	out, created, err := statusStore.Update(reqCtx, "w1", objInfo, nil, nil, false, &metav1.UpdateOptions{})
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, 1, base.gets, "UpdateAdapter native strict /status merge must reuse existing object without a redundant Get")

	got := out.(*testWidget)
	require.Equal(t, "Ready", got.Status.Phase)
	require.Equal(t, "original", got.Spec.Message)
	require.Equal(t, map[string]string{"env": "prod"}, got.Labels)

	// An UpdatedObjectInfo that mutates oldObj in place must NOT corrupt preserved Spec/metadata.
	mutatingInfo := rest.DefaultUpdatedObjectInfo(nil, func(_ context.Context, _, oldObj runtime.Object) (runtime.Object, error) {
		w := oldObj.(*testWidget)
		w.Spec.Message = "mutated-in-place"
		w.Labels["env"] = "corrupted"
		w.Status.Phase = "MutatedStatus"
		return w, nil
	})
	out2, _, err := statusStore.Update(reqCtx, "w1", mutatingInfo, nil, nil, false, &metav1.UpdateOptions{})
	require.NoError(t, err)
	got2 := out2.(*testWidget)
	require.Equal(t, "MutatedStatus", got2.Status.Phase)
	require.Equal(t, "original", got2.Spec.Message, "in-place mutation of oldObj must not leak into persisted Spec")
	require.Equal(t, map[string]string{"env": "prod"}, got2.Labels, "in-place mutation of oldObj must not leak into persisted Labels")
}
