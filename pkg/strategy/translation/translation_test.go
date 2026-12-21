package translation

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	kotel "github.com/archersmart/arkin/pkg/otel"
	"github.com/archersmart/arkin/pkg/strategy"
	"github.com/archersmart/arkin/pkg/types"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
)

type pubObj struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
}

func (p *pubObj) DeepCopyObject() runtime.Object {
	cp := *p
	p.ObjectMeta.DeepCopyInto(&cp.ObjectMeta)
	return &cp
}

type pubObjList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []pubObj `json:"items"`
}

func (l *pubObjList) DeepCopyObject() runtime.Object {
	cp := *l
	return &cp
}

type fakeBaseStrategy struct {
	scheme  *runtime.Scheme
	watchCh chan watch.Event
}

func (f *fakeBaseStrategy) Create(_ context.Context, obj types.Object) (types.Object, error) {
	return obj, nil
}
func (f *fakeBaseStrategy) New() types.Object { return &pubObj{} }
func (f *fakeBaseStrategy) Get(_ context.Context, ns, name string) (types.Object, error) {
	return &pubObj{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: "u1"}}, nil
}
func (f *fakeBaseStrategy) List(_ context.Context, _ string, _ storage.ListOptions) (types.ObjectList, error) {
	return &pubObjList{}, nil
}
func (f *fakeBaseStrategy) NewList() types.ObjectList { return &pubObjList{} }
func (f *fakeBaseStrategy) Update(_ context.Context, obj types.Object) (types.Object, error) {
	return obj, nil
}
func (f *fakeBaseStrategy) UpdateStatus(_ context.Context, obj types.Object) (types.Object, error) {
	return obj, nil
}
func (f *fakeBaseStrategy) Delete(_ context.Context, obj types.Object) (types.Object, error) {
	return obj, nil
}
func (f *fakeBaseStrategy) Watch(_ context.Context, _ string, _ storage.ListOptions) (<-chan watch.Event, error) {
	return f.watchCh, nil
}
func (f *fakeBaseStrategy) Destroy()                {}
func (f *fakeBaseStrategy) Scheme() *runtime.Scheme { return f.scheme }

var _ strategy.CompleteStrategy = (*fakeBaseStrategy)(nil)

type stubTranslator struct {
	newPublicCalls atomic.Int64
	emptyToPublic  bool
}

func (s *stubTranslator) FromPublicName(_ context.Context, ns, name string) (string, string, error) {
	return ns, name, nil
}
func (s *stubTranslator) ListOpts(_ context.Context, ns string, opts storage.ListOptions) (string, storage.ListOptions, error) {
	return ns, opts, nil
}
func (s *stubTranslator) ToPublic(_ context.Context, objs ...runtime.Object) ([]types.Object, error) {
	if s.emptyToPublic {
		return nil, nil
	}
	out := make([]types.Object, 0, len(objs))
	for _, o := range objs {
		out = append(out, o.DeepCopyObject().(types.Object))
	}
	return out, nil
}
func (s *stubTranslator) FromPublic(_ context.Context, obj runtime.Object) (types.Object, error) {
	return obj.DeepCopyObject().(types.Object), nil
}
func (s *stubTranslator) NewPublic() types.Object {
	s.newPublicCalls.Add(1)
	return &pubObj{}
}
func (s *stubTranslator) NewPublicList() types.ObjectList {
	return &pubObjList{}
}

func newTranslationTestScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	gv := schema.GroupVersion{Group: "trans.arkin.io", Version: "v1"}
	s.AddKnownTypes(gv, &pubObj{}, &pubObjList{})
	metav1.AddToGroupVersion(s, gv)
	return s
}

func TestTranslationUpdateStatusHandlesEmptyToPublic(t *testing.T) {
	scheme := newTranslationTestScheme()
	base := &fakeBaseStrategy{scheme: scheme}
	tr := &stubTranslator{emptyToPublic: true}
	ts := NewTranslationStrategy(tr, base)

	out, err := ts.UpdateStatus(context.Background(), &pubObj{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "missing"},
	})
	require.Nil(t, out)
	require.True(t, apierrors.IsNotFound(err), "expected NotFound error instead of panic, got: %v", err)
}

func TestTranslationGetSkipsNewPublicWhenTracingDisabled(t *testing.T) {
	kotel.SetLevel(kotel.LevelOff)
	scheme := newTranslationTestScheme()
	base := &fakeBaseStrategy{scheme: scheme}
	tr := &stubTranslator{}
	ts := NewTranslationStrategy(tr, base)

	before := tr.newPublicCalls.Load()
	obj, err := ts.Get(context.Background(), "default", "item-1")
	require.NoError(t, err)
	require.Equal(t, "item-1", obj.GetName())
	require.Equal(t, before, tr.newPublicCalls.Load(), "Get must not call NewPublic() when tracing is disabled")
}

func TestTranslationWatchExitsPromptlyOnContextCancel(t *testing.T) {
	scheme := newTranslationTestScheme()
	upstream := make(chan watch.Event, 4)
	base := &fakeBaseStrategy{scheme: scheme, watchCh: upstream}
	tr := &stubTranslator{}
	ts := NewTranslationStrategy(tr, base)

	ctx, cancel := context.WithCancel(context.Background())
	outCh, err := ts.Watch(ctx, "default", storage.ListOptions{
		Predicate: storage.SelectionPredicate{
			Label:    labels.Everything(),
			Field:    fields.Everything(),
			GetAttrs: storage.DefaultNamespaceScopedAttr,
		},
	})
	require.NoError(t, err)

	// Push an event while nobody is reading outCh, so the forwarding goroutine
	// blocks trying to send to outCh.
	upstream <- watch.Event{
		Type:   watch.Added,
		Object: &pubObj{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "blocked-ev"}},
	}

	// Give the goroutine a moment to reach the blocked send, then cancel ctx.
	time.Sleep(20 * time.Millisecond)
	cancel()

	// outCh must close promptly even though upstream is still open and nobody consumed the blocked event.
	select {
	case _, ok := <-outCh:
		if ok {
			// If the event happened to be received first, channel must still close right after.
			select {
			case _, stillOpen := <-outCh:
				require.False(t, stillOpen)
			case <-time.After(time.Second):
				t.Fatal("translation watch goroutine did not exit after context cancellation")
			}
		}
	case <-time.After(time.Second):
		t.Fatal("translation watch goroutine deadlocked on send after context cancellation")
	}
}
