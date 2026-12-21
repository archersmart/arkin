package db

import (
	"context"
	goruntime "runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/archersmart/arkin/pkg/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
	kclient "sigs.k8s.io/controller-runtime/pkg/client"
)

var ctx = context.Background()

var testGVK = schema.GroupVersionKind{
	Group:   "testgroup",
	Version: "testversion",
	Kind:    "TestKind",
}

type TestKind struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              struct {
		NewValue   string `json:"newValue,omitempty"`
		OtherValue string `json:"otherValue,omitempty"`
	} `json:"spec,omitempty"`
	Value string `json:"value,omitempty"`
}

func (t *TestKind) DeepCopyObject() runtime.Object {
	return &TestKind{
		TypeMeta:   t.TypeMeta,
		ObjectMeta: *t.ObjectMeta.DeepCopy(),
		Spec:       t.Spec,
		Value:      t.Value,
	}
}

func (t *TestKind) FieldNames() []string {
	return []string{"spec.newValue", "spec.otherValue"}
}

func (t *TestKind) Get(k string) string {
	if t != nil {
		switch k {
		case "spec.newValue":
			return t.Spec.NewValue
		case "spec.otherValue":
			return t.Spec.OtherValue
		}
	}
	return ""
}

func (t *TestKind) Has(k string) bool {
	return t.Get(k) != ""
}

func (*TestKind) IndexFields() []string {
	return []string{"spec.newValue", "spec.otherValue"}
}

func (*TestKind) NamespaceScoped() bool {
	return true
}

// TestKindList contains a list of TestKind
type TestKindList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []TestKind `json:"items"`
}

func (t *TestKindList) DeepCopyObject() runtime.Object {
	// This is obviously wrong, but it's just a test
	return &TestKindList{}
}

func newStrategy(t *testing.T) *Strategy {
	t.Helper()
	return newStrategyWithListener(t, "strategytest", nil)
}

func newStrategyWithListener(t *testing.T, tableName string, listener *Listener) *Strategy {
	t.Helper()

	schema := runtime.NewScheme()
	schema.AddKnownTypes(testGVK.GroupVersion(), &TestKind{}, &TestKindList{})

	db := newDatabase(t)
	_, err := db.sqlDB.Exec("DROP TABLE IF EXISTS " + tableName)
	require.NoError(t, err)
	_, err = db.sqlDB.Exec("DELETE FROM compaction WHERE name = $1", tableName)
	require.NoError(t, err)
	s, err := New(ctx, db.sqlDB, testGVK, schema, tableName, testIsPostgres(), listener)
	require.NoError(t, err)
	t.Cleanup(s.Destroy)

	for i := range 3 {
		suffix := strconv.Itoa(i + 1)
		_, err = s.Create(context.Background(), &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "testname" + suffix,
				Namespace: "testnamespace" + suffix,
				UID:       ktypes.UID("testuid" + suffix),
				Labels: map[string]string{
					"test": suffix,
				},
			},
			Value: "testvalue" + suffix,
			Spec: struct {
				NewValue   string `json:"newValue,omitempty"`
				OtherValue string `json:"otherValue,omitempty"`
			}{
				NewValue:   "newvalue" + suffix,
				OtherValue: "othervalue" + suffix,
			},
		})
		require.NoError(t, err)
	}

	return s
}

func TestStrategyListDefault(t *testing.T) {
	s := newStrategy(t)
	result, err := s.List(context.Background(), "", storage.ListOptions{})
	require.NoError(t, err)

	list := result.(*TestKindList)

	require.Len(t, list.Items, 3)

	assert.Equal(t, "testname1", list.Items[0].Name)
	assert.Equal(t, "1", list.Items[0].ResourceVersion)
	assert.Equal(t, "testname2", list.Items[1].Name)
	assert.Equal(t, "2", list.Items[1].ResourceVersion)
	assert.Equal(t, "testname3", list.Items[2].Name)
	assert.Equal(t, "3", list.Items[2].ResourceVersion)
}

func TestStrategyListFieldSelector(t *testing.T) {
	s := newStrategy(t)
	result, err := s.List(context.Background(), "", storage.ListOptions{
		Predicate: storage.SelectionPredicate{
			Field: fields.SelectorFromSet(map[string]string{
				"spec.newValue": "newvalue2",
			}),
			GetAttrs: types.DefaultGetAttr(new(TestKind)),
		},
	})
	require.NoError(t, err)

	list := result.(*TestKindList)

	require.Len(t, list.Items, 1)

	assert.Equal(t, "testname2", list.Items[0].Name)
	assert.Equal(t, "newvalue2", list.Items[0].Spec.NewValue)
	assert.Equal(t, "othervalue2", list.Items[0].Spec.OtherValue)

	result, err = s.List(context.Background(), "", storage.ListOptions{
		Predicate: storage.SelectionPredicate{
			Field: fields.SelectorFromSet(map[string]string{
				"spec.newValue":   "newvalue2",
				"spec.otherValue": "othervalue2",
			}),
			GetAttrs: types.DefaultGetAttr(new(TestKind)),
		},
	})
	require.NoError(t, err)

	list = result.(*TestKindList)

	require.Len(t, list.Items, 1)

	assert.Equal(t, "testname2", list.Items[0].Name)
	assert.Equal(t, "newvalue2", list.Items[0].Spec.NewValue)
	assert.Equal(t, "othervalue2", list.Items[0].Spec.OtherValue)

	result, err = s.List(context.Background(), "", storage.ListOptions{
		Predicate: storage.SelectionPredicate{
			Field: fields.SelectorFromSet(map[string]string{
				"spec.newValue":   "newvalue1",
				"spec.otherValue": "othervalue2",
			}),
			GetAttrs: types.DefaultGetAttr(new(TestKind)),
		},
	})
	require.NoError(t, err)

	list = result.(*TestKindList)

	require.Len(t, list.Items, 0)
}

func TestStrategyListFieldSelectorOperators(t *testing.T) {
	s := newStrategy(t)

	sel, err := fields.ParseSelector("spec.newValue!=newvalue2")
	require.NoError(t, err)
	result, err := s.List(context.Background(), "", storage.ListOptions{
		Predicate: storage.SelectionPredicate{
			Field:    sel,
			GetAttrs: types.DefaultGetAttr(new(TestKind)),
		},
	})
	require.NoError(t, err)
	list := result.(*TestKindList)
	require.Len(t, list.Items, 2)
	assert.Equal(t, "testname1", list.Items[0].Name)
	assert.Equal(t, "testname3", list.Items[1].Name)

	sel, err = fields.ParseSelector("spec.newValue==newvalue2")
	require.NoError(t, err)
	result, err = s.List(context.Background(), "", storage.ListOptions{
		Predicate: storage.SelectionPredicate{
			Field:    sel,
			GetAttrs: types.DefaultGetAttr(new(TestKind)),
		},
	})
	require.NoError(t, err)
	list = result.(*TestKindList)
	require.Len(t, list.Items, 1)
	assert.Equal(t, "testname2", list.Items[0].Name)

	sel, err = fields.ParseSelector("metadata.name!=testname2")
	require.NoError(t, err)
	result, err = s.List(context.Background(), "", storage.ListOptions{
		Predicate: storage.SelectionPredicate{
			Field:    sel,
			GetAttrs: types.DefaultGetAttr(new(TestKind)),
		},
	})
	require.NoError(t, err)
	list = result.(*TestKindList)
	require.Len(t, list.Items, 2)
	assert.Equal(t, "testname1", list.Items[0].Name)
	assert.Equal(t, "testname3", list.Items[1].Name)

	sel, err = fields.ParseSelector("metadata.name==testname2")
	require.NoError(t, err)
	result, err = s.List(context.Background(), "", storage.ListOptions{
		Predicate: storage.SelectionPredicate{
			Field:    sel,
			GetAttrs: types.DefaultGetAttr(new(TestKind)),
		},
	})
	require.NoError(t, err)
	list = result.(*TestKindList)
	require.Len(t, list.Items, 1)
	assert.Equal(t, "testname2", list.Items[0].Name)
}

func TestStrategyListRV(t *testing.T) {
	s := newStrategy(t)
	result, err := s.List(context.Background(), "", storage.ListOptions{
		ResourceVersion: "2",
	})
	require.NoError(t, err)

	list := result.(*TestKindList)

	require.Len(t, list.Items, 2)

	assert.Equal(t, "testname1", list.Items[0].Name)
	assert.Equal(t, "1", list.Items[0].ResourceVersion)
	assert.Equal(t, "testname2", list.Items[1].Name)
	assert.Equal(t, "2", list.Items[1].ResourceVersion)
}

func TestStrategyListFilterNeedTwoChunks(t *testing.T) {
	s := newStrategy(t)
	result, err := s.List(context.Background(), "", storage.ListOptions{
		Predicate: storage.SelectionPredicate{
			Limit: 1,
			Label: labels.SelectorFromSet(map[string]string{
				"test": "3",
			}),
		},
	})
	require.NoError(t, err)

	list := result.(*TestKindList)

	require.Len(t, list.Items, 1)

	assert.Equal(t, "3", list.ResourceVersion)
	assert.Equal(t, "", list.Continue)
	assert.Equal(t, "testname3", list.Items[0].Name)
}

func TestStrategyDeleteNeedRevision(t *testing.T) {
	s := newStrategy(t)
	_, err := s.Delete(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{
			Name: "testname1",
		},
	})
	assert.True(t, apierrors.IsConflict(err))
}

func TestStrategyDelete(t *testing.T) {
	s := newStrategy(t)
	result, err := s.Get(ctx, "", "testname3")
	require.NoError(t, err)
	assert.Equal(t, "3", result.GetResourceVersion())
	assert.Equal(t, "testname3", result.GetName())

	result, err = s.Delete(context.Background(), result)
	require.NoError(t, err)
	assert.Equal(t, "4", result.GetResourceVersion())
}

func TestWatchNoRv(t *testing.T) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	s := newStrategy(t)
	w, err := s.Watch(ctx, "", storage.ListOptions{})
	require.NoError(t, err)

	event := <-w
	assert.Equal(t, watch.Added, event.Type)
	assert.Equal(t, "1", event.Object.(kclient.Object).GetResourceVersion())
	assert.Equal(t, "testname1", event.Object.(kclient.Object).GetName())

	event = <-w
	assert.Equal(t, watch.Added, event.Type)
	assert.Equal(t, "2", event.Object.(kclient.Object).GetResourceVersion())
	assert.Equal(t, "testname2", event.Object.(kclient.Object).GetName())

	event = <-w
	assert.Equal(t, watch.Added, event.Type)
	assert.Equal(t, "3", event.Object.(kclient.Object).GetResourceVersion())
	assert.Equal(t, "testname3", event.Object.(kclient.Object).GetName())
}

func TestWatchRv(t *testing.T) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	s := newStrategy(t)
	w, err := s.Watch(ctx, "", storage.ListOptions{
		ResourceVersion: "2",
	})
	require.NoError(t, err)

	event := <-w
	assert.Equal(t, watch.Added, event.Type)
	assert.Equal(t, "3", event.Object.(kclient.Object).GetResourceVersion())
	assert.Equal(t, "testname3", event.Object.(kclient.Object).GetName())
}

func TestWatchChanges(t *testing.T) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	s := newStrategy(t)
	w, err := s.Watch(ctx, "", storage.ListOptions{
		ResourceVersion: "2",
	})
	require.NoError(t, err)

	event := <-w
	assert.Equal(t, watch.Added, event.Type)
	assert.Equal(t, "3", event.Object.(kclient.Object).GetResourceVersion())
	assert.Equal(t, "testname3", event.Object.(kclient.Object).GetName())

	test1, err := s.Get(ctx, "", "testname1")
	require.NoError(t, err)

	test2, err := s.Get(ctx, "", "testname2")
	require.NoError(t, err)

	_, err = s.Delete(ctx, test1)
	require.NoError(t, err)

	test2.(*TestKind).Value = "newvalue"
	_, err = s.Update(ctx, test2)
	require.NoError(t, err)

	event = <-w
	assert.Equal(t, watch.Deleted, event.Type)
	assert.Equal(t, "4", event.Object.(kclient.Object).GetResourceVersion())
	assert.Equal(t, "testname1", event.Object.(kclient.Object).GetName())

	event = <-w
	assert.Equal(t, watch.Modified, event.Type)
	assert.Equal(t, "5", event.Object.(kclient.Object).GetResourceVersion())
	assert.Equal(t, "testname2", event.Object.(kclient.Object).GetName())
}

func TestInitialCompactionDelay(t *testing.T) {
	for range 1000 {
		delay := initialCompactionDelay()
		assert.GreaterOrEqual(t, delay, compactionInterval/2)
		assert.Less(t, delay, compactionInterval+compactionInterval/2)
	}
}

func TestContinue(t *testing.T) {
	s := newStrategy(t)
	_, err := s.Delete(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "testname1",
			UID:             "testuid1",
			ResourceVersion: "1",
		},
	})
	require.NoError(t, err)

	_, err = s.Delete(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "testname2",
			UID:             "testuid2",
			ResourceVersion: "2",
		},
	})
	require.NoError(t, err)

	_, err = s.Delete(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "testname3",
			UID:             "testuid3",
			ResourceVersion: "3",
		},
	})
	require.NoError(t, err)

	res, err := s.List(context.Background(), "", storage.ListOptions{
		Predicate: storage.SelectionPredicate{
			Limit: 1,
		},
		ResourceVersion: "3",
	})
	require.NoError(t, err)

	list := res.(*TestKindList)
	require.Len(t, list.Items, 1)
	assert.Equal(t, "1", list.Items[0].ResourceVersion)
	assert.Equal(t, "testname1", list.Items[0].Name)
	assert.Equal(t, "3", list.ResourceVersion)
	assert.Equal(t, "3:1", list.Continue)

	res, err = s.List(context.Background(), "", storage.ListOptions{
		Predicate: storage.SelectionPredicate{
			Limit:    2,
			Continue: list.Continue,
		},
	})
	require.NoError(t, err)

	list = res.(*TestKindList)
	require.Len(t, list.Items, 2)
	assert.Equal(t, "2", list.Items[0].ResourceVersion)
	assert.Equal(t, "testname2", list.Items[0].Name)
	assert.Equal(t, "3", list.ResourceVersion)
	assert.Equal(t, "3", list.Items[1].ResourceVersion)
	assert.Equal(t, "testname3", list.Items[1].Name)
	assert.Equal(t, "", list.Continue)

}

func TestStrategyUpdateNoOpDedup(t *testing.T) {
	s := newStrategy(t)

	obj, err := s.Get(ctx, "testnamespace1", "testname1")
	require.NoError(t, err)
	assert.Equal(t, "1", obj.GetResourceVersion())
	assert.Equal(t, int64(1), obj.GetGeneration())

	// No-op Update must NOT write a new revision or bump Generation.
	unchanged, err := s.Update(ctx, obj)
	require.NoError(t, err)
	assert.Equal(t, "1", unchanged.GetResourceVersion())
	assert.Equal(t, int64(1), unchanged.GetGeneration())

	var count int64
	require.NoError(t, s.engine.db.sqlDB.QueryRow("SELECT count(*) FROM strategytest").Scan(&count))
	assert.Equal(t, int64(3), count, "no-op Update must not insert a new row")

	// Real Update must bump Generation and write a new revision.
	modified := unchanged.DeepCopyObject().(*TestKind)
	modified.Value = "updated-value"
	updated, err := s.Update(ctx, modified)
	require.NoError(t, err)
	assert.Equal(t, "4", updated.GetResourceVersion())
	assert.Equal(t, int64(2), updated.GetGeneration())

	// Second no-op Update after real Update must again dedup cleanly.
	unchanged2, err := s.Update(ctx, updated)
	require.NoError(t, err)
	assert.Equal(t, "4", unchanged2.GetResourceVersion())
	assert.Equal(t, int64(2), unchanged2.GetGeneration())

	if !testIsPostgres() {
		var valType string
		require.NoError(t, s.engine.db.sqlDB.QueryRow("SELECT typeof(value) FROM strategytest WHERE id = 4").Scan(&valType))
		assert.Equal(t, "text", valType, "stored value column must preserve SQLite TEXT storage class")
	}
}

func TestWatchAllowWatchBookmarksEmitsTypedBookmarkEvents(t *testing.T) {
	prevInterval := watchBookmarkInterval
	watchBookmarkInterval = 25 * time.Millisecond
	t.Cleanup(func() { watchBookmarkInterval = prevInterval })

	watchCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s := newStrategy(t)
	w, err := s.Watch(watchCtx, "", storage.ListOptions{
		ResourceVersion: "3",
		ProgressNotify:  false,
		Predicate: storage.SelectionPredicate{
			AllowWatchBookmarks: true,
		},
	})
	require.NoError(t, err)

	select {
	case ev, ok := <-w:
		require.True(t, ok, "watch channel closed unexpectedly")
		assert.Equal(t, watch.Bookmark, ev.Type)
		require.NotNil(t, ev.Object, "bookmark event object must be non-nil")
		bm, ok := ev.Object.(*TestKind)
		require.True(t, ok, "bookmark event object must be typed *TestKind, got %T", ev.Object)
		assert.Equal(t, "3", bm.ResourceVersion)
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for bookmark event when AllowWatchBookmarks=true")
	}
}

func countCompactionGoroutines() int {
	buf := make([]byte, 1<<20)
	n := goruntime.Stack(buf, true)
	return strings.Count(string(buf[:n]), "newDBStrategy.func1")
}

func TestNewStrategyCancelsCompactionOnContextDone(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite-specific standalone New() context cancellation test")
	}

	sqlDB, _ := newSQLDB(t)
	scheme := newMultiKindTestScheme()

	before := countCompactionGoroutines()

	stratCtx, cancel := context.WithCancel(context.Background())
	s, err := New(stratCtx, sqlDB, testGVK, scheme, "ctx_cancel_test", false, nil)
	require.NoError(t, err)
	t.Cleanup(s.Destroy)

	require.Eventually(t, func() bool {
		return countCompactionGoroutines() > before
	}, time.Second, 10*time.Millisecond, "expected New() compaction goroutine to be running")

	// Cancelling the context passed to New() must terminate the background
	// compaction goroutine even before Destroy() is called.
	cancel()

	require.Eventually(t, func() bool {
		return countCompactionGoroutines() <= before
	}, time.Second, 10*time.Millisecond, "cancelling New() ctx must stop its compaction goroutine")
}

func TestWatchAlreadyCancelledContextExitsCleanly(t *testing.T) {
	s := newStrategy(t)
	rec := NewAtomicMetrics()
	s.engine.metrics = rec

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	ch := make(chan watch.Event, watchChanBufferSize)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.engine.streamWatch(cancelledCtx, "", storage.ListOptions{}, 0, func(func(record, error) bool) {}, ch)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("streamWatch did not exit promptly on already-cancelled context")
	}

	var events []watch.Event
	for ev := range ch {
		events = append(events, ev)
	}
	assert.Empty(t, events, "already-cancelled watch must not emit spurious events or errors")
	assert.Equal(t, int64(0), rec.Snapshot().WatchDBFallbacks, "already-cancelled watch must not trigger DB fallback")
}
