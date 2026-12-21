package db

import (
	"context"
	"iter"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/archersmart/arkin/pkg/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
)

func testWatchHubOpts() storage.ListOptions {
	return storage.ListOptions{
		Predicate: storage.SelectionPredicate{
			Label: labels.Everything(),
			Field: fields.Everything(),
			GetAttrs: func(obj runtime.Object) (labels.Set, fields.Set, error) {
				return nil, nil, nil
			},
		},
	}
}

func TestWatchHubInProcessFanoutAndInjectedBookmark(t *testing.T) {
	var fanoutCount atomic.Int64
	hub := newWatchHub(watchHubConfig{
		capacity: 16,
		newObj:   func() types.Object { return &TestKind{} },
		onFanout: func(n int64) { fanoutCount.Add(n) },
		// Injected per-hub bookmark interval: zero global variable mutation.
		bookmarkInterval: func() time.Duration { return 20 * time.Millisecond },
	})
	t.Cleanup(hub.Close)

	opts := testWatchHubOpts()
	opts.Predicate.AllowWatchBookmarks = true

	watchCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := hub.Subscribe(watchCtx, "ns-a", opts, 1, nil)

	// Publish matching and non-matching namespace events.
	hub.Publish(2, "ns-b", "ignored", watch.Event{
		Type:   watch.Added,
		Object: &TestKind{ObjectMeta: metav1.ObjectMeta{Namespace: "ns-b", Name: "ignored", ResourceVersion: "2"}},
	})
	hub.Publish(3, "ns-a", "kept", watch.Event{
		Type:   watch.Added,
		Object: &TestKind{ObjectMeta: metav1.ObjectMeta{Namespace: "ns-a", Name: "kept", ResourceVersion: "3"}},
	})

	// Expect matching event followed by injected bookmark at rev 3.
	var gotEvent, gotBookmark bool
	deadline := time.After(time.Second)
	for !gotEvent || !gotBookmark {
		select {
		case ev, ok := <-ch:
			require.True(t, ok)
			switch ev.Type {
			case watch.Added:
				assert.Equal(t, "kept", ev.Object.(*TestKind).Name)
				gotEvent = true
			case watch.Bookmark:
				assert.Equal(t, "3", ev.Object.(*TestKind).ResourceVersion)
				gotBookmark = true
			}
		case <-deadline:
			t.Fatalf("timed out waiting for fanout (%v) and bookmark (%v)", gotEvent, gotBookmark)
		}
	}
	assert.Equal(t, int64(1), fanoutCount.Load())
}

func TestWatchHubResetWatermarkForcesFallbackAndPeerSync(t *testing.T) {
	var (
		fallbacks atomic.Int64
		peerLoads atomic.Int64
		peerDirty atomic.Int64
		peerInval atomic.Int64
	)

	hub := newWatchHub(watchHubConfig{
		capacity: 2,
		newObj:   func() types.Object { return &TestKind{} },
		decodeRecord: func(r record) (watch.Event, error) {
			return watch.Event{
				Type: watch.Modified,
				Object: &TestKind{
					ObjectMeta: metav1.ObjectMeta{
						Namespace:       r.namespace,
						Name:            r.name,
						ResourceVersion: strconv.FormatInt(r.id, 10),
					},
				},
			}, nil
		},
		loadAfter: func(_ context.Context, since int64) (tableMeta, []record, error) {
			peerLoads.Add(1)
			return tableMeta{ListID: since + 1}, []record{
				{id: since + 1, namespace: "default", name: "peer-obj"},
			}, nil
		},
		newFallbackLister: func(_ context.Context, _ string, _ storage.ListOptions) (string, iter.Seq2[record, error], error) {
			fallbacks.Add(1)
			return "50", func(yield func(record, error) bool) {
				yield(record{id: 50, namespace: "default", name: "recovered"}, nil)
			}, nil
		},
		onPeerSyncInvalidate: func() { peerInval.Add(1) },
		onPeerSyncApplied:    func() { peerDirty.Add(1) },
		onDBFallback:         func() {},
		pollDelay:            func() time.Duration { return 15 * time.Millisecond },
	})
	t.Cleanup(hub.Close)

	watchCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := hub.Subscribe(watchCtx, "default", testWatchHubOpts(), 10, nil)

	// Poll wakeup triggers single-flight syncFromDB -> delivers peer-obj at rev 11.
	select {
	case ev := <-ch:
		assert.Equal(t, watch.Modified, ev.Type)
		assert.Equal(t, "peer-obj", ev.Object.(*TestKind).Name)
		assert.Equal(t, "11", ev.Object.(*TestKind).ResourceVersion)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for poll-triggered peer sync event")
	}
	assert.GreaterOrEqual(t, peerLoads.Load(), int64(1))
	assert.GreaterOrEqual(t, peerDirty.Load(), int64(1))
	assert.GreaterOrEqual(t, peerInval.Load(), int64(1))

	// ResetWatermark(50) wakes subscriber and forces fallback lister.
	hub.ResetWatermark(50)
	select {
	case ev := <-ch:
		assert.Equal(t, watch.Modified, ev.Type)
		assert.Equal(t, "recovered", ev.Object.(*TestKind).Name)
		assert.Equal(t, "50", ev.Object.(*TestKind).ResourceVersion)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for fallback event after ResetWatermark")
	}
	assert.Equal(t, int64(1), fallbacks.Load())
}

func TestWatchHubSlowConsumerRingOverflowTriggersDBFallback(t *testing.T) {
	var fallbacks atomic.Int64
	gate := make(chan struct{})

	hub := newWatchHub(watchHubConfig{
		capacity: 2,
		newObj:   func() types.Object { return &TestKind{} },
		decodeRecord: func(r record) (watch.Event, error) {
			return watch.Event{
				Type: watch.Added,
				Object: &TestKind{
					ObjectMeta: metav1.ObjectMeta{
						Namespace:       r.namespace,
						Name:            r.name,
						ResourceVersion: strconv.FormatInt(r.id, 10),
					},
				},
			}, nil
		},
		newFallbackLister: func(_ context.Context, _ string, opts storage.ListOptions) (string, iter.Seq2[record, error], error) {
			fallbacks.Add(1)
			after, err := strconv.ParseInt(opts.ResourceVersion, 10, 64)
			if err != nil {
				return "", nil, err
			}
			return "6", func(yield func(record, error) bool) {
				for rev := after + 1; rev <= 6; rev++ {
					if !yield(record{id: rev, namespace: "default", name: "item-" + strconv.FormatInt(rev, 10)}, nil) {
						return
					}
				}
			}, nil
		},
		onDBFallback: func() {},
	})
	t.Cleanup(hub.Close)

	watchCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Initial lister pauses until we overflow the capacity-2 ring buffer via Publish.
	ch := hub.Subscribe(watchCtx, "default", testWatchHubOpts(), 1, func(yield func(record, error) bool) {
		<-gate
	})

	for rev := int64(2); rev <= 6; rev++ {
		hub.Publish(rev, "default", "item-"+strconv.FormatInt(rev, 10), watch.Event{
			Type: watch.Added,
			Object: &TestKind{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:       "default",
					Name:            "item-" + strconv.FormatInt(rev, 10),
					ResourceVersion: strconv.FormatInt(rev, 10),
				},
			},
		})
	}
	close(gate)

	var seen []string
	for len(seen) < 5 {
		select {
		case ev, ok := <-ch:
			require.True(t, ok)
			seen = append(seen, ev.Object.(*TestKind).Name)
		case <-time.After(time.Second):
			t.Fatalf("timed out recovering slow consumer via DB fallback; got %v", seen)
		}
	}
	assert.Equal(t, []string{"item-2", "item-3", "item-4", "item-5", "item-6"}, seen)
	assert.Equal(t, int64(1), fallbacks.Load(), "overflowing watchHub ring must trigger DB fallback once")
}
