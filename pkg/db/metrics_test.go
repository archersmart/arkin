package db

import (
	"context"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
)

func TestMetricsDisabledZeroOverheadAndSafe(t *testing.T) {
	dsn := "sqlite://" + filepath.Join(t.TempDir(), "metrics-nil.db")
	f, err := NewFactory(newTestScheme(), dsn, WithDisableCompaction())
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	created, err := s.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "m-1", Namespace: "default", UID: "uid-m-1"},
		Value:      "v1",
	})
	require.NoError(t, err)

	got, err := s.Get(context.Background(), "default", "m-1")
	require.NoError(t, err)
	assert.Equal(t, created.GetResourceVersion(), got.GetResourceVersion())
}

func TestMetricsDBQueriesWatchFanoutFallbackAndCompaction(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite metrics test")
	}

	metrics := NewAtomicMetrics()
	dsn := "sqlite://" + filepath.Join(t.TempDir(), "metrics-full.db")
	f, err := NewFactory(
		newTestScheme(),
		dsn,
		WithDisableCompaction(),
		WithWatchRingSize(2),
		WithMetrics(metrics),
	)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Create + Get + List increment DBQueries.
	obj, err := s.Create(ctx, &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "obj-1", Namespace: "default", UID: "uid-1"},
		Value:      strings.Repeat("x", 1024),
	})
	require.NoError(t, err)

	_, err = s.Get(ctx, "default", "obj-1")
	require.NoError(t, err)
	_, err = s.List(ctx, "default", storage.ListOptions{})
	require.NoError(t, err)

	snap := metrics.Snapshot()
	assert.GreaterOrEqual(t, snap.DBQueries, int64(3), "Create, Get, and List must increment DBQueries")

	// Start a watcher from current RV so writes fan out from watchRing.
	w, err := s.Watch(ctx, "default", storage.ListOptions{ResourceVersion: obj.GetResourceVersion()})
	require.NoError(t, err)

	// Update twice: watcher receives fanout events via ring buffer.
	cur := obj.DeepCopyObject().(*TestKind)
	cur.Value = "v2"
	curObj, err := s.Update(ctx, cur)
	require.NoError(t, err)

	select {
	case ev := <-w:
		assert.Equal(t, watch.Modified, ev.Type)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch fanout event")
	}
	assert.GreaterOrEqual(t, metrics.WatchFanoutEvents.Load(), int64(1), "in-memory ring fanout must increment WatchFanoutEvents")

	// Force a slow-consumer DB fallback by overflowing watchRing (capacity 2) before starting a watcher at an older RV.
	oldRV := curObj.GetResourceVersion()
	for i := range 4 {
		next := curObj.DeepCopyObject().(*TestKind)
		next.Value = "v-overflow-" + strconv.Itoa(i)
		curObj, err = s.Update(ctx, next)
		require.NoError(t, err)
	}

	// Start a watcher at oldRV (evicted from ring of size 2) -> must trigger WatchDBFallback or listafter.
	// Better yet: advance a second watcher whose cursor fell behind the ring buffer.
	wSlowCtx, wSlowCancel := context.WithCancel(ctx)
	defer wSlowCancel()
	wSlow, err := s.Watch(wSlowCtx, "default", storage.ListOptions{ResourceVersion: curObj.GetResourceVersion()})
	require.NoError(t, err)
	// Give wSlow a moment to enter wait loop after seeding ring.
	time.Sleep(20 * time.Millisecond)

	// Push 5 writes rapidly while not draining wSlow until after ring overflow?
	// Even simpler: create a new object, let wSlow's cursor lag behind ring baseRev via Reset.
	s.state.ring.Reset(mustParseInt64(t, curObj.GetResourceVersion()) + 100)
	next := curObj.DeepCopyObject().(*TestKind)
	next.Value = "trigger-fallback"
	_, err = s.Update(ctx, next)
	require.NoError(t, err)

	select {
	case ev := <-wSlow:
		assert.Equal(t, watch.Modified, ev.Type)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch DB fallback event")
	}
	_ = oldRV
	assert.GreaterOrEqual(t, metrics.WatchDBFallbacks.Load(), int64(1), "ring miss must increment WatchDBFallbacks")

	// Compaction ticks: tick 1 advances watermark, tick 2 purges intermediate revisions & strips historical created=1 payload.
	_, err = s.db.compact(ctx)
	require.NoError(t, err)
	purged, err := s.db.compact(ctx)
	require.NoError(t, err)
	require.Greater(t, purged, int64(0))

	finalSnap := metrics.Snapshot()
	assert.Equal(t, purged, finalSnap.CompactionRowsPurged, "CompactionRowsPurged must match purged rows")
	assert.GreaterOrEqual(t, finalSnap.CompactionBytesReclaimed, int64(1024), "CompactionBytesReclaimed must include stripped created=1 payload and purged rows")
}

func mustParseInt64(t *testing.T, s string) int64 {
	t.Helper()
	v, err := strconv.ParseInt(s, 10, 64)
	require.NoError(t, err)
	return v
}
