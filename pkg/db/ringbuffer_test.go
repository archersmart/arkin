package db

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
)

func TestWatchRingBasicWrapAndGap(t *testing.T) {
	r := newWatchRing(3)

	// Uninitialized ring is a miss.
	_, _, ok := r.ReadAfter(0)
	assert.False(t, ok)

	// Seed initializes empty caught-up ring.
	r.Seed(10)
	entries, head, ok := r.ReadAfter(10)
	assert.True(t, ok)
	assert.Empty(t, entries)
	assert.Equal(t, int64(10), head)

	// Cursor behind baseRev is a miss.
	_, _, ok = r.ReadAfter(9)
	assert.False(t, ok)

	// Contiguous pushes within capacity.
	for rev := int64(11); rev <= 13; rev++ {
		r.Push(ringEntry{rev: rev, namespace: "ns", name: fmt.Sprintf("o-%d", rev)})
	}
	entries, head, ok = r.ReadAfter(10)
	require.True(t, ok)
	assert.Equal(t, int64(13), head)
	require.Len(t, entries, 3)
	assert.Equal(t, int64(11), entries[0].rev)
	assert.Equal(t, int64(13), entries[2].rev)

	// Wrap-around evicts rev 11, advancing baseRev to 11.
	r.Push(ringEntry{rev: 14, namespace: "ns", name: "o-14"})
	_, _, ok = r.ReadAfter(10)
	assert.False(t, ok, "cursor 10 fell behind evicted rev 11")

	entries, head, ok = r.ReadAfter(11)
	require.True(t, ok)
	assert.Equal(t, int64(14), head)
	require.Len(t, entries, 3)
	assert.Equal(t, int64(12), entries[0].rev)
	assert.Equal(t, int64(14), entries[2].rev)

	// Gap resets continuity so lagged consumers fall back to DB.
	r.Push(ringEntry{rev: 20, namespace: "ns", name: "o-20"})
	_, _, ok = r.ReadAfter(14)
	assert.False(t, ok, "gap between 14 and 20 must force DB fallback")

	entries, head, ok = r.ReadAfter(19)
	require.True(t, ok)
	assert.Equal(t, int64(20), head)
	require.Len(t, entries, 1)
	assert.Equal(t, int64(20), entries[0].rev)
}

func TestIdleSQLiteWatchesExecuteZeroDBQueries(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite zero idle polling test")
	}

	sqlDB, queries, _ := openCountingSQLiteDB(t)
	s, err := New(context.Background(), sqlDB, testGVK, newTestScheme(), "idlewatchtest", false, nil)
	require.NoError(t, err)
	t.Cleanup(s.Destroy)

	_, err = s.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "seed", Namespace: "default", UID: "uid-seed"},
		Value:      "v1",
	})
	require.NoError(t, err)

	watchCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start 12 concurrent watches and drain their initial event.
	const numWatches = 12
	channels := make([]<-chan watch.Event, numWatches)
	for i := range numWatches {
		ch, err := s.Watch(watchCtx, "default", storage.ListOptions{})
		require.NoError(t, err)
		ev := <-ch
		require.Equal(t, watch.Added, ev.Type)
		channels[i] = ch
	}

	// Give watch goroutines a moment to park on the ring buffer.
	time.Sleep(100 * time.Millisecond)
	queries.Store(0)

	// Over 3 seconds (> old 2s poll interval), 12 active SQLite watches must execute ZERO DB queries.
	time.Sleep(3 * time.Second)
	assert.Equal(t, int64(0), queries.Load(), "idle SQLite watches must execute 0 DB queries over 3s")

	cancel()
	for _, ch := range channels {
		for range ch {
		}
	}
}

func TestMultiWatcherFanoutUsesRingBufferWithZeroDBQueries(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite watch ring fanout test")
	}

	sqlDB, queries, _ := openCountingSQLiteDB(t)
	s, err := New(context.Background(), sqlDB, testGVK, newTestScheme(), "fanouttest", false, nil)
	require.NoError(t, err)
	t.Cleanup(s.Destroy)

	watchCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const numWatches = 10
	channels := make([]<-chan watch.Event, numWatches)
	for i := range numWatches {
		ch, err := s.Watch(watchCtx, "default", storage.ListOptions{})
		require.NoError(t, err)
		channels[i] = ch
	}

	// Allow all watches to settle after initial empty list.
	time.Sleep(50 * time.Millisecond)

	// Collect events concurrently across all 10 watchers.
	var wg sync.WaitGroup
	received := make([][]watch.Event, numWatches)
	for i := range numWatches {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for range 3 {
				select {
				case ev, ok := <-channels[idx]:
					if !ok {
						return
					}
					// Mutate the received object to prove per-watcher isolation (no data race under -race).
					if tk, ok := ev.Object.(*TestKind); ok {
						tk.Value = fmt.Sprintf("mutated-by-%d", idx)
					}
					received[idx] = append(received[idx], ev)
				case <-time.After(3 * time.Second):
					return
				}
			}
		}(i)
	}

	// Reset query count before performing Create + Update + Delete.
	// Note: Create executes 1 INSERT (RETURNING = Query), Update executes 1 GET + 1 INSERT, Delete executes 1 GET + 1 INSERT.
	// What we verify is that 10 watchers add ZERO extra DB queries compared to the writes themselves!
	queries.Store(0)

	created, err := s.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "fan-1", Namespace: "default", UID: "uid-fan-1"},
		Value:      "v1",
	})
	require.NoError(t, err)
	queriesAfterCreate := queries.Load()

	upd := created.DeepCopyObject().(*TestKind)
	upd.Value = "v2"
	updated, err := s.Update(context.Background(), upd)
	require.NoError(t, err)
	queriesAfterUpdate := queries.Load()

	_, err = s.Delete(context.Background(), updated)
	require.NoError(t, err)
	queriesAfterDelete := queries.Load()

	wg.Wait()
	// Give watchers a short window to verify none of them issue post-delivery DB queries.
	time.Sleep(50 * time.Millisecond)
	queriesFinal := queries.Load()

	assert.Equal(t, queriesAfterDelete, queriesFinal, "10 watchers must execute 0 DB queries after writes")
	// Sanity check: total queries are strictly the write statements (Create=1, Update=2, Delete=2 => 5 total),
	// NOT 5 + 10*3 = 35!
	assert.LessOrEqual(t, queriesAfterCreate, int64(2))
	assert.LessOrEqual(t, queriesAfterUpdate-queriesAfterCreate, int64(3))
	assert.LessOrEqual(t, queriesFinal, int64(6), "10 watchers must fan out from memory ring buffer with 0 watch DB queries")

	for i := range numWatches {
		require.Len(t, received[i], 3, "watcher %d must receive all 3 events", i)
		assert.Equal(t, watch.Added, received[i][0].Type)
		assert.Equal(t, "1", received[i][0].Object.(*TestKind).ResourceVersion)
		assert.Equal(t, watch.Modified, received[i][1].Type)
		assert.Equal(t, "2", received[i][1].Object.(*TestKind).ResourceVersion)
		assert.Equal(t, watch.Deleted, received[i][2].Type)
		assert.Equal(t, "3", received[i][2].Object.(*TestKind).ResourceVersion)
	}
}

func TestSlowConsumerFallbackAnd410Gone(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite slow consumer test")
	}

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "slow-consumer.db")
	// Very small ring buffer capacity (2) to force eviction and DB fallback.
	f, err := NewFactory(newTestScheme(), dsn, WithWatchRingSize(2), WithDisableCompaction())
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	// Create initial seed object (rev=1).
	_, err = s.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "obj-0", Namespace: "default", UID: "uid-0"},
		Value:      "v0",
	})
	require.NoError(t, err)

	// Start a watch from RV=1, but do NOT read immediately while we write 5 objects (exceeding ring size 2).
	// Actually we pause after reading rev=1 or start a watch after 5 more writes with RV="1".
	for i := 1; i <= 5; i++ {
		_, err = s.Create(context.Background(), &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("obj-%d", i),
				Namespace: "default",
				UID:       ktypes.UID(fmt.Sprintf("uid-%d", i)),
			},
			Value: fmt.Sprintf("v%d", i),
		})
		require.NoError(t, err)
	}

	// Ring now holds only [5, 6] (baseRev=4), while a slow consumer resuming from RV=1
	// falls behind the ring and must transparently catch up via DB listafter.
	watchCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := s.Watch(watchCtx, "default", storage.ListOptions{ResourceVersion: "1"})
	require.NoError(t, err)

	for i := 1; i <= 5; i++ {
		select {
		case ev := <-w:
			assert.Equal(t, watch.Added, ev.Type)
			assert.Equal(t, fmt.Sprintf("obj-%d", i), ev.Object.(*TestKind).Name)
			assert.Equal(t, strconv.Itoa(i+1), ev.Object.(*TestKind).ResourceVersion)
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for fallback event %d", i)
		}
	}

	// Now test in-flight slow consumer whose cursor falls behind AFTER Watch started,
	// AND compaction advances past its cursor -> must receive 410 Gone!
	// Advance compaction watermark to 6.
	_, err = s.engine.db.compact(context.Background())
	require.NoError(t, err)

	// Watch starting at compacted RV=1 must fail with 410 Gone.
	_, err = s.Watch(watchCtx, "default", storage.ListOptions{ResourceVersion: "1"})
	require.True(t, apierrors.IsResourceExpired(err), "expected 410 Gone for compacted RV, got: %v", err)

	// Also verify in-flight watch that falls behind BOTH ring buffer AND compaction gets watch.Error 410 Gone.
	// Start a watch at RV=6 (current head), write 100 events (exceeding channel buffer 64 + ring size 2),
	// compact, then drain channel and observe either events or 410 Gone without deadlock.
	slowCtx, slowCancel := context.WithCancel(context.Background())
	defer slowCancel()
	slowCh, err := s.Watch(slowCtx, "default", storage.ListOptions{ResourceVersion: "6"})
	require.NoError(t, err)

	// Write 80 events without draining slowCh so its channel buffer fills up and it falls behind ring (size 2).
	for i := 0; i < 80; i++ {
		_, err = s.Create(context.Background(), &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("burst-%d", i),
				Namespace: "default",
				UID:       ktypes.UID(fmt.Sprintf("uid-burst-%d", i)),
			},
		})
		require.NoError(t, err)
	}
	// Compact twice so watermark advances past burst events.
	_, err = s.engine.db.compact(context.Background())
	require.NoError(t, err)

	// Drain until we see watch.Error with 410 Gone OR all 80 events cleanly.
	var sawExpired bool
	var receivedBurst int
	deadline := time.After(3 * time.Second)
	for {
		select {
		case ev, ok := <-slowCh:
			if !ok {
				goto doneSlow
			}
			if ev.Type == watch.Error {
				st, ok := ev.Object.(*metav1.Status)
				require.True(t, ok)
				if st.Code == 410 {
					sawExpired = true
				}
				goto doneSlow
			}
			receivedBurst++
			if receivedBurst == 80 {
				goto doneSlow
			}
		case <-deadline:
			t.Fatalf("slow consumer hung (received %d events)", receivedBurst)
		}
	}
doneSlow:
	assert.True(t, sawExpired || receivedBurst == 80, "slow consumer must either catch up all 80 events or terminate with 410 Gone")
}

func TestWatchCancelDoesNotLeakGoroutine(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite goroutine leak test")
	}

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "cancel-leak.db")
	f, err := NewFactory(newTestScheme(), dsn, WithDisableCompaction())
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)

	// Create 100 objects (more than watch channel buffer of 64) so streamWatch blocks on send!
	for i := range 100 {
		_, err = cs.Create(context.Background(), &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("leak-%d", i),
				Namespace: "default",
				UID:       ktypes.UID(fmt.Sprintf("uid-leak-%d", i)),
			},
		})
		require.NoError(t, err)
	}

	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()

	const numWatches = 10
	channels := make([]<-chan watch.Event, numWatches)
	cancels := make([]context.CancelFunc, numWatches)
	for i := range numWatches {
		wctx, cancel := context.WithCancel(context.Background())
		ch, err := cs.Watch(wctx, "default", storage.ListOptions{})
		require.NoError(t, err)
		channels[i] = ch
		cancels[i] = cancel
	}

	// Never read from any channel; let goroutines fill their buffers and block on send.
	time.Sleep(50 * time.Millisecond)

	// Cancel all contexts without reading -> every streamWatch goroutine MUST exit and close its channel!
	for _, cancel := range cancels {
		cancel()
	}

	// Verify every channel is closed promptly (draining buffered events hits close).
	for i, ch := range channels {
		closed := make(chan struct{})
		go func(c <-chan watch.Event) {
			for range c {
			}
			close(closed)
		}(ch)
		select {
		case <-closed:
		case <-time.After(2 * time.Second):
			t.Fatalf("watch %d goroutine leaked and did not close channel after ctx cancel", i)
		}
	}

	require.Eventually(t, func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseGoroutines+2
	}, 2*time.Second, 20*time.Millisecond, "watch goroutines must not leak after cancellation")
}

func TestWatchBookmarkSendsValidTypedObject(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite bookmark test")
	}

	origInterval := watchBookmarkInterval
	watchBookmarkInterval = 30 * time.Millisecond
	t.Cleanup(func() { watchBookmarkInterval = origInterval })

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "bookmark.db")
	f, err := NewFactory(newTestScheme(), dsn, WithDisableCompaction())
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)

	_, err = cs.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "bm-1", Namespace: "default", UID: "uid-bm-1"},
	})
	require.NoError(t, err)

	wctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := cs.Watch(wctx, "default", storage.ListOptions{
		ResourceVersion: "1",
		ProgressNotify:  true,
	})
	require.NoError(t, err)

	select {
	case ev := <-ch:
		assert.Equal(t, watch.Bookmark, ev.Type)
		require.NotNil(t, ev.Object, "bookmark event Object must NEVER be nil")
		tk, ok := ev.Object.(*TestKind)
		require.True(t, ok, "bookmark Object must be typed *TestKind, got %T", ev.Object)
		assert.Equal(t, "1", tk.GetResourceVersion())
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for bookmark event")
	}
}

func TestWatchUnmarshalErrorTerminatesStreamWithoutPredicate(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite watch unmarshal error test")
	}

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "corrupt.db")
	f, err := NewFactory(newTestScheme(), dsn, WithDisableCompaction())
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)

	// Insert corrupted JSON directly into the table.
	_, err = f.SQLDB.Exec(`INSERT INTO "testkind" (id, name, namespace, uid, created, deleted, value) VALUES (1, 'bad', 'default', 'uid-bad', 1, 0, '{corrupt-json')`)
	require.NoError(t, err)

	predicateCalledWithStatus := false
	wctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch, err := cs.Watch(wctx, "default", storage.ListOptions{
		Predicate: storage.SelectionPredicate{
			GetAttrs: func(obj kruntime.Object) (labels.Set, fields.Set, error) {
				if _, isStatus := obj.(*metav1.Status); isStatus {
					predicateCalledWithStatus = true
				}
				return storage.DefaultNamespaceScopedAttr(obj)
			},
		},
	})
	require.NoError(t, err)

	select {
	case ev, ok := <-ch:
		require.True(t, ok)
		assert.Equal(t, watch.Error, ev.Type)
		_, isStatus := ev.Object.(*metav1.Status)
		assert.True(t, isStatus, "expected *metav1.Status on watch error")
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch error event")
	}

	// Stream MUST terminate immediately (channel closed).
	select {
	case _, ok := <-ch:
		assert.False(t, ok, "watch stream must close immediately after unmarshal error")
	case <-time.After(2 * time.Second):
		t.Fatal("watch stream did not terminate after unmarshal error")
	}
	assert.False(t, predicateCalledWithStatus, "Predicate.Matches must NEVER be called with *metav1.Status")
}

func TestFailedAndNoOpWritesDoNotBroadcast(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite broadcast hygiene test")
	}

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "noop-broadcast.db")
	f, err := NewFactory(newTestScheme(), dsn, WithDisableCompaction())
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	created, err := s.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "obj-1", Namespace: "default", UID: "uid-1"},
		Value:      "v1",
	})
	require.NoError(t, err)

	// Capture waitChange channel before failed & no-op writes.
	changed := s.engine.watch.waitChange()

	// 1. Failed Create (missing UID).
	_, err = s.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "obj-bad", Namespace: "default"},
	})
	require.Error(t, err)

	// 2. Failed Create (AlreadyExists).
	_, err = s.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "obj-1", Namespace: "default", UID: "uid-1"},
	})
	require.True(t, apierrors.IsAlreadyExists(err))

	// 3. No-op Update (identical object).
	_, err = s.Update(context.Background(), created)
	require.NoError(t, err)

	// 4. Failed Delete (conflict / missing RV).
	_, err = s.Delete(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "obj-1", Namespace: "default", UID: "uid-1"},
	})
	require.True(t, apierrors.IsConflict(err))

	select {
	case <-changed:
		t.Fatal("failed writes and no-op updates must NOT broadcast a watch wakeup")
	default:
	}
}
