package db

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/archersmart/arkin/pkg/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/storage"
)

func TestReadCacheDefaultOffDirectSQLSafe(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite direct-SQL safety test")
	}

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "rc-default-off.db")
	f, err := NewFactory(newTestScheme(), dsn, WithDisableCompaction())
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	_, err = s.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "item-1", Namespace: "default", UID: "uid-1"},
		Value:      "initial",
	})
	require.NoError(t, err)

	got, err := s.Get(context.Background(), "default", "item-1")
	require.NoError(t, err)
	assert.Equal(t, "initial", got.(*TestKind).Value)

	// Direct SQL UPDATE bypassing arkin must be immediately visible when Read Cache is off (default).
	_, err = f.SQLDB.Exec(`UPDATE "testkind" SET value = replace(value, 'initial', 'direct-sql-mutated') WHERE name = 'item-1'`)
	require.NoError(t, err)

	got, err = s.Get(context.Background(), "default", "item-1")
	require.NoError(t, err)
	assert.Equal(t, "direct-sql-mutated", got.(*TestKind).Value)

	// Direct SQL DELETE bypassing arkin must be immediately visible.
	_, err = f.SQLDB.Exec(`DELETE FROM "testkind" WHERE name = 'item-1'`)
	require.NoError(t, err)

	_, err = s.Get(context.Background(), "default", "item-1")
	assert.True(t, apierrors.IsNotFound(err))
}

func TestReadCacheOptInHitRateZeroDBQueriesAndDeepCopyIsolation(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite Read Cache test")
	}

	metrics := NewAtomicMetrics()
	dsn := "sqlite://" + filepath.Join(t.TempDir(), "rc-optin.db")
	f, err := NewFactory(
		newTestScheme(),
		dsn,
		WithDisableCompaction(),
		WithMetrics(metrics),
		WithReadCache(ReadCacheOptions{Enabled: true}),
	)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	for i := range 5 {
		_, err := s.Create(context.Background(), &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("item-%d", i),
				Namespace: "ns-a",
				UID:       ktypes.UID(fmt.Sprintf("uid-%d", i)),
				Labels:    map[string]string{"env": "prod"},
			},
			Value: fmt.Sprintf("val-%d", i),
		})
		require.NoError(t, err)
	}

	// First Get triggers cold lazy warm-load (1 miss, queries DB).
	first, err := s.Get(context.Background(), "ns-a", "item-0")
	require.NoError(t, err)
	assert.Equal(t, "val-0", first.(*TestKind).Value)
	assert.Equal(t, int64(1), metrics.ReadCacheMisses.Load())

	// Mutate returned object to verify deep-copy isolation.
	first.(*TestKind).Value = "mutated-by-caller"
	first.(*TestKind).Labels["env"] = "corrupted"

	dbQueriesBefore := metrics.DBQueries.Load()

	// Subsequent Gets (live + 404) and Lists must hit Read Cache with ZERO DB queries.
	for range 20 {
		got, err := s.Get(context.Background(), "ns-a", "item-0")
		require.NoError(t, err)
		assert.Equal(t, "val-0", got.(*TestKind).Value, "cached object must be isolated from caller mutation")
		assert.Equal(t, "prod", got.(*TestKind).Labels["env"])
	}
	for range 5 {
		_, err := s.Get(context.Background(), "ns-a", "does-not-exist")
		assert.True(t, apierrors.IsNotFound(err))
	}
	for range 10 {
		listObj, err := s.List(context.Background(), "ns-a", storage.ListOptions{})
		require.NoError(t, err)
		list := listObj.(*TestKindList)
		require.Len(t, list.Items, 5)
		assert.Equal(t, "5", list.ResourceVersion)
		list.Items[0].Value = "mutated-list-item"
	}

	assert.Equal(t, dbQueriesBefore, metrics.DBQueries.Load(), "warm Read Cache Get/List/404 must perform 0 DB queries")
	assert.Equal(t, int64(35), metrics.ReadCacheHits.Load(), "20 Gets + 5 404-Gets + 10 Lists = 35 cache hits")
}

func TestReadCacheWriteThroughRYWAndSharedAcrossHandles(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite Read Cache RYW test")
	}

	metrics := NewAtomicMetrics()
	dsn := "sqlite://" + filepath.Join(t.TempDir(), "rc-ryw.db")
	f, err := NewFactory(
		newTestScheme(),
		dsn,
		WithDisableCompaction(),
		WithMetrics(metrics),
		WithReadCache(ReadCacheOptions{Enabled: true}),
	)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	// Open TWO Strategy handles to the same Kind; both must share the same Read Cache via tableEngine.
	h1, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	h2, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s1 := h1.(*Strategy)
	s2 := h2.(*Strategy)
	assert.Same(t, s1.engine, s2.engine)
	assert.NotNil(t, s1.engine.cache)

	// Warm the cache on empty table via handle 1.
	listObj, err := s1.List(context.Background(), "default", storage.ListOptions{})
	require.NoError(t, err)
	assert.Empty(t, listObj.(*TestKindList).Items)

	// Create via s1 -> immediately visible via s2 with 0 read DB queries.
	created, err := s1.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "obj-1",
			Namespace:  "default",
			UID:        "uid-1",
			Finalizers: []string{"test.finalizer"},
		},
		Value: "v1",
	})
	require.NoError(t, err)

	dbBeforeRead := metrics.DBQueries.Load()
	got, err := s2.Get(context.Background(), "default", "obj-1")
	require.NoError(t, err)
	assert.Equal(t, "v1", got.(*TestKind).Value)
	assert.Equal(t, created.GetResourceVersion(), got.GetResourceVersion())
	assert.Equal(t, dbBeforeRead, metrics.DBQueries.Load(), "s2.Get after s1.Create must hit shared Read Cache")

	// Update via s1 -> immediately visible via s2 with bumped Generation & RV.
	upd := got.DeepCopyObject().(*TestKind)
	upd.Value = "v2"
	updated, err := s1.Update(context.Background(), upd)
	require.NoError(t, err)
	assert.Equal(t, int64(2), updated.GetGeneration())

	dbBeforeRead = metrics.DBQueries.Load()
	got, err = s2.Get(context.Background(), "default", "obj-1")
	require.NoError(t, err)
	assert.Equal(t, "v2", got.(*TestKind).Value)
	assert.Equal(t, int64(2), got.GetGeneration())
	assert.Equal(t, updated.GetResourceVersion(), got.GetResourceVersion())
	assert.Equal(t, dbBeforeRead, metrics.DBQueries.Load())

	// UpdateStatus via s1 -> immediately visible via s2 without bumping Generation.
	stUpd := got.DeepCopyObject().(*TestKind)
	stUpd.Value = "v2-status"
	stUpdated, err := s1.UpdateStatus(context.Background(), stUpd)
	require.NoError(t, err)
	assert.Equal(t, int64(2), stUpdated.GetGeneration())

	dbBeforeRead = metrics.DBQueries.Load()
	got, err = s2.Get(context.Background(), "default", "obj-1")
	require.NoError(t, err)
	assert.Equal(t, "v2-status", got.(*TestKind).Value)
	assert.Equal(t, dbBeforeRead, metrics.DBQueries.Load())

	// Delete with Finalizer still present -> object stays live in cache with DeletionTimestamp set.
	delWithFin, err := s1.Delete(context.Background(), got.DeepCopyObject().(types.Object))
	require.NoError(t, err)

	dbBeforeRead = metrics.DBQueries.Load()
	got, err = s2.Get(context.Background(), "default", "obj-1")
	require.NoError(t, err)
	assert.NotNil(t, got.GetDeletionTimestamp())
	assert.Equal(t, delWithFin.GetResourceVersion(), got.GetResourceVersion())
	assert.Equal(t, dbBeforeRead, metrics.DBQueries.Load())

	// Remove Finalizer and Delete -> tombstone written, object removed from cache immediately.
	clearFin := got.DeepCopyObject().(*TestKind)
	clearFin.Finalizers = nil
	deleted, err := s1.Delete(context.Background(), clearFin)
	require.NoError(t, err)

	dbBeforeRead = metrics.DBQueries.Load()
	_, err = s2.Get(context.Background(), "default", "obj-1")
	assert.True(t, apierrors.IsNotFound(err))
	listAfterDel, err := s2.List(context.Background(), "default", storage.ListOptions{})
	require.NoError(t, err)
	assert.Empty(t, listAfterDel.(*TestKindList).Items)
	assert.Equal(t, deleted.GetResourceVersion(), listAfterDel.GetResourceVersion())
	assert.Equal(t, dbBeforeRead, metrics.DBQueries.Load())
}

func TestReadCacheIncludeAndExcludeKinds(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite Read Cache filtering test")
	}

	t.Run("ExcludeKinds disables cache case-insensitively", func(t *testing.T) {
		metrics := NewAtomicMetrics()
		f, err := NewFactory(
			newTestScheme(),
			"sqlite://"+filepath.Join(t.TempDir(), "rc-exclude.db"),
			WithDisableCompaction(),
			WithMetrics(metrics),
			WithReadCache(ReadCacheOptions{
				Enabled:      true,
				ExcludeKinds: []string{"TestKind"},
			}),
		)
		require.NoError(t, err)
		t.Cleanup(f.Close)

		cs, err := f.NewDBStrategy(&TestKind{})
		require.NoError(t, err)
		s := cs.(*Strategy)
		assert.Nil(t, s.engine.cache, "excluded Kind must not allocate Read Cache")
	})

	t.Run("IncludeKinds allowlist only enables listed kinds", func(t *testing.T) {
		fNotIncluded, err := NewFactory(
			newTestScheme(),
			"sqlite://"+filepath.Join(t.TempDir(), "rc-include-miss.db"),
			WithDisableCompaction(),
			WithReadCache(ReadCacheOptions{
				Enabled:      true,
				IncludeKinds: []string{"OtherKind"},
			}),
		)
		require.NoError(t, err)
		t.Cleanup(fNotIncluded.Close)

		cs1, err := fNotIncluded.NewDBStrategy(&TestKind{})
		require.NoError(t, err)
		assert.Nil(t, cs1.(*Strategy).engine.cache)

		fIncluded, err := NewFactory(
			newTestScheme(),
			"sqlite://"+filepath.Join(t.TempDir(), "rc-include-hit.db"),
			WithDisableCompaction(),
			WithReadCache(ReadCacheOptions{
				Enabled:      true,
				IncludeKinds: []string{"TESTKIND"},
			}),
		)
		require.NoError(t, err)
		t.Cleanup(fIncluded.Close)

		cs2, err := fIncluded.NewDBStrategy(&TestKind{})
		require.NoError(t, err)
		assert.NotNil(t, cs2.(*Strategy).engine.cache)
	})
}

func TestReadCacheListSelectorsAndPagination(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite Read Cache List test")
	}

	metrics := NewAtomicMetrics()
	f, err := NewFactory(
		newTestScheme(),
		"sqlite://"+filepath.Join(t.TempDir(), "rc-list.db"),
		WithDisableCompaction(),
		WithMetrics(metrics),
		WithReadCache(ReadCacheOptions{Enabled: true}),
	)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	for i := 1; i <= 5; i++ {
		ns := "ns-a"
		if i > 3 {
			ns = "ns-b"
		}
		_, err := s.Create(context.Background(), &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("item-%d", i),
				Namespace: ns,
				UID:       ktypes.UID(fmt.Sprintf("uid-%d", i)),
				Labels:    map[string]string{"tier": fmt.Sprintf("t%d", i%2)},
			},
			Spec: struct {
				NewValue   string `json:"newValue,omitempty"`
				OtherValue string `json:"otherValue,omitempty"`
			}{
				NewValue:   fmt.Sprintf("nv-%d", i),
				OtherValue: "shared",
			},
			Value: fmt.Sprintf("v-%d", i),
		})
		require.NoError(t, err)
	}

	// Warm cache.
	_, err = s.List(context.Background(), "", storage.ListOptions{})
	require.NoError(t, err)

	dbBefore := metrics.DBQueries.Load()

	// Namespace filter.
	res, err := s.List(context.Background(), "ns-b", storage.ListOptions{})
	require.NoError(t, err)
	list := res.(*TestKindList)
	require.Len(t, list.Items, 2)
	assert.Equal(t, "item-4", list.Items[0].Name)
	assert.Equal(t, "item-5", list.Items[1].Name)

	// LabelSelector.
	res, err = s.List(context.Background(), "ns-a", storage.ListOptions{
		Predicate: storage.SelectionPredicate{
			Label: labels.SelectorFromSet(map[string]string{"tier": "t1"}),
		},
	})
	require.NoError(t, err)
	list = res.(*TestKindList)
	require.Len(t, list.Items, 2)
	assert.Equal(t, "item-1", list.Items[0].Name)
	assert.Equal(t, "item-3", list.Items[1].Name)

	// FieldSelector != operator.
	sel, err := fields.ParseSelector("spec.newValue!=nv-2")
	require.NoError(t, err)
	res, err = s.List(context.Background(), "ns-a", storage.ListOptions{
		Predicate: storage.SelectionPredicate{
			Field:    sel,
			GetAttrs: types.DefaultGetAttr(new(TestKind)),
		},
	})
	require.NoError(t, err)
	list = res.(*TestKindList)
	require.Len(t, list.Items, 2)
	assert.Equal(t, "item-1", list.Items[0].Name)
	assert.Equal(t, "item-3", list.Items[1].Name)

	// Limit + Continue pagination across all 5 items (page size 2 -> 2, 2, 1).
	var collected []string
	var cont string
	for {
		res, err = s.List(context.Background(), "", storage.ListOptions{
			Predicate: storage.SelectionPredicate{
				Limit:    2,
				Continue: cont,
			},
		})
		require.NoError(t, err)
		page := res.(*TestKindList)
		for _, item := range page.Items {
			collected = append(collected, item.Name)
		}
		cont = page.Continue
		if cont == "" {
			break
		}
	}
	assert.Equal(t, []string{"item-1", "item-2", "item-3", "item-4", "item-5"}, collected)
	assert.Equal(t, dbBefore, metrics.DBQueries.Load(), "all warm List queries & pagination pages must hit Read Cache with 0 DB queries")
}

func TestReadCacheHistoricalListBypassesDBAndReturns410Gone(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite Read Cache historical bypass test")
	}

	metrics := NewAtomicMetrics()
	f, err := NewFactory(
		newTestScheme(),
		"sqlite://"+filepath.Join(t.TempDir(), "rc-history.db"),
		WithDisableCompaction(),
		WithMetrics(metrics),
		WithReadCache(ReadCacheOptions{Enabled: true}),
	)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	// Create rev 1.
	obj1, err := s.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "hist-1", Namespace: "default", UID: "uid-h1"},
		Value:      "v1",
	})
	require.NoError(t, err)
	assert.Equal(t, "1", obj1.GetResourceVersion())

	// Update rev 2.
	upd := obj1.DeepCopyObject().(*TestKind)
	upd.Value = "v2"
	obj2, err := s.Update(context.Background(), upd)
	require.NoError(t, err)
	assert.Equal(t, "2", obj2.GetResourceVersion())

	// Warm cache at rev 2.
	curList, err := s.List(context.Background(), "default", storage.ListOptions{})
	require.NoError(t, err)
	require.Len(t, curList.(*TestKindList).Items, 1)
	assert.Equal(t, "v2", curList.(*TestKindList).Items[0].Value)

	// Historical List at rev 1 MUST bypass Read Cache and return v1 from DB.
	dbBefore := metrics.DBQueries.Load()
	histList, err := s.List(context.Background(), "default", storage.ListOptions{
		ResourceVersion: "1",
	})
	require.NoError(t, err)
	require.Len(t, histList.(*TestKindList).Items, 1)
	assert.Equal(t, "v1", histList.(*TestKindList).Items[0].Value)
	assert.Greater(t, metrics.DBQueries.Load(), dbBefore, "historical List (rev > 0) must query DB directly")

	// Advance compaction watermark to 2 -> List at rev 1 MUST return 410 Gone.
	_, err = s.engine.db.compact(context.Background())
	require.NoError(t, err)
	_, err = s.List(context.Background(), "default", storage.ListOptions{
		ResourceVersion: "1",
	})
	assert.True(t, apierrors.IsResourceExpired(err), "historical List older than watermark must return 410 Gone")

	// Stale Continue token after a new write MUST bypass Read Cache and read snapshot from DB.
	_, err = s.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "hist-2", Namespace: "default", UID: "uid-h2"},
		Value:      "v1",
	})
	require.NoError(t, err)
	page1Obj, err := s.List(context.Background(), "default", storage.ListOptions{
		Predicate: storage.SelectionPredicate{Limit: 1},
	})
	require.NoError(t, err)
	page1 := page1Obj.(*TestKindList)
	require.NotEmpty(t, page1.Continue)

	// Write a third object so cache latestRev advances past page1.Continue's snapshot RV.
	_, err = s.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "hist-3", Namespace: "default", UID: "uid-h3"},
		Value:      "v1",
	})
	require.NoError(t, err)

	dbBefore = metrics.DBQueries.Load()
	page2Obj, err := s.List(context.Background(), "default", storage.ListOptions{
		Predicate: storage.SelectionPredicate{Limit: 10, Continue: page1.Continue},
	})
	require.NoError(t, err)
	page2 := page2Obj.(*TestKindList)
	require.Len(t, page2.Items, 1, "stale Continue must return snapshot at page1 RV without hist-3")
	assert.Equal(t, "hist-2", page2.Items[0].Name)
	assert.Greater(t, metrics.DBQueries.Load(), dbBefore, "stale Continue must bypass Read Cache to DB")
}

func TestReadCacheInvalidateAndInvalidateAllAfterDirectSQL(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite Read Cache invalidation test")
	}

	f, err := NewFactory(
		newTestScheme(),
		"sqlite://"+filepath.Join(t.TempDir(), "rc-invalidate.db"),
		WithDisableCompaction(),
		WithReadCache(ReadCacheOptions{Enabled: true}),
	)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	_, err = s.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "default", UID: "uid-a"},
		Value:      "before-sql",
	})
	require.NoError(t, err)

	// Warm cache.
	got, err := s.Get(context.Background(), "default", "a")
	require.NoError(t, err)
	assert.Equal(t, "before-sql", got.(*TestKind).Value)

	// Direct SQL UPDATE bypassing Strategy.
	_, err = f.SQLDB.Exec(`UPDATE "testkind" SET value = replace(value, 'before-sql', 'after-sql-update') WHERE name = 'a'`)
	require.NoError(t, err)

	// Cache still serves old value before Invalidate.
	got, err = s.Get(context.Background(), "default", "a")
	require.NoError(t, err)
	assert.Equal(t, "before-sql", got.(*TestKind).Value)

	// Invalidate by Kind (case-insensitive) -> next read reloads cleanly from DB.
	f.Invalidate("TestKind")
	got, err = s.Get(context.Background(), "default", "a")
	require.NoError(t, err)
	assert.Equal(t, "after-sql-update", got.(*TestKind).Value)

	// Direct SQL DELETE + InvalidateAll -> next read sees NotFound.
	_, err = f.SQLDB.Exec(`DELETE FROM "testkind" WHERE name = 'a'`)
	require.NoError(t, err)

	f.InvalidateAll()
	_, err = s.Get(context.Background(), "default", "a")
	assert.True(t, apierrors.IsNotFound(err))
}

func TestReadCacheMaxEntriesPerKind(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite Read Cache MaxEntriesPerKind test")
	}

	f, err := NewFactory(
		newTestScheme(),
		"sqlite://"+filepath.Join(t.TempDir(), "rc-maxentries.db"),
		WithDisableCompaction(),
		WithReadCache(ReadCacheOptions{
			Enabled:           true,
			MaxEntriesPerKind: 2,
		}),
	)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	for i := range 5 {
		_, err := s.Create(context.Background(), &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("cap-%d", i),
				Namespace: "default",
				UID:       ktypes.UID(fmt.Sprintf("uid-cap-%d", i)),
			},
			Value: fmt.Sprintf("v-%d", i),
		})
		require.NoError(t, err)
	}

	// List must still return all 5 live objects (falling back to DB when cap exceeded).
	listObj, err := s.List(context.Background(), "default", storage.ListOptions{})
	require.NoError(t, err)
	assert.Len(t, listObj.(*TestKindList).Items, 5)
	assert.LessOrEqual(t, s.engine.cache.Len(), 2, "cache must never exceed MaxEntriesPerKind")

	// Get must return every live object accurately (never false-404 on evicted items).
	for i := range 5 {
		got, err := s.Get(context.Background(), "default", fmt.Sprintf("cap-%d", i))
		require.NoError(t, err)
		assert.Equal(t, fmt.Sprintf("v-%d", i), got.(*TestKind).Value)
		assert.LessOrEqual(t, s.engine.cache.Len(), 2)
	}

	// Genuine missing item still returns NotFound.
	_, err = s.Get(context.Background(), "default", "missing")
	assert.True(t, apierrors.IsNotFound(err))
}

func TestReadCacheConcurrentStressRace(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite Read Cache race test")
	}

	f, err := NewFactory(
		newTestScheme(),
		"sqlite://"+filepath.Join(t.TempDir(), "rc-race.db"),
		WithDisableCompaction(),
		WithReadCache(ReadCacheOptions{Enabled: true}),
	)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	var wg sync.WaitGroup
	// Writers
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 25 {
			name := "race-" + strconv.Itoa(i)
			created, err := s.Create(context.Background(), &TestKind{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: "default",
					UID:       ktypes.UID("uid-" + name),
				},
				Value: "v1",
			})
			if err != nil {
				continue
			}
			upd := created.DeepCopyObject().(*TestKind)
			upd.Value = "v2"
			updated, err := s.Update(context.Background(), upd)
			if err == nil && i%5 == 0 {
				_, _ = s.Delete(context.Background(), updated)
			}
		}
	}()

	// Readers
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 40 {
				_, _ = s.Get(context.Background(), "default", "race-"+strconv.Itoa(i%25))
				_, _ = s.List(context.Background(), "default", storage.ListOptions{})
			}
		}()
	}

	// Periodic invalidator
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 10 {
			f.Invalidate("testkind")
		}
	}()

	wg.Wait()
}

func TestReadCacheBoundedPutRejectsStaleOverwriteAndGhostResurrection(t *testing.T) {
	c := newReadCache(2)
	gen0 := c.gen.Load()
	obj1v1 := &TestKind{ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "default", ResourceVersion: "1"}, Value: "v1"}
	obj2 := &TestKind{ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "default", ResourceVersion: "2"}, Value: "b"}
	obj3 := &TestKind{ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "default", ResourceVersion: "3"}, Value: "c"}

	require.True(t, c.LoadCurrentState(gen0, 3, []cacheEntry{
		{rev: 1, namespace: "default", name: "a", obj: obj1v1},
		{rev: 2, namespace: "default", name: "b", obj: obj2},
		{rev: 3, namespace: "default", name: "c", obj: obj3},
	}))

	// 1. In-flight miss reads a@rev=1 while gen is genBeforeDelete; concurrent Delete(a@rev=4) arrives.
	genBeforeDelete := c.gen.Load()
	c.ApplyDelete(4, "default", "a")
	c.PutBounded(genBeforeDelete, 1, obj1v1)
	_, found, _ := c.Get("default", "a", false)
	assert.False(t, found, "PutBounded from stale gen must never resurrect a deleted Resource")

	// 2. In-flight miss reads b@rev=2 while concurrent Update(b@rev=5) occurs; PutBounded must not overwrite rev=5.
	genBeforeUpdate := c.gen.Load()
	obj2v5 := &TestKind{ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "default", ResourceVersion: "5"}, Value: "v5"}
	c.ApplyWrite(5, obj2v5)
	c.PutBounded(genBeforeUpdate, 2, obj2)
	got, found, _ := c.Get("default", "b", false)
	require.True(t, found)
	assert.Equal(t, "v5", got.(*TestKind).Value, "PutBounded must never overwrite a newer Update")

	// 3. Even if b@rev=5 is evicted before PutBounded arrives, stale gen must still be rejected.
	genBeforeEvict := c.gen.Load()
	c.ApplyWrite(6, &TestKind{ObjectMeta: metav1.ObjectMeta{Name: "d", Namespace: "default", ResourceVersion: "6"}, Value: "d"})
	c.ApplyWrite(7, &TestKind{ObjectMeta: metav1.ObjectMeta{Name: "e", Namespace: "default", ResourceVersion: "7"}, Value: "e"})
	c.PutBounded(genBeforeEvict, 2, obj2)
	_, found, _ = c.Get("default", "b", false)
	assert.False(t, found, "PutBounded from pre-eviction stale gen must not re-insert stale entry")
}

func TestReadCacheBoundedConcurrentGetVsUpdateDeleteNoStaleOrGhost(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite bounded Read Cache concurrency test")
	}

	f, err := NewFactory(
		newTestScheme(),
		"sqlite://"+filepath.Join(t.TempDir(), "rc-bounded-race.db"),
		WithDisableCompaction(),
		WithReadCache(ReadCacheOptions{
			Enabled:           true,
			MaxEntriesPerKind: 2,
		}),
	)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	const numObjects = 8
	latest := make([]*TestKind, numObjects)
	for i := range numObjects {
		created, err := s.Create(context.Background(), &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("b-%d", i),
				Namespace: "default",
				UID:       ktypes.UID(fmt.Sprintf("uid-b-%d", i)),
			},
			Value: "v0",
		})
		require.NoError(t, err)
		latest[i] = created.(*TestKind)
	}

	// Warm bounded cache so complete == false (cache holds only 2 of 8 objects).
	_, err = s.List(context.Background(), "default", storage.ListOptions{})
	require.NoError(t, err)

	stopReaders := make(chan struct{})
	var readerWG sync.WaitGroup
	for range 6 {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for i := 0; ; i++ {
				select {
				case <-stopReaders:
					return
				default:
				}
				_, _ = s.Get(context.Background(), "default", fmt.Sprintf("b-%d", i%numObjects))
			}
		}()
	}

	// Hammer Updates on all objects, then Delete even-indexed objects while readers hammer bounded Get.
	for round := 1; round <= 10; round++ {
		for i := range numObjects {
			upd := latest[i].DeepCopyObject().(*TestKind)
			upd.Value = fmt.Sprintf("v%d", round)
			next, err := s.Update(context.Background(), upd)
			require.NoError(t, err)
			latest[i] = next.(*TestKind)
		}
	}
	for i := 0; i < numObjects; i += 2 {
		_, err := s.Delete(context.Background(), latest[i].DeepCopyObject().(*TestKind))
		require.NoError(t, err)
	}

	close(stopReaders)
	readerWG.Wait()

	// After writers and readers settle, verify ZERO stale overwrites and ZERO ghost resurrections!
	for i := range numObjects {
		name := fmt.Sprintf("b-%d", i)
		got, err := s.Get(context.Background(), "default", name)
		if i%2 == 0 {
			assert.Truef(t, apierrors.IsNotFound(err), "deleted object %s must not be resurrected as ghost", name)
		} else {
			require.NoErrorf(t, err, "live object %s must remain readable", name)
			assert.Equalf(t, "v10", got.(*TestKind).Value, "live object %s must hold latest value, not stale overwrite", name)
			assert.Equal(t, latest[i].ResourceVersion, got.GetResourceVersion())
		}
	}
}

func TestReadCacheCanonicalJSONRoundTripPreservesTimeDeepEqual(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite Read Cache canonical JSON round-trip test")
	}

	f, err := NewFactory(
		newTestScheme(),
		"sqlite://"+filepath.Join(t.TempDir(), "rc-canonical-time.db"),
		WithDisableCompaction(),
		WithReadCache(ReadCacheOptions{Enabled: true}),
	)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	// Use a timestamp with non-zero nanoseconds, monotonic reading, and non-UTC timezone.
	loc := time.FixedZone("UTC+8", 8*3600)
	ts := metav1.NewTime(time.Now().In(loc).Add(123456789 * time.Nanosecond))

	created, err := s.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "canon-1",
			Namespace:         "default",
			UID:               "uid-canon-1",
			CreationTimestamp: ts,
		},
		Value: "v1",
	})
	require.NoError(t, err)

	// Simulate an HTTP client round-tripping the object through JSON before calling Update.
	wireBytes, err := json.Marshal(created)
	require.NoError(t, err)
	var wireCopy TestKind
	require.NoError(t, json.Unmarshal(wireBytes, &wireCopy))

	cached, err := s.Get(context.Background(), "default", "canon-1")
	require.NoError(t, err)
	assert.True(t, reflect.DeepEqual(&wireCopy, cached),
		"ReadCache Create entry must equal JSON round-tripped object (wire=%+v cached=%+v)", &wireCopy, cached)

	// Update with a fresh non-UTC nanosecond timestamp in DeletionTimestamp + Finalizer.
	upd := cached.DeepCopyObject().(*TestKind)
	delTS := metav1.NewTime(time.Now().In(loc).Add(987654321 * time.Nanosecond))
	upd.DeletionTimestamp = &delTS
	upd.Finalizers = []string{"arkin.io/keep"}
	upd.Value = "v2"

	updated, err := s.Update(context.Background(), upd)
	require.NoError(t, err)

	wireBytes2, err := json.Marshal(updated)
	require.NoError(t, err)
	var wireCopy2 TestKind
	require.NoError(t, json.Unmarshal(wireBytes2, &wireCopy2))

	cached2, err := s.Get(context.Background(), "default", "canon-1")
	require.NoError(t, err)
	assert.True(t, reflect.DeepEqual(&wireCopy2, cached2),
		"ReadCache Update entry must equal JSON round-tripped object (wire=%+v cached=%+v)", &wireCopy2, cached2)
}
