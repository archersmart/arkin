package db

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/storage"
)

func newTestScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	s.AddKnownTypes(testGVK.GroupVersion(), &TestKind{}, &TestKindList{})
	return s
}

func TestNewFactoryOptionsAndSQLiteWALReaderPool(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite WAL reader pool test")
	}

	dbPath := filepath.Join(t.TempDir(), "wal-test.db")
	dsn := "sqlite://" + dbPath

	// 2-arg NewFactory call must remain 100% source compatible.
	fDefault, err := NewFactory(newTestScheme(), dsn)
	require.NoError(t, err)
	require.NotNil(t, fDefault.SQLDB)
	require.NotNil(t, fDefault.readSQLDB)
	assert.NotSame(t, fDefault.SQLDB, fDefault.readSQLDB, "file-backed WAL SQLite must open an independent reader pool")

	// Verify WAL mode is active on the writer pool and reader pool enforces read-only.
	var journalMode string
	require.NoError(t, fDefault.SQLDB.QueryRow("PRAGMA journal_mode").Scan(&journalMode))
	assert.Equal(t, "wal", journalMode)

	var queryOnly int
	require.NoError(t, fDefault.readSQLDB.QueryRow("PRAGMA query_only").Scan(&queryOnly))
	assert.Equal(t, 1, queryOnly, "reader pool connections must enforce PRAGMA query_only=ON")

	// Verify reader pool rejects writes.
	_, err = fDefault.readSQLDB.Exec("CREATE TABLE should_fail (id INTEGER)")
	require.Error(t, err, "reader pool must reject write statements")

	// Verify Writer pool has MaxOpenConns(1).
	assert.Equal(t, 1, fDefault.SQLDB.Stats().MaxOpenConnections)
	assert.Equal(t, defaultReaderPoolSize, fDefault.readSQLDB.Stats().MaxOpenConnections)

	// Health check works before Close.
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	require.NoError(t, fDefault.Check(req))

	// Close must close both pools cleanly and be idempotent.
	fDefault.Close()
	fDefault.Close()
	require.Error(t, fDefault.SQLDB.Ping())
	require.Error(t, fDefault.readSQLDB.Ping())
}

func TestNewFactorySQLiteReaderPoolOptionsAndMemoryFallback(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite options test")
	}

	t.Run("custom reader pool size", func(t *testing.T) {
		dsn := "sqlite://" + filepath.Join(t.TempDir(), "sized.db")
		f, err := NewFactory(newTestScheme(), dsn,
			WithReaderPoolSize(6),
			WithWatchRingSize(256),
			WithCompactionInterval(5*time.Minute),
			WithDisableCompaction(),
		)
		require.NoError(t, err)
		t.Cleanup(f.Close)

		require.NotNil(t, f.readSQLDB)
		assert.NotSame(t, f.SQLDB, f.readSQLDB)
		assert.Equal(t, 6, f.readSQLDB.Stats().MaxOpenConnections)
	})

	t.Run("disable reader pool", func(t *testing.T) {
		dsn := "sqlite://" + filepath.Join(t.TempDir(), "disabled.db")
		f, err := NewFactory(newTestScheme(), dsn, WithDisableReaderPool())
		require.NoError(t, err)
		t.Cleanup(f.Close)

		assert.Same(t, f.SQLDB, f.readSQLDB, "WithDisableReaderPool must reuse Factory.SQLDB")
	})

	t.Run(":memory: falls back to Factory.SQLDB", func(t *testing.T) {
		f, err := NewFactory(newTestScheme(), "sqlite://:memory:")
		require.NoError(t, err)
		t.Cleanup(f.Close)

		assert.Same(t, f.SQLDB, f.readSQLDB, ":memory: must fall back to Factory.SQLDB")

		cs, err := f.NewDBStrategy(&TestKind{})
		require.NoError(t, err)
		_, err = cs.Create(context.Background(), &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "mem-1",
				Namespace: "default",
				UID:       ktypes.UID("uid-mem-1"),
			},
			Value: "hello",
		})
		require.NoError(t, err)
		got, err := cs.Get(context.Background(), "default", "mem-1")
		require.NoError(t, err)
		assert.Equal(t, "hello", got.(*TestKind).Value)
	})

	t.Run("mode=memory URI falls back to Factory.SQLDB", func(t *testing.T) {
		f, err := NewFactory(newTestScheme(), "sqlite://file:memdb1?mode=memory&cache=shared")
		require.NoError(t, err)
		t.Cleanup(f.Close)

		assert.Same(t, f.SQLDB, f.readSQLDB, "mode=memory must fall back to Factory.SQLDB")
	})
}

func TestSQLiteWALConcurrentReadDuringWriteTxAndFaultInjection(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite WAL concurrency test")
	}

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "concurrent.db")
	f, err := NewFactory(newTestScheme(), dsn, WithDisableCompaction())
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)

	_, err = cs.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "obj-1",
			Namespace: "default",
			UID:       ktypes.UID("uid-obj-1"),
		},
		Value: "v1",
	})
	require.NoError(t, err)

	// Hold an exclusive write transaction open on Factory.SQLDB (the sole Writer connection).
	tx, err := f.SQLDB.BeginTx(context.Background(), nil)
	require.NoError(t, err)
	_, err = tx.Exec("UPDATE compaction SET id = id WHERE name = 'nonexistent'")
	require.NoError(t, err)

	// Concurrent Get and List MUST succeed via the independent Reader Pool while Writer is busy!
	var wg sync.WaitGroup
	readErrs := make(chan error, 8)
	for range 4 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			got, err := cs.Get(ctx, "default", "obj-1")
			if err != nil {
				readErrs <- err
				return
			}
			if got.(*TestKind).Value != "v1" {
				readErrs <- assert.AnError
			}
		}()
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			list, err := cs.List(ctx, "default", storage.ListOptions{})
			if err != nil {
				readErrs <- err
				return
			}
			if len(list.(*TestKindList).Items) != 1 {
				readErrs <- assert.AnError
			}
		}()
	}
	wg.Wait()
	close(readErrs)
	for err := range readErrs {
		require.NoError(t, err, "reader pool reads must not block on writer transaction")
	}
	require.NoError(t, tx.Rollback())

	// Fault-injection compatibility: setting PRAGMA query_only = ON on Factory.SQLDB
	// must cause writes to fail while reads still succeed.
	_, err = f.SQLDB.Exec("PRAGMA query_only = ON")
	require.NoError(t, err)

	_, err = cs.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "obj-2",
			Namespace: "default",
			UID:       ktypes.UID("uid-obj-2"),
		},
	})
	require.Error(t, err, "writes must go through Factory.SQLDB and fail under PRAGMA query_only=ON")

	got, err := cs.Get(context.Background(), "default", "obj-1")
	require.NoError(t, err, "reads must still succeed under PRAGMA query_only=ON")
	assert.Equal(t, "v1", got.(*TestKind).Value)
}

type OtherTestKind struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Value             string `json:"value,omitempty"`
}

func (o *OtherTestKind) DeepCopyObject() runtime.Object {
	return &OtherTestKind{
		TypeMeta:   o.TypeMeta,
		ObjectMeta: *o.ObjectMeta.DeepCopy(),
		Value:      o.Value,
	}
}

func (*OtherTestKind) NamespaceScoped() bool { return true }

type OtherTestKindList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []OtherTestKind `json:"items"`
}

func (*OtherTestKindList) DeepCopyObject() runtime.Object { return &OtherTestKindList{} }

type ClusterTestKind struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Value             string `json:"value,omitempty"`
}

func (c *ClusterTestKind) DeepCopyObject() runtime.Object {
	return &ClusterTestKind{
		TypeMeta:   c.TypeMeta,
		ObjectMeta: *c.ObjectMeta.DeepCopy(),
		Value:      c.Value,
	}
}

func (*ClusterTestKind) NamespaceScoped() bool { return false }

type ClusterTestKindList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ClusterTestKind `json:"items"`
}

func (*ClusterTestKindList) DeepCopyObject() runtime.Object { return &ClusterTestKindList{} }

func newMultiKindTestScheme() *runtime.Scheme {
	s := newTestScheme()
	s.AddKnownTypes(testGVK.GroupVersion(),
		&OtherTestKind{}, &OtherTestKindList{},
		&ClusterTestKind{}, &ClusterTestKindList{},
	)
	return s
}

func TestStrategyDestroyDoesNotBreakSiblingStrategy(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite factory test")
	}

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "destroy-sibling.db")
	f, err := NewFactory(newMultiKindTestScheme(), dsn, WithDisableCompaction())
	require.NoError(t, err)
	t.Cleanup(f.Close)

	stratA, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	stratB, err := f.NewDBStrategy(&OtherTestKind{})
	require.NoError(t, err)

	_, err = stratA.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "a1", Namespace: "default", UID: "uid-a1"},
		Value:      "va1",
	})
	require.NoError(t, err)

	// Destroying stratA must NOT close Factory.SQLDB or break stratB.
	stratA.Destroy()
	stratA.Destroy() // idempotent

	_, err = stratB.Create(context.Background(), &OtherTestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "b1", Namespace: "default", UID: "uid-b1"},
		Value:      "vb1",
	})
	require.NoError(t, err)

	gotB, err := stratB.Get(context.Background(), "default", "b1")
	require.NoError(t, err)
	assert.Equal(t, "vb1", gotB.(*OtherTestKind).Value)
}

func TestDuplicateNewDBStrategySharesTableStateAndWakesWatch(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite factory test")
	}

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "dup-strategy.db")
	f, err := NewFactory(newTestScheme(), dsn, WithDisableCompaction())
	require.NoError(t, err)
	t.Cleanup(f.Close)

	handleA, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	handleB, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)

	watchCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events, err := handleB.Watch(watchCtx, "default", storage.ListOptions{})
	require.NoError(t, err)

	// Write via handle A must immediately wake watch on handle B (well under 500ms, not 2s poll).
	start := time.Now()
	_, err = handleA.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "shared-1", Namespace: "default", UID: "uid-shared-1"},
		Value:      "from-A",
	})
	require.NoError(t, err)

	select {
	case ev := <-events:
		assert.Equal(t, "shared-1", ev.Object.(*TestKind).Name)
		assert.Equal(t, "from-A", ev.Object.(*TestKind).Value)
		assert.Less(t, time.Since(start), 500*time.Millisecond, "write on handle A must wake watch on handle B immediately")
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for watch on handle B to receive write from handle A")
	}

	// Destroying handle A must NOT break handle B's watch or CRUD.
	handleA.Destroy()
	handleA.Destroy()

	_, err = handleB.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "shared-2", Namespace: "default", UID: "uid-shared-2"},
		Value:      "from-B",
	})
	require.NoError(t, err)

	select {
	case ev := <-events:
		assert.Equal(t, "shared-2", ev.Object.(*TestKind).Name)
	case <-time.After(1 * time.Second):
		t.Fatal("handle B watch broke after handle A was destroyed")
	}
}

func TestStrategyNamespaceScoped(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite factory test")
	}

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "scoper.db")
	f, err := NewFactory(newMultiKindTestScheme(), dsn, WithDisableCompaction())
	require.NoError(t, err)
	t.Cleanup(f.Close)

	nsStrat, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	clusterStrat, err := f.NewDBStrategy(&ClusterTestKind{})
	require.NoError(t, err)

	assert.True(t, nsStrat.(*Strategy).NamespaceScoped())
	assert.False(t, clusterStrat.(*Strategy).NamespaceScoped())
}

func TestSQLitePragmasAndBeginImmediate(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite pragma and BEGIN IMMEDIATE test")
	}

	t.Run("default safe pragmas and BEGIN IMMEDIATE on file DB", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "pragmas-default.db")
		f, err := NewFactory(newTestScheme(), "sqlite://"+dbPath, WithDisableCompaction())
		require.NoError(t, err)
		t.Cleanup(f.Close)

		var busyTimeout, cacheSize, tempStore int
		require.NoError(t, f.SQLDB.QueryRow("PRAGMA busy_timeout").Scan(&busyTimeout))
		require.NoError(t, f.SQLDB.QueryRow("PRAGMA cache_size").Scan(&cacheSize))
		require.NoError(t, f.SQLDB.QueryRow("PRAGMA temp_store").Scan(&tempStore))
		assert.Equal(t, 30000, busyTimeout, "default busy_timeout must be 30s (30000ms)")
		assert.Equal(t, -16000, cacheSize, "default cache_size must be -16000 (~16MB)")
		assert.Equal(t, 2, tempStore, "default temp_store must be MEMORY (2)")

		// Reader pool must also inherit busy_timeout, cache_size, temp_store.
		var rBusy, rCache, rTemp int
		require.NoError(t, f.readSQLDB.QueryRow("PRAGMA busy_timeout").Scan(&rBusy))
		require.NoError(t, f.readSQLDB.QueryRow("PRAGMA cache_size").Scan(&rCache))
		require.NoError(t, f.readSQLDB.QueryRow("PRAGMA temp_store").Scan(&rTemp))
		assert.Equal(t, 30000, rBusy)
		assert.Equal(t, -16000, rCache)
		assert.Equal(t, 2, rTemp)

		// Verify writer BeginTx acquires RESERVED write lock immediately (BEGIN IMMEDIATE),
		// not deferred: an independent connection with busy_timeout=0 trying BEGIN IMMEDIATE
		// must fail immediately with SQLITE_BUSY before any statement executes in tx.
		tx, err := f.SQLDB.BeginTx(context.Background(), nil)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()

		probeDB, err := sql.Open("sqlite", dbPath+"?_pragma=busy_timeout(0)")
		require.NoError(t, err)
		t.Cleanup(func() { _ = probeDB.Close() })

		_, probeErr := probeDB.Exec("BEGIN IMMEDIATE")
		require.Error(t, probeErr, "writer BeginTx must use BEGIN IMMEDIATE and hold write lock immediately")
	})

	t.Run("custom WithSQLitePragmas applies NORMAL synchronous and custom values", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "pragmas-custom.db")
		f, err := NewFactory(newTestScheme(), "sqlite://"+dbPath,
			WithDisableCompaction(),
			WithSQLitePragmas(SQLitePragmas{
				BusyTimeout:     10 * time.Second,
				CacheSizeKB:     -8000,
				TempStoreMemory: true,
				Synchronous:     "NORMAL",
			}),
		)
		require.NoError(t, err)
		t.Cleanup(f.Close)

		var busyTimeout, cacheSize, tempStore, synchronous int
		require.NoError(t, f.SQLDB.QueryRow("PRAGMA busy_timeout").Scan(&busyTimeout))
		require.NoError(t, f.SQLDB.QueryRow("PRAGMA cache_size").Scan(&cacheSize))
		require.NoError(t, f.SQLDB.QueryRow("PRAGMA temp_store").Scan(&tempStore))
		require.NoError(t, f.SQLDB.QueryRow("PRAGMA synchronous").Scan(&synchronous))
		assert.Equal(t, 10000, busyTimeout)
		assert.Equal(t, -8000, cacheSize)
		assert.Equal(t, 2, tempStore)
		assert.Equal(t, 1, synchronous, "PRAGMA synchronous = NORMAL maps to 1")
	})

	t.Run("unsafe or invalid Synchronous value is rejected", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "pragmas-invalid.db")
		_, err := NewFactory(newTestScheme(), "sqlite://"+dbPath,
			WithDisableCompaction(),
			WithSQLitePragmas(SQLitePragmas{Synchronous: "OFF"}),
		)
		require.Error(t, err)
	})

	t.Run(":memory: and PRAGMA query_only fault injection remain compatible with BEGIN IMMEDIATE", func(t *testing.T) {
		f, err := NewFactory(newTestScheme(), "sqlite://:memory:", WithDisableCompaction())
		require.NoError(t, err)
		t.Cleanup(f.Close)

		cs, err := f.NewDBStrategy(&TestKind{})
		require.NoError(t, err)
		_, err = cs.Create(context.Background(), &TestKind{
			ObjectMeta: metav1.ObjectMeta{Name: "m1", Namespace: "default", UID: "uid-m1"},
			Value:      "v1",
		})
		require.NoError(t, err)

		// Fault injection: PRAGMA query_only = ON on Factory.SQLDB blocks writes while reads succeed.
		_, err = f.SQLDB.Exec("PRAGMA query_only = ON")
		require.NoError(t, err)

		_, err = cs.Create(context.Background(), &TestKind{
			ObjectMeta: metav1.ObjectMeta{Name: "m2", Namespace: "default", UID: "uid-m2"},
		})
		require.Error(t, err)

		got, err := cs.Get(context.Background(), "default", "m1")
		require.NoError(t, err)
		assert.Equal(t, "v1", got.(*TestKind).Value)

		list, err := cs.List(context.Background(), "default", storage.ListOptions{})
		require.NoError(t, err)
		require.Len(t, list.(*TestKindList).Items, 1)
	})
}
