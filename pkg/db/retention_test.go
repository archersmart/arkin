package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/archersmart/arkin/pkg/db/statements"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
)

func TestRetentionPolicyPurgesExpiredLiveRowsAndInvalidatesReadCache(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite retention test")
	}

	metrics := NewAtomicMetrics()
	dsn := "sqlite://" + filepath.Join(t.TempDir(), "retention-basic.db")
	f, err := NewFactory(
		newTestScheme(),
		dsn,
		WithMetrics(metrics),
		WithReadCache(ReadCacheOptions{Enabled: true}),
		WithRetentionPolicy("TestKind", RetentionPolicy{
			MaxAge:   time.Hour,
			Interval: 25 * time.Millisecond,
		}),
	)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	now := time.Now().UTC()
	ctx := context.Background()

	// 2 expired live objects (2h old) + 2 fresh live objects (5m old).
	for i := range 2 {
		_, err := s.Create(ctx, &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:              fmt.Sprintf("expired-%d", i),
				Namespace:         "default",
				UID:               ktypes.UID(fmt.Sprintf("uid-exp-%d", i)),
				CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Hour)),
			},
			Value: "old-payload",
		})
		require.NoError(t, err)

		_, err = s.Create(ctx, &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:              fmt.Sprintf("fresh-%d", i),
				Namespace:         "default",
				UID:               ktypes.UID(fmt.Sprintf("uid-fresh-%d", i)),
				CreationTimestamp: metav1.NewTime(now.Add(-5 * time.Minute)),
			},
			Value: "new-payload",
		})
		require.NoError(t, err)
	}

	// Warm Read Cache so all 4 objects are cached before retention runs.
	initialList, err := s.List(ctx, "default", storage.ListOptions{})
	require.NoError(t, err)
	require.Len(t, initialList.(*TestKindList).Items, 4)

	// Wait for the unified compactor scheduler to purge expired objects and invalidate Read Cache.
	require.Eventually(t, func() bool {
		listObj, err := s.List(ctx, "default", storage.ListOptions{})
		if err != nil {
			return false
		}
		return len(listObj.(*TestKindList).Items) == 2
	}, 3*time.Second, 20*time.Millisecond, "retention must purge expired rows and invalidate Read Cache")

	// Expired items must be gone from both Read Cache and SQLite table.
	for i := range 2 {
		_, err := s.Get(ctx, "default", fmt.Sprintf("expired-%d", i))
		assert.True(t, apierrors.IsNotFound(err))
		got, err := s.Get(ctx, "default", fmt.Sprintf("fresh-%d", i))
		require.NoError(t, err)
		assert.Equal(t, "new-payload", got.(*TestKind).Value)
	}

	var physicalRows int
	require.NoError(t, f.SQLDB.QueryRow(`SELECT COUNT(*) FROM "testkind"`).Scan(&physicalRows))
	assert.Equal(t, 2, physicalRows, "expired rows must be physically purged from SQL table")

	snap := metrics.Snapshot()
	assert.GreaterOrEqual(t, snap.CompactionRevisionsPurged, int64(2))
	assert.Greater(t, snap.CompactionBytesReclaimed, int64(0))
}

func TestRetentionPolicyMinKeepPerKeyFloorAndFastTombstonePurge(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite retention MinKeepPerKey test")
	}

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "retention-floor.db")
	f, err := NewFactory(
		newTestScheme(),
		dsn,
		WithRetentionPolicy("testkind", RetentionPolicy{
			MaxAge:        time.Hour,
			MinKeepPerKey: 3,
			KeyField:      "spec.newValue",
			Interval:      25 * time.Millisecond,
		}),
	)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	now := time.Now().UTC()
	ctx := context.Background()

	// Group ws-a: 6 expired live objects (a-1 oldest ... a-6 newest). Floor=3 must keep a-4, a-5, a-6.
	for i := 1; i <= 6; i++ {
		_, err := s.Create(ctx, &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:              fmt.Sprintf("a-%d", i),
				Namespace:         "default",
				UID:               ktypes.UID(fmt.Sprintf("uid-a-%d", i)),
				CreationTimestamp: metav1.NewTime(now.Add(-time.Duration(7-i)*time.Hour - 30*time.Minute)),
			},
			Spec: struct {
				NewValue   string `json:"newValue,omitempty"`
				OtherValue string `json:"otherValue,omitempty"`
			}{NewValue: "ws-a"},
			Value: fmt.Sprintf("va-%d", i),
		})
		require.NoError(t, err)
	}

	// Group ws-b: 2 expired live objects (below floor=3, so both must survive).
	for i := 1; i <= 2; i++ {
		_, err := s.Create(ctx, &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:              fmt.Sprintf("b-%d", i),
				Namespace:         "default",
				UID:               ktypes.UID(fmt.Sprintf("uid-b-%d", i)),
				CreationTimestamp: metav1.NewTime(now.Add(-5 * time.Hour)),
			},
			Spec: struct {
				NewValue   string `json:"newValue,omitempty"`
				OtherValue string `json:"otherValue,omitempty"`
			}{NewValue: "ws-b"},
			Value: fmt.Sprintf("vb-%d", i),
		})
		require.NoError(t, err)
	}

	// Group ws-a: 2 expired tombstones (must be physically purged and must NOT consume the live floor).
	for i := 1; i <= 2; i++ {
		created, err := s.Create(ctx, &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:              fmt.Sprintf("tomb-%d", i),
				Namespace:         "default",
				UID:               ktypes.UID(fmt.Sprintf("uid-tomb-%d", i)),
				CreationTimestamp: metav1.NewTime(now.Add(-4 * time.Hour)),
			},
			Spec: struct {
				NewValue   string `json:"newValue,omitempty"`
				OtherValue string `json:"otherValue,omitempty"`
			}{NewValue: "ws-a"},
		})
		require.NoError(t, err)

		delObj := created.DeepCopyObject().(*TestKind)
		delTime := metav1.NewTime(now.Add(-2 * time.Hour))
		delObj.SetDeletionTimestamp(&delTime)
		_, err = s.Delete(ctx, delObj)
		require.NoError(t, err)
	}

	// Wait until table physically has only the 5 surviving rows (a-4, a-5, a-6, b-1, b-2).
	require.Eventually(t, func() bool {
		var cnt int
		if err := f.SQLDB.QueryRow(`SELECT COUNT(*) FROM "testkind"`).Scan(&cnt); err != nil {
			return false
		}
		return cnt == 5
	}, 3*time.Second, 20*time.Millisecond, "retention must purge 3 oldest ws-a live rows and 2 tombstones while preserving floor")

	listObj, err := s.List(ctx, "default", storage.ListOptions{})
	require.NoError(t, err)
	var names []string
	for _, item := range listObj.(*TestKindList).Items {
		names = append(names, item.Name)
	}
	assert.ElementsMatch(t, []string{"a-4", "a-5", "a-6", "b-1", "b-2"}, names)
}

func TestRetentionPolicyPreservesRevisionMonotonicityOnFullPurge(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite retention monotonicity test")
	}

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "retention-mono.db")
	f, err := NewFactory(
		newTestScheme(),
		dsn,
		WithRetentionPolicy("testkind", RetentionPolicy{
			MaxAge:   time.Hour,
			Interval: 25 * time.Millisecond,
		}),
	)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	now := time.Now().UTC()
	ctx := context.Background()

	var maxRev int64
	for i := 1; i <= 3; i++ {
		obj, err := s.Create(ctx, &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:              fmt.Sprintf("old-%d", i),
				Namespace:         "default",
				UID:               ktypes.UID(fmt.Sprintf("uid-old-%d", i)),
				CreationTimestamp: metav1.NewTime(now.Add(-3 * time.Hour)),
			},
			Value: "v",
		})
		require.NoError(t, err)
		rv, err := strconv.ParseInt(obj.GetResourceVersion(), 10, 64)
		require.NoError(t, err)
		if rv > maxRev {
			maxRev = rv
		}
	}
	assert.Equal(t, int64(3), maxRev)

	// Wait until retention empties the table completely.
	require.Eventually(t, func() bool {
		var cnt int
		if err := f.SQLDB.QueryRow(`SELECT COUNT(*) FROM "testkind"`).Scan(&cnt); err != nil {
			return false
		}
		return cnt == 0
	}, 3*time.Second, 20*time.Millisecond)

	// Next Create MUST receive a Revision Number strictly greater than maxRev (never reset to 1).
	fresh, err := s.Create(ctx, &TestKind{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "after-purge",
			Namespace:         "default",
			UID:               "uid-after-purge",
			CreationTimestamp: metav1.NewTime(now),
		},
		Value: "fresh",
	})
	require.NoError(t, err)
	freshRev, err := strconv.ParseInt(fresh.GetResourceVersion(), 10, 64)
	require.NoError(t, err)
	assert.Greater(t, freshRev, maxRev, "Revision Number must stay strictly monotonic after retention empties table")
}

func TestRetentionPolicyRunsOnIdleTableAndValidatesKeyField(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite retention idle-table test")
	}

	t.Run("invalid KeyField returns error", func(t *testing.T) {
		f, err := NewFactory(
			newTestScheme(),
			"sqlite://"+filepath.Join(t.TempDir(), "retention-badkey.db"),
			WithDisableCompaction(),
			WithRetentionPolicy("testkind", RetentionPolicy{
				MaxAge:        time.Hour,
				MinKeepPerKey: 2,
				KeyField:      "spec.doesNotExist",
			}),
		)
		require.NoError(t, err)
		t.Cleanup(f.Close)

		_, err = f.NewDBStrategy(&TestKind{})
		require.Error(t, err)
	})

	t.Run("runs even when table dirty flag is 0", func(t *testing.T) {
		f, err := NewFactory(
			newTestScheme(),
			"sqlite://"+filepath.Join(t.TempDir(), "retention-idle.db"),
			WithRetentionPolicy("testkind", RetentionPolicy{
				MaxAge:   time.Hour,
				Interval: 25 * time.Millisecond,
			}),
		)
		require.NoError(t, err)
		t.Cleanup(f.Close)

		cs, err := f.NewDBStrategy(&TestKind{})
		require.NoError(t, err)
		s := cs.(*Strategy)

		_, err = s.Create(context.Background(), &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "idle-old",
				Namespace:         "default",
				UID:               "uid-idle-old",
				CreationTimestamp: metav1.NewTime(time.Now().UTC().Add(-2 * time.Hour)),
			},
		})
		require.NoError(t, err)

		// Explicitly clear dirty flag to simulate an idle table that had no recent writes.
		s.engine.dirty.Store(compactionClean)

		require.Eventually(t, func() bool {
			_, err := s.Get(context.Background(), "default", "idle-old")
			return apierrors.IsNotFound(err)
		}, 3*time.Second, 20*time.Millisecond, "retention must still run on idle tables when Interval elapses")
	})
}

func TestRetentionTombstoneMaxAgeOnlyPurge(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite TombstoneMaxAge-only retention test")
	}

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "retention-tombstone-only.db")
	f, err := NewFactory(
		newTestScheme(),
		dsn,
		WithRetentionPolicy("testkind", RetentionPolicy{
			TombstoneMaxAge: time.Hour,
			Interval:        25 * time.Millisecond,
		}),
	)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	now := time.Now().UTC()
	ctx := context.Background()

	// Very old live object (48h old): must NEVER be purged because MaxAge == 0.
	_, err = s.Create(ctx, &TestKind{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "old-live",
			Namespace:         "default",
			UID:               "uid-old-live",
			CreationTimestamp: metav1.NewTime(now.Add(-48 * time.Hour)),
		},
		Value: "keep-live",
	})
	require.NoError(t, err)

	// Old tombstone (deleted 2h ago): must be physically purged.
	oldTomb, err := s.Create(ctx, &TestKind{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "old-tomb",
			Namespace:         "default",
			UID:               "uid-old-tomb",
			CreationTimestamp: metav1.NewTime(now.Add(-5 * time.Hour)),
		},
	})
	require.NoError(t, err)
	oldTombDel := oldTomb.DeepCopyObject().(*TestKind)
	delOld := metav1.NewTime(now.Add(-2 * time.Hour))
	oldTombDel.SetDeletionTimestamp(&delOld)
	_, err = s.Delete(ctx, oldTombDel)
	require.NoError(t, err)

	// Fresh tombstone (deleted 5m ago): must survive TombstoneMaxAge (1h).
	freshTomb, err := s.Create(ctx, &TestKind{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "fresh-tomb",
			Namespace:         "default",
			UID:               "uid-fresh-tomb",
			CreationTimestamp: metav1.NewTime(now.Add(-5 * time.Hour)),
		},
	})
	require.NoError(t, err)
	freshTombDel := freshTomb.DeepCopyObject().(*TestKind)
	delFresh := metav1.NewTime(now.Add(-5 * time.Minute))
	freshTombDel.SetDeletionTimestamp(&delFresh)
	_, err = s.Delete(ctx, freshTombDel)
	require.NoError(t, err)

	// Wait until old-tomb rows are physically purged.
	require.Eventually(t, func() bool {
		var oldTombRows int
		if err := f.SQLDB.QueryRow(`SELECT COUNT(*) FROM "testkind" WHERE name = 'old-tomb'`).Scan(&oldTombRows); err != nil {
			return false
		}
		return oldTombRows == 0
	}, 3*time.Second, 20*time.Millisecond, "expired tombstone must be physically purged under TombstoneMaxAge-only policy")

	// Live object and fresh tombstone must remain intact.
	gotLive, err := s.Get(ctx, "default", "old-live")
	require.NoError(t, err)
	assert.Equal(t, "keep-live", gotLive.(*TestKind).Value)

	var freshTombRows int
	require.NoError(t, f.SQLDB.QueryRow(`SELECT COUNT(*) FROM "testkind" WHERE name = 'fresh-tomb'`).Scan(&freshTombRows))
	assert.Greater(t, freshTombRows, 0, "fresh tombstone must not be purged before TombstoneMaxAge")
}

func TestRetentionLivePurgeNotifiesActiveWatcherWith410Gone(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite retention active watcher 410 test")
	}

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "retention-watch-410.db")
	f, err := NewFactory(
		newTestScheme(),
		dsn,
		WithDisableCompaction(),
		WithRetentionPolicy("testkind", RetentionPolicy{
			MaxAge:   time.Hour,
			Interval: time.Hour,
		}),
	)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	now := time.Now().UTC()
	ctx := context.Background()

	// Seed 1 expired live object + 1 fresh live object.
	_, err = s.Create(ctx, &TestKind{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "exp-watch",
			Namespace:         "default",
			UID:               "uid-exp-watch",
			CreationTimestamp: metav1.NewTime(now.Add(-3 * time.Hour)),
		},
		Value: "old",
	})
	require.NoError(t, err)

	fresh, err := s.Create(ctx, &TestKind{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "fresh-watch",
			Namespace:         "default",
			UID:               "uid-fresh-watch",
			CreationTimestamp: metav1.NewTime(now.Add(-5 * time.Minute)),
		},
		Value: "new",
	})
	require.NoError(t, err)

	// Active watcher starts caught up at the latest Revision Number (after receiving initial list).
	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()
	w, err := s.Watch(watchCtx, "default", storage.ListOptions{
		ResourceVersion: fresh.GetResourceVersion(),
	})
	require.NoError(t, err)

	// Allow watcher goroutine to park on ring buffer.
	time.Sleep(30 * time.Millisecond)

	// Trigger retention pass directly: purges exp-watch, advances compaction watermark,
	// resets engine ring, and calls broadcastChange().
	purged, _, err := s.engine.runRetentionPass(ctx, now)
	require.NoError(t, err)
	require.Equal(t, int64(1), purged)

	// Active watcher MUST wake up promptly and receive a 410 Gone (Expired) watch.Error
	// so it re-lists instead of retaining the purged live resource forever.
	select {
	case ev, ok := <-w:
		require.True(t, ok, "watch channel closed before delivering 410 Gone error")
		assert.Equal(t, watch.Error, ev.Type)
		status, ok := ev.Object.(*metav1.Status)
		require.True(t, ok, "expected *metav1.Status on watch.Error, got %T", ev.Object)
		assert.Equal(t, int32(410), status.Code)
		assert.Equal(t, metav1.StatusReasonExpired, status.Reason)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for active watcher to receive 410 Gone after live retention purge")
	}

	// Re-listing after 410 Gone returns only fresh-watch and a valid RV for a new Watch.
	listObj, err := s.List(ctx, "default", storage.ListOptions{})
	require.NoError(t, err)
	list := listObj.(*TestKindList)
	require.Len(t, list.Items, 1)
	assert.Equal(t, "fresh-watch", list.Items[0].Name)

	resyncCtx, cancelResync := context.WithCancel(ctx)
	defer cancelResync()
	_, err = s.Watch(resyncCtx, "default", storage.ListOptions{
		ResourceVersion: list.ResourceVersion,
	})
	require.NoError(t, err)
}

type fakePostgresRetentionState struct {
	mu    sync.Mutex
	execs []string
}

type fakePostgresRetentionConnector struct {
	state *fakePostgresRetentionState
}

func (c fakePostgresRetentionConnector) Connect(context.Context) (driver.Conn, error) {
	return &fakePostgresRetentionConn{state: c.state}, nil
}

func (c fakePostgresRetentionConnector) Driver() driver.Driver { return nil }

type fakePostgresRetentionConn struct {
	state *fakePostgresRetentionState
}

func (c *fakePostgresRetentionConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (c *fakePostgresRetentionConn) Close() error                        { return nil }
func (c *fakePostgresRetentionConn) Begin() (driver.Tx, error)           { return &fakeRetentionTx{}, nil }
func (c *fakePostgresRetentionConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return &fakeRetentionTx{}, nil
}

type fakeRetentionTx struct{}

func (t *fakeRetentionTx) Commit() error   { return nil }
func (t *fakeRetentionTx) Rollback() error { return nil }

func (c *fakePostgresRetentionConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	c.state.execs = append(c.state.execs, query)
	c.state.mu.Unlock()
	return driver.RowsAffected(1), nil
}

func (c *fakePostgresRetentionConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(query, "row_number() OVER") {
		return &fakeRetentionScanRows{
			rows: [][]driver.Value{
				{int64(1), "default", "old-1", int64(0), []byte(`{"metadata":{"creationTimestamp":"2020-01-01T00:00:00Z"}}`), "default"},
			},
		}, nil
	}
	return &fakeRetentionScanRows{
		rows: [][]driver.Value{{int64(0)}},
	}, nil
}

type fakeRetentionScanRows struct {
	rows [][]driver.Value
	idx  int
}

func (r *fakeRetentionScanRows) Columns() []string {
	if len(r.rows) > 0 && len(r.rows[0]) == 6 {
		return []string{"id", "namespace", "name", "deleted", "value", "key"}
	}
	return []string{"val"}
}
func (r *fakeRetentionScanRows) Close() error { return nil }
func (r *fakeRetentionScanRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

func TestRetentionPostgresAcquiresTableLockBeforeDeleteAndWatermark(t *testing.T) {
	state := &fakePostgresRetentionState{}
	sqlDB := sql.OpenDB(fakePostgresRetentionConnector{state: state})
	t.Cleanup(func() { _ = sqlDB.Close() })

	rs, err := newRetentionState(RetentionPolicy{MaxAge: time.Hour}, nil, time.Minute)
	require.NoError(t, err)

	te := &tableEngine{
		tableName: "events",
		dialect:   postgresDialectInstance,
		db: db{
			sqlDB:     sqlDB,
			readSQLDB: sqlDB,
			stmt:      statements.New("events", nil, true),
			dialect:   postgresDialectInstance,
		},
		ring:      newWatchRing(16),
		broadcast: make(chan struct{}),
		retention: rs,
	}

	purged, _, err := te.runRetentionPass(context.Background(), time.Now().UTC())
	require.NoError(t, err)
	require.Equal(t, int64(1), purged)

	require.GreaterOrEqual(t, len(state.execs), 3)
	assert.Contains(t, state.execs[0], `LOCK TABLE "events" IN EXCLUSIVE MODE`, "Postgres retention must acquire table lock first inside tx")
	assert.Contains(t, state.execs[1], `DELETE FROM "events"`)
	assert.Contains(t, state.execs[2], `INSERT INTO compaction`)
}
