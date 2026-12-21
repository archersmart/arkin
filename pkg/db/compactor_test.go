package db

import (
	"context"
	"database/sql"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kotel "github.com/archersmart/arkin/pkg/otel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

func TestCompactionStripsHistoricalCreatedValue(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite compaction value stripping test")
	}

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "compact-strip.db")
	f, err := NewFactory(newTestScheme(), dsn, WithDisableCompaction())
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	largePayload := strings.Repeat("A", 4096)
	created, err := s.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "obj-1", Namespace: "default", UID: "uid-1"},
		Value:      largePayload,
	})
	require.NoError(t, err)

	// Create a second object that is NEVER updated (its created=1 row is rn=1 and must stay intact).
	_, err = s.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "solo", Namespace: "default", UID: "uid-solo"},
		Value:      "solo-live-value",
	})
	require.NoError(t, err)

	// Update obj-1 twice (id=3 and id=4).
	upd1 := created.DeepCopyObject().(*TestKind)
	upd1.Value = "updated-v2"
	upd1Res, err := s.Update(context.Background(), upd1)
	require.NoError(t, err)

	upd2 := upd1Res.DeepCopyObject().(*TestKind)
	upd2.Value = "updated-v3"
	_, err = s.Update(context.Background(), upd2)
	require.NoError(t, err)

	// Tick 1 advances compaction watermark to 4; Tick 2 deletes id=3 and strips value on id=1.
	_, err = s.engine.db.compact(context.Background())
	require.NoError(t, err)
	deleted, err := s.engine.db.compact(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(1), deleted, "intermediate revision id=3 should be deleted")

	// Row 1 (historical created=1) MUST remain for UNIQUE(name, namespace, created) but have value=''.
	var row1Created int
	var row1Value string
	require.NoError(t, f.SQLDB.QueryRow(`SELECT created, value FROM "testkind" WHERE id = 1`).Scan(&row1Created, &row1Value))
	assert.Equal(t, 1, row1Created)
	assert.Equal(t, "", row1Value, "compacted historical created=1 row must have value stripped to empty string")

	// Row 2 (solo, never updated, rn=1) MUST retain its full JSON value.
	var soloValue string
	require.NoError(t, f.SQLDB.QueryRow(`SELECT value FROM "testkind" WHERE id = 2`).Scan(&soloValue))
	assert.Contains(t, soloValue, "solo-live-value")

	// Row 4 (obj-1 latest revision) MUST retain its full JSON value and be readable via Get.
	got, err := s.Get(context.Background(), "default", "obj-1")
	require.NoError(t, err)
	assert.Equal(t, "updated-v3", got.(*TestKind).Value)

	// UNIQUE(name, namespace, created) constraint MUST still reject duplicate Create!
	_, err = s.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "obj-1", Namespace: "default", UID: "uid-dup"},
		Value:      "dup",
	})
	assert.True(t, apierrors.IsAlreadyExists(err), "UNIQUE(name, namespace, created) must stay intact after value stripping")
}

func TestCompactorSkipsIdleTablesAndCompactsDirtyTables(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite idle-table skip test")
	}

	base, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err)
	drv := base.Driver()
	_ = base.Close()

	var (
		execsMu  sync.Mutex
		execs    []string
		txBegins atomic.Int64
	)
	dsn := filepath.Join(t.TempDir(), "compactor-idle.db")
	sqlDB := sql.OpenDB(countingConnector{
		drv:      drv,
		dsn:      dsn,
		execsMu:  &execsMu,
		execs:    &execs,
		txBegins: &txBegins,
	})
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })

	resetCounts := func() {
		execsMu.Lock()
		execs = nil
		execsMu.Unlock()
		txBegins.Store(0)
	}
	getExecs := func() []string {
		execsMu.Lock()
		defer execsMu.Unlock()
		out := make([]string, len(execs))
		copy(out, execs)
		return out
	}

	scheme := newMultiKindTestScheme()
	tkFields := (&TestKind{}).FieldNames()
	teIdle, err := newTableEngine(context.Background(), tableEngineConfig{
		sqlDB:           sqlDB,
		readSQLDB:       sqlDB,
		gvk:             testGVK,
		objTemplate:     &TestKind{},
		objListTemplate: &TestKindList{},
		tableName:       "idle_table",
		fieldNames:      tkFields,
		ringSize:        defaultWatchRingSize,
	})
	require.NoError(t, err)
	teDirty, err := newTableEngine(context.Background(), tableEngineConfig{
		sqlDB:           sqlDB,
		readSQLDB:       sqlDB,
		gvk:             testGVK,
		objTemplate:     &TestKind{},
		objListTemplate: &TestKindList{},
		tableName:       "dirty_table",
		fieldNames:      tkFields,
		ringSize:        defaultWatchRingSize,
		compactionReady: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		teIdle.Close()
		teDirty.Close()
	})

	c := newCompactor(sqliteDialectInstance, time.Minute)
	c.Register(teIdle)
	c.Register(teDirty)

	// 1. Both tables are initially idle -> RunOnce executes ZERO SQL statements and ZERO write transactions!
	resetCounts()
	c.RunOnce(context.Background())
	assert.Empty(t, getExecs(), "idle tables must execute 0 compaction SQL statements")
	assert.Equal(t, int64(0), txBegins.Load(), "idle tables must execute 0 compaction write transactions")

	// 2. Write (Create + Update) ONLY to dirty_table via Strategy handle.
	dirtyStrat := newStrategyHandle(teDirty, scheme, nil)
	created, err := dirtyStrat.Create(context.Background(), &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "d1", Namespace: "default", UID: "uid-d1"},
		Value:      "initial-big-value",
	})
	require.NoError(t, err)
	upd := created.DeepCopyObject().(*TestKind)
	upd.Value = "second-value"
	_, err = dirtyStrat.Update(context.Background(), upd)
	require.NoError(t, err)

	// Tick 1 (dirty 2 -> 1): compacts dirty_table and advances watermark, NEVER touches idle_table.
	resetCounts()
	c.RunOnce(context.Background())
	tick1Execs := getExecs()
	require.NotEmpty(t, tick1Execs)
	for _, q := range tick1Execs {
		assert.NotContains(t, q, "idle_table", "idle_table must never be touched by compactor")
	}

	// Tick 2 (dirty 1 -> 0): strips historical created=1 row value on dirty_table, NEVER touches idle_table.
	resetCounts()
	c.RunOnce(context.Background())
	tick2Execs := getExecs()
	require.NotEmpty(t, tick2Execs)
	for _, q := range tick2Execs {
		assert.NotContains(t, q, "idle_table", "idle_table must never be touched by compactor")
	}

	var strippedVal string
	require.NoError(t, sqlDB.QueryRow(`SELECT value FROM "dirty_table" WHERE id = 1`).Scan(&strippedVal))
	assert.Equal(t, "", strippedVal, "dirty_table created=1 row must be stripped after tick 2")

	// Tick 3 (both tables now clean/idle): ZERO SQL statements and ZERO write transactions!
	resetCounts()
	c.RunOnce(context.Background())
	assert.Empty(t, getExecs(), "once compacted, quiet table must skip compaction with 0 SQL statements")
	assert.Equal(t, int64(0), txBegins.Load(), "once compacted, quiet table must skip compaction with 0 write transactions")
}

func TestFactoryUnifiedCompactorSchedulerAndDisableOption(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite unified compactor test")
	}

	t.Run("disabled compactor spawns no scheduler", func(t *testing.T) {
		dsn := "sqlite://" + filepath.Join(t.TempDir(), "no-compact.db")
		f, err := NewFactory(newMultiKindTestScheme(), dsn, WithDisableCompaction())
		require.NoError(t, err)
		t.Cleanup(f.Close)
		assert.Nil(t, f.compactor)
	})

	t.Run("single unified scheduler compacts multiple tables without goroutine-per-table", func(t *testing.T) {
		dsn := "sqlite://" + filepath.Join(t.TempDir(), "unified-compact.db")
		f, err := NewFactory(newMultiKindTestScheme(), dsn, WithCompactionInterval(25*time.Millisecond))
		require.NoError(t, err)
		require.NotNil(t, f.compactor)

		// Register 3 different kinds (plus a duplicate of TestKind) and measure goroutine delta.
		runtime.GC()
		beforeG := runtime.NumGoroutine()

		s1, err := f.NewDBStrategy(&TestKind{})
		require.NoError(t, err)
		s1Dup, err := f.NewDBStrategy(&TestKind{})
		require.NoError(t, err)
		_, err = f.NewDBStrategy(&OtherTestKind{})
		require.NoError(t, err)
		_, err = f.NewDBStrategy(&ClusterTestKind{})
		require.NoError(t, err)

		runtime.GC()
		afterG := runtime.NumGoroutine()
		assert.LessOrEqual(t, afterG-beforeG, 1, "registering 4 strategies on Factory must spawn 0 per-table compaction goroutines")

		// Create + Update on s1; unified scheduler should automatically strip row 1 value within a few ticks.
		obj, err := s1.Create(context.Background(), &TestKind{
			ObjectMeta: metav1.ObjectMeta{Name: "auto-1", Namespace: "default", UID: "uid-auto-1"},
			Value:      "old-payload",
		})
		require.NoError(t, err)
		upd := obj.DeepCopyObject().(*TestKind)
		upd.Value = "new-payload"
		_, err = s1Dup.Update(context.Background(), upd)
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			var v string
			if err := f.SQLDB.QueryRow(`SELECT value FROM "testkind" WHERE id = 1`).Scan(&v); err != nil {
				return false
			}
			return v == ""
		}, 2*time.Second, 20*time.Millisecond, "unified Factory compactor should strip historical created=1 row")

		// Closing Factory must stop unified compactor cleanly.
		f.Close()
	})
}

func TestGuardedTracingZeroAllocsWhenOff(t *testing.T) {
	prev := kotel.CurrentLevel()
	kotel.SetLevel(kotel.LevelOff)
	t.Cleanup(func() { kotel.SetLevel(prev) })

	bg := context.Background()
	allocs := testing.AllocsPerRun(100, func() {
		if kotel.Enabled(bg, kotel.LevelBasic) {
			t.Fatal("expected tracing to be disabled")
		}
		if kotel.Enabled(bg, kotel.LevelVerbose) {
			t.Fatal("expected verbose tracing to be disabled")
		}
	})
	assert.Equal(t, float64(0), allocs, "guarded tracing checks must allocate 0 bytes when tracing is off")

	// Also ensure watch.Event guard helper compiles and stays zero-overhead.
	ch := make(chan watch.Event, 1)
	assert.True(t, sendWatchEvent(bg, ch, watch.Event{Type: watch.Bookmark}))
}

type fakeMaintainedTable struct {
	name          string
	needsCompact  bool
	hasRetention  bool
	retentionDue  bool
	compactCalls  int
	retentionRuns int
}

func (f *fakeMaintainedTable) TableName() string     { return f.name }
func (f *fakeMaintainedTable) NeedsCompaction() bool { return f.needsCompact }
func (f *fakeMaintainedTable) CompactStep(context.Context) bool {
	f.compactCalls++
	f.needsCompact = false
	return true
}
func (f *fakeMaintainedTable) HasRetention() bool { return f.hasRetention }
func (f *fakeMaintainedTable) RetentionNextDue(now time.Time) (time.Time, bool) {
	if !f.hasRetention {
		return time.Time{}, false
	}
	return now.Add(time.Minute), true
}
func (f *fakeMaintainedTable) RetentionIsDue(time.Time) bool { return f.retentionDue }
func (f *fakeMaintainedTable) RunRetention(context.Context, time.Time) bool {
	f.retentionRuns++
	f.retentionDue = false
	return true
}

func TestCompactorMaintainedTableSeam(t *testing.T) {
	idle := &fakeMaintainedTable{name: "idle"}
	dirty := &fakeMaintainedTable{name: "dirty", needsCompact: true}
	retDue := &fakeMaintainedTable{name: "ret", hasRetention: true, retentionDue: true}

	c := newCompactor(sqliteDialectInstance, time.Minute)
	c.Register(idle)
	c.Register(dirty)
	c.Register(retDue)

	c.RunOnce(context.Background())
	c.runDueRetention(context.Background(), time.Now())
	assert.Equal(t, 0, idle.compactCalls)
	assert.Equal(t, 0, idle.retentionRuns)
	assert.Equal(t, 1, dirty.compactCalls)
	assert.Equal(t, 1, retDue.retentionRuns)
}
