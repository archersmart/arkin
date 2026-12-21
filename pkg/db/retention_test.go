package db

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"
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
	assert.GreaterOrEqual(t, snap.CompactionRowsPurged, int64(2))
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
		s.state.dirty.Store(0)

		require.Eventually(t, func() bool {
			_, err := s.Get(context.Background(), "default", "idle-old")
			return apierrors.IsNotFound(err)
		}, 3*time.Second, 20*time.Millisecond, "retention must still run on idle tables when Interval elapses")
	})
}
