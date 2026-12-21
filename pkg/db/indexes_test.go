package db

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"
)

func TestDeclarativeFieldIndexesViaOptionAndEnsure(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite declarative index inspection test")
	}

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "indexes.db")
	f, err := NewFactory(
		newTestScheme(),
		dsn,
		WithDisableCompaction(),
		WithFieldIndexes("TestKind",
			FieldIndexSpec{
				Name:     "idx_testkind_ns_newval_live",
				Columns:  []string{"namespace", "spec.newValue", "id DESC"},
				LiveOnly: true,
			},
		),
	)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	_, err = f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)

	// Verify index declared via WithFieldIndexes exists with WHERE deleted = 0.
	var indexSQL string
	err = f.SQLDB.QueryRow(`SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'idx_testkind_ns_newval_live'`).Scan(&indexSQL)
	require.NoError(t, err)
	assert.Contains(t, strings.ToLower(indexSQL), "spec_newvalue")
	assert.Contains(t, strings.ToLower(indexSQL), "where deleted = 0")

	// EnsureFieldIndexes with auto-generated names + single/composite specs must be idempotent.
	specs := []FieldIndexSpec{
		{Columns: []string{"spec.otherValue"}},
		{Columns: []string{"namespace", "spec.otherValue", "id DESC"}, LiveOnly: true},
		{Name: "idx_testkind_ns_newval_live", Columns: []string{"namespace", "spec.newValue", "id DESC"}, LiveOnly: true},
	}
	require.NoError(t, f.EnsureFieldIndexes(context.Background(), &TestKind{}, specs))
	require.NoError(t, f.EnsureFieldIndexes(context.Background(), &TestKind{}, specs))

	// Reject unknown columns and invalid index names.
	err = f.EnsureFieldIndexes(context.Background(), &TestKind{}, []FieldIndexSpec{
		{Columns: []string{"nonexistent.column"}},
	})
	require.Error(t, err)

	err = f.EnsureFieldIndexes(context.Background(), &TestKind{}, []FieldIndexSpec{
		{Name: "bad; DROP TABLE testkind--", Columns: []string{"spec.newValue"}},
	})
	require.Error(t, err)
}

func TestQueryByFieldsLiveRowsOrderingAndKeysetPagination(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite QueryByFields test")
	}

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "querybyfields.db")
	f, err := NewFactory(
		newTestScheme(),
		dsn,
		WithDisableCompaction(),
		WithFieldIndexes("testkind",
			FieldIndexSpec{
				Name:     "idx_tk_ns_newval_id_live",
				Columns:  []string{"namespace", "spec.newValue", "id DESC"},
				LiveOnly: true,
			},
			FieldIndexSpec{
				Name:     "idx_tk_ns_other_id_live",
				Columns:  []string{"namespace", "spec.otherValue DESC", "id DESC"},
				LiveOnly: true,
			},
		),
	)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)

	ctx := context.Background()

	// Create 5 objects in ns-1 with spec.newValue = "group-a" and distinct spec.otherValue.
	created := make([]*TestKind, 0, 5)
	for i := 1; i <= 5; i++ {
		obj, err := s.Create(ctx, &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("item-%d", i),
				Namespace: "ns-1",
				UID:       ktypes.UID(fmt.Sprintf("uid-%d", i)),
			},
			Spec: struct {
				NewValue   string `json:"newValue,omitempty"`
				OtherValue string `json:"otherValue,omitempty"`
			}{
				NewValue:   "group-a",
				OtherValue: fmt.Sprintf("rank-%02d", i),
			},
			Value: fmt.Sprintf("v-%d", i),
		})
		require.NoError(t, err)
		created = append(created, obj.(*TestKind))
	}

	// Create 1 object in ns-2 with same spec.newValue = "group-a" (must be excluded by namespace filter).
	_, err = s.Create(ctx, &TestKind{
		ObjectMeta: metav1.ObjectMeta{Name: "other-ns", Namespace: "ns-2", UID: "uid-ns2"},
		Spec: struct {
			NewValue   string `json:"newValue,omitempty"`
			OtherValue string `json:"otherValue,omitempty"`
		}{NewValue: "group-a", OtherValue: "rank-99"},
	})
	require.NoError(t, err)

	// Update item-2 from group-a -> group-b (historical rev still has deleted=0 & group-a; MUST NOT match live group-a!).
	upd2 := created[1].DeepCopyObject().(*TestKind)
	upd2.Spec.NewValue = "group-b"
	_, err = s.Update(ctx, upd2)
	require.NoError(t, err)

	// Delete item-4 (historical rev still has deleted=0 & group-a; MUST NOT appear!).
	_, err = s.Delete(ctx, created[3].DeepCopyObject().(*TestKind))
	require.NoError(t, err)

	// Remaining live items in ns-1 with spec.newValue == "group-a": item-1 (id=1), item-3 (id=3), item-5 (id=5).
	// Paginate DESC by id with Limit=2 -> page1: [item-5, item-3], page2: [item-1].
	page1Obj, err := s.QueryByFields(ctx, FieldQueryOptions{
		Namespace: "ns-1",
		Equals:    map[string]string{"spec.newValue": "group-a"},
		Desc:      true,
		Limit:     2,
	})
	require.NoError(t, err)
	page1 := page1Obj.(*TestKindList)
	require.Len(t, page1.Items, 2)
	assert.Equal(t, "item-5", page1.Items[0].Name)
	assert.Equal(t, "item-3", page1.Items[1].Name)
	assert.NotEmpty(t, page1.ResourceVersion)

	afterID, err := strconv.ParseInt(page1.Items[1].ResourceVersion, 10, 64)
	require.NoError(t, err)

	page2Obj, err := s.QueryByFields(ctx, FieldQueryOptions{
		Namespace:     "ns-1",
		Equals:        map[string]string{"spec.newValue": "group-a"},
		Desc:          true,
		AfterRevision: afterID,
		Limit:         2,
	})
	require.NoError(t, err)
	page2 := page2Obj.(*TestKindList)
	require.Len(t, page2.Items, 1)
	assert.Equal(t, "item-1", page2.Items[0].Name)

	// Ascending pagination by id -> [item-1, item-3], then [item-5].
	asc1Obj, err := s.QueryByFields(ctx, FieldQueryOptions{
		Namespace: "ns-1",
		Equals:    map[string]string{"spec.newValue": "group-a"},
		Desc:      false,
		Limit:     2,
	})
	require.NoError(t, err)
	asc1 := asc1Obj.(*TestKindList)
	require.Len(t, asc1.Items, 2)
	assert.Equal(t, "item-1", asc1.Items[0].Name)
	assert.Equal(t, "item-3", asc1.Items[1].Name)

	ascAfterID, err := strconv.ParseInt(asc1.Items[1].ResourceVersion, 10, 64)
	require.NoError(t, err)
	asc2Obj, err := s.QueryByFields(ctx, FieldQueryOptions{
		Namespace:     "ns-1",
		Equals:        map[string]string{"spec.newValue": "group-a"},
		Desc:          false,
		AfterRevision: ascAfterID,
		Limit:         2,
	})
	require.NoError(t, err)
	asc2 := asc2Obj.(*TestKindList)
	require.Len(t, asc2.Items, 1)
	assert.Equal(t, "item-5", asc2.Items[0].Name)

	// Order by Projection Field ("spec.otherValue") DESC across all live rows in ns-1:
	// live items in ns-1 are item-5 (rank-05), item-3 (rank-03), item-2 (rank-02), item-1 (rank-01).
	ord1Obj, err := s.QueryByFields(ctx, FieldQueryOptions{
		Namespace: "ns-1",
		OrderBy:   "spec.otherValue",
		Desc:      true,
		Limit:     2,
	})
	require.NoError(t, err)
	ord1 := ord1Obj.(*TestKindList)
	require.Len(t, ord1.Items, 2)
	assert.Equal(t, "item-5", ord1.Items[0].Name)
	assert.Equal(t, "item-3", ord1.Items[1].Name)

	ordAfterID, err := strconv.ParseInt(ord1.Items[1].ResourceVersion, 10, 64)
	require.NoError(t, err)
	ord2Obj, err := s.QueryByFields(ctx, FieldQueryOptions{
		Namespace:     "ns-1",
		OrderBy:       "spec.otherValue",
		Desc:          true,
		AfterRevision: ordAfterID,
		Limit:         2,
	})
	require.NoError(t, err)
	ord2 := ord2Obj.(*TestKindList)
	require.Len(t, ord2.Items, 2)
	assert.Equal(t, "item-2", ord2.Items[0].Name)
	assert.Equal(t, "item-1", ord2.Items[1].Name)

	// Invalid field in Equals or OrderBy must return an error.
	_, err = s.QueryByFields(ctx, FieldQueryOptions{
		Equals: map[string]string{"spec.unknown": "x"},
	})
	require.Error(t, err)

	_, err = s.QueryByFields(ctx, FieldQueryOptions{
		OrderBy: "spec.unknown",
	})
	require.Error(t, err)

	// Verify SQLite uses the declared partial index for QueryByFields' outer live scan.
	planRows, err := f.SQLDB.Query(`EXPLAIN QUERY PLAN
		SELECT r.id FROM "testkind" AS r
		WHERE r.deleted = 0 AND r.namespace = 'ns-1' AND r.spec_newValue = 'group-a'
		  AND NOT EXISTS (SELECT 1 FROM "testkind" AS newer WHERE newer.namespace = r.namespace AND newer.name = r.name AND newer.id > r.id)
		ORDER BY r.id DESC LIMIT 2`)
	require.NoError(t, err)
	defer func() { _ = planRows.Close() }()
	var planDetails []string
	for planRows.Next() {
		var id, parent, notused int
		var detail string
		require.NoError(t, planRows.Scan(&id, &parent, &notused, &detail))
		planDetails = append(planDetails, detail)
	}
	require.NoError(t, planRows.Err())
	joinedPlan := strings.Join(planDetails, "\n")
	assert.Contains(t, joinedPlan, "idx_tk_ns_newval_id_live", "QueryByFields must leverage the declared partial index")
	assert.Contains(t, joinedPlan, "idx_testkind_ns_name_id", "NOT EXISTS check must use the composite (namespace, name, id DESC) index")
}

func TestQueryByFieldsCompactedCursorAndNullOrdering(t *testing.T) {
	if testIsPostgres() {
		t.Skip("SQLite QueryByFields cursor/NULL test")
	}

	dsn := "sqlite://" + filepath.Join(t.TempDir(), "querybyfields-cursor-null.db")
	f, err := NewFactory(newTestScheme(), dsn, WithDisableCompaction())
	require.NoError(t, err)
	t.Cleanup(f.Close)

	cs, err := f.NewDBStrategy(&TestKind{})
	require.NoError(t, err)
	s := cs.(*Strategy)
	ctx := context.Background()

	// Create 5 objects: item-1..item-5 with rank-01..rank-05.
	var created []*TestKind
	for i := 1; i <= 5; i++ {
		obj, err := s.Create(ctx, &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("item-%d", i),
				Namespace: "ns-1",
				UID:       ktypes.UID(fmt.Sprintf("uid-%d", i)),
			},
			Spec: struct {
				NewValue   string `json:"newValue,omitempty"`
				OtherValue string `json:"otherValue,omitempty"`
			}{
				NewValue:   "grp",
				OtherValue: fmt.Sprintf("rank-%02d", i),
			},
		})
		require.NoError(t, err)
		created = append(created, obj.(*TestKind))
	}

	// Simulate compaction/purge removing revision 3 (item-3).
	rev3, err := strconv.ParseInt(created[2].ResourceVersion, 10, 64)
	require.NoError(t, err)
	_, err = f.SQLDB.Exec(`DELETE FROM "testkind" WHERE id = $1`, rev3)
	require.NoError(t, err)

	// 1. OrderBy == "" / "id" with compacted AfterRevision MUST succeed without looking up row 3.
	byIDObj, err := s.QueryByFields(ctx, FieldQueryOptions{
		Namespace:     "ns-1",
		Desc:          true,
		AfterRevision: rev3,
		Limit:         10,
	})
	require.NoError(t, err)
	byID := byIDObj.(*TestKindList)
	require.Len(t, byID.Items, 2)
	assert.Equal(t, "item-2", byID.Items[0].Name)
	assert.Equal(t, "item-1", byID.Items[1].Name)

	// 2. Custom OrderBy with compacted AfterRevision and nil AfterValue MUST return an error
	// instead of silently restarting page 1!
	_, err = s.QueryByFields(ctx, FieldQueryOptions{
		Namespace:     "ns-1",
		OrderBy:       "spec.otherValue",
		Desc:          true,
		AfterRevision: rev3,
		Limit:         2,
	})
	require.Error(t, err, "missing/compacted cursor row without AfterValue must return an error instead of restarting page 1")

	// 3. Custom OrderBy with compacted AfterRevision and explicit AfterValue MUST continue cleanly!
	withValObj, err := s.QueryByFields(ctx, FieldQueryOptions{
		Namespace:     "ns-1",
		OrderBy:       "spec.otherValue",
		Desc:          true,
		AfterRevision: rev3,
		AfterValue:    "rank-03",
		Limit:         10,
	})
	require.NoError(t, err)
	withVal := withValObj.(*TestKindList)
	require.Len(t, withVal.Items, 2)
	assert.Equal(t, "item-2", withVal.Items[0].Name)
	assert.Equal(t, "item-1", withVal.Items[1].Name)

	// 4. NULL values in custom OrderBy column: set item-1 and item-4 spec_otherValue to SQL NULL.
	_, err = f.SQLDB.Exec(`UPDATE "testkind" SET spec_otherValue = NULL WHERE name IN ('item-1', 'item-4')`)
	require.NoError(t, err)

	// Paginate DESC with Limit=2 across remaining 4 live items:
	// Expected order (DESC NULLS LAST): item-5 (rank-05), item-2 (rank-02), item-4 (NULL, id=4), item-1 (NULL, id=1).
	var descNames []string
	var afterRev int64
	for {
		pageObj, err := s.QueryByFields(ctx, FieldQueryOptions{
			Namespace:     "ns-1",
			OrderBy:       "spec.otherValue",
			Desc:          true,
			AfterRevision: afterRev,
			Limit:         2,
		})
		require.NoError(t, err)
		page := pageObj.(*TestKindList)
		if len(page.Items) == 0 {
			break
		}
		for _, it := range page.Items {
			descNames = append(descNames, it.Name)
		}
		afterRev, err = strconv.ParseInt(page.Items[len(page.Items)-1].ResourceVersion, 10, 64)
		require.NoError(t, err)
	}
	assert.Equal(t, []string{"item-5", "item-2", "item-4", "item-1"}, descNames)

	// Paginate ASC with Limit=2 across remaining 4 live items:
	// Expected order (ASC NULLS FIRST): item-1 (NULL, id=1), item-4 (NULL, id=4), item-2 (rank-02), item-5 (rank-05).
	var ascNames []string
	afterRev = 0
	for {
		pageObj, err := s.QueryByFields(ctx, FieldQueryOptions{
			Namespace:     "ns-1",
			OrderBy:       "spec.otherValue",
			Desc:          false,
			AfterRevision: afterRev,
			Limit:         2,
		})
		require.NoError(t, err)
		page := pageObj.(*TestKindList)
		if len(page.Items) == 0 {
			break
		}
		for _, it := range page.Items {
			ascNames = append(ascNames, it.Name)
		}
		afterRev, err = strconv.ParseInt(page.Items[len(page.Items)-1].ResourceVersion, 10, 64)
		require.NoError(t, err)
	}
	assert.Equal(t, []string{"item-1", "item-4", "item-2", "item-5"}, ascNames)

	// 5. Typed integer column (previous_id, mixing integer and NULL values):
	// Update item-2 and item-5 so their latest revisions have non-NULL integer previous_id,
	// while item-1 and item-4 still have NULL previous_id.
	upd2 := created[1].DeepCopyObject().(*TestKind)
	upd2.Value = "u2"
	_, err = s.Update(ctx, upd2)
	require.NoError(t, err)
	upd5 := created[4].DeepCopyObject().(*TestKind)
	upd5.Value = "u5"
	_, err = s.Update(ctx, upd5)
	require.NoError(t, err)

	var intDescNames []string
	afterRev = 0
	for {
		pageObj, err := s.QueryByFields(ctx, FieldQueryOptions{
			Namespace:     "ns-1",
			OrderBy:       "previous_id",
			Desc:          true,
			AfterRevision: afterRev,
			Limit:         2,
		})
		require.NoError(t, err)
		page := pageObj.(*TestKindList)
		if len(page.Items) == 0 {
			break
		}
		for _, it := range page.Items {
			intDescNames = append(intDescNames, it.Name)
		}
		afterRev, err = strconv.ParseInt(page.Items[len(page.Items)-1].ResourceVersion, 10, 64)
		require.NoError(t, err)
	}
	// item-5 (previous_id=5), item-2 (previous_id=2), item-4 (previous_id=NULL, id=4), item-1 (previous_id=NULL, id=1)
	assert.Equal(t, []string{"item-5", "item-2", "item-4", "item-1"}, intDescNames)
}
