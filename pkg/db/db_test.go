package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	stderrors "errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/archersmart/arkin/pkg/db/statements"
	_ "github.com/glebarez/go-sqlite"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/storage"
)

const (
	host     = "localhost"
	port     = 5432
	user     = "knowledge"
	password = "knowledge"
	dbname   = "knowledge"
)

func newDatabase(t *testing.T) *db {
	t.Helper()

	extraFields := []string{"field.selector"}

	sqldb, lock := newSQLDB(t)
	_, err := sqldb.ExecContext(context.Background(), "DROP TABLE IF EXISTS recordstest")
	require.NoError(t, err)
	s := &db{
		sqlDB: sqldb,
		stmt:  statements.New("recordstest", extraFields, lock),
		gvk:   testGVK,
	}
	require.NoError(t, s.migrate(context.Background(), extraFields, extraFields))
	_, err = sqldb.Exec("DELETE FROM compaction WHERE name = 'recordstest'")
	require.NoError(t, err)
	insertRows(t, s)
	_, err = sqldb.Exec("INSERT INTO compaction(name, id) values('recordstest', 1) ON CONFLICT(name) DO UPDATE SET id = 1")
	require.NoError(t, err)

	// Migrating a second time should succeed, drop the indexes because we don't need them.
	require.NoError(t, s.migrate(context.Background(), extraFields, nil))
	return s
}

func newSQLDB(t *testing.T) (*sql.DB, bool) {
	t.Helper()

	var (
		err  error
		lock bool
		db   *sql.DB
	)
	if os.Getenv("KINM_TEST_DB") == "postgres" {
		lock = true
		psqlInfo := fmt.Sprintf("host=%s port=%d user=%s "+
			"password=%s dbname=%s sslmode=disable",
			host, port, user, password, dbname)
		db, err = sql.Open("pgx", psqlInfo)
	} else {
		db, err = sql.Open("sqlite", "otto.db")
		db.SetMaxOpenConns(1)
	}
	if err != nil {
		log.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})

	err = db.Ping()
	if err != nil {
		t.Fatal(err)
	}

	return db, lock
}

func TestMigrate(t *testing.T) {
	_ = newDatabase(t)
}

func insertRows(t *testing.T, s *db) {
	t.Helper()

	id, err := s.insert(context.Background(), record{
		name:      "test",
		namespace: "default",
		created:   1,
		vals:      []any{"selector1"},
		value:     []byte("value1"),
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), id)

	id, err = s.insert(context.Background(), record{
		name:       "test",
		namespace:  "default",
		previousID: &id,
		vals:       []any{"selector2"},
		value:      []byte("value2"),
	})

	require.NoError(t, err)
	assert.Equal(t, int64(2), id)

	id, err = s.insert(context.Background(), record{
		name:       "test",
		namespace:  "default",
		previousID: &id,
		vals:       []any{"selector3"},
		value:      []byte("value3"),
	})

	require.NoError(t, err)
	assert.Equal(t, int64(3), id)
}

func TestInsert(t *testing.T) {
	s := newDatabase(t)

	_, records, err := s.list(context.Background(), nil, nil, 1, false, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 1)

	assert.Equal(t, int16(1), records[0].created)

	_, records, err = s.list(context.Background(), nil, nil, 1, true, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 2)

	assert.Equal(t, int16(0), records[0].created)
	assert.Equal(t, int16(0), records[1].created)
}

func TestAlreadyExists(t *testing.T) {
	s := newDatabase(t)

	_, err := s.insert(context.Background(), record{
		name:      "test",
		namespace: "default",
		created:   1,
		value:     []byte("value1"),
	})
	require.Error(t, err)
	assert.True(t, apierrors.IsAlreadyExists(err))
}

func TestGet(t *testing.T) {
	s := newDatabase(t)

	rec, err := s.get(context.Background(), "default", "test")
	require.NoError(t, err)
	assert.Equal(t, "test", rec.name)
	assert.Equal(t, "default", rec.namespace)
	assert.Equal(t, int64(3), rec.id)
	assert.Equal(t, int64(2), *rec.previousID)
}

func TestGetNotFound(t *testing.T) {
	s := newDatabase(t)

	_, err := s.get(context.Background(), "not_found", "default")
	assert.True(t, apierrors.IsNotFound(err))

	_, err = s.get(context.Background(), "deleted", "default")
	assert.True(t, apierrors.IsNotFound(err))
}

func ptr[T any](v T) *T {
	return &v
}

func TestCompactionError(t *testing.T) {
	s := newDatabase(t)

	meta, records, err := s.list(context.Background(), ptr("default"), nil, 0, false, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 1)

	assert.Equal(t, int64(3), meta.ListID)
	assert.Equal(t, int64(1), meta.CompactionID)

	_, err = s.sqlDB.Exec("UPDATE compaction SET id = 3 WHERE name = 'recordstest'")
	require.NoError(t, err)

	meta, records, err = s.list(context.Background(), ptr("default"), nil, 0, false, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 1)

	assert.Equal(t, int64(3), meta.ListID)
	assert.Equal(t, int64(3), meta.CompactionID)

	_, _, err = s.list(context.Background(), ptr("default"), nil, 2, false, 0, 0, nil)
	assert.True(t, apierrors.IsResourceExpired(err))

	// Watch (after=true) with rev < CompactionID must return 410 Gone even when rows exist after rev.
	_, _, err = s.list(context.Background(), ptr("default"), nil, 1, true, 0, 0, nil)
	assert.True(t, apierrors.IsResourceExpired(err), "watch with matching rows before watermark must return 410 Gone")

	// Watch (after=true) with rev < CompactionID and empty result set must also return 410 Gone.
	_, _, err = s.list(context.Background(), ptr("no-such-ns"), nil, 2, true, 0, 0, nil)
	assert.True(t, apierrors.IsResourceExpired(err), "empty watch before watermark must return 410 Gone")

	// Historical List (after=false) with rev < CompactionID and empty result set must also return 410 Gone.
	_, _, err = s.list(context.Background(), ptr("no-such-ns"), nil, 2, false, 0, 0, nil)
	assert.True(t, apierrors.IsResourceExpired(err), "empty historical list before watermark must return 410 Gone")

	// Exact watermark boundary rev == CompactionID must succeed for both List and Watch.
	meta, records, err = s.list(context.Background(), ptr("default"), nil, 3, false, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 1)
	assert.Equal(t, int64(3), meta.ListID)

	meta, records, err = s.list(context.Background(), ptr("default"), nil, 3, true, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 0)
	assert.Equal(t, int64(3), meta.ListID)
}

func TestList(t *testing.T) {
	s := newDatabase(t)

	meta, records, err := s.list(context.Background(), ptr("default"), nil, 0, false, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 1)

	assert.Equal(t, int64(3), meta.ListID)
	assert.Equal(t, int64(1), meta.CompactionID)

	meta, records, err = s.list(context.Background(), ptr("not_default"), nil, 0, false, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 0)

	assert.Equal(t, int64(3), meta.ListID)
	assert.Equal(t, int64(1), meta.CompactionID)

	meta, records, err = s.list(context.Background(), nil, nil, 0, false, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 1)

	assert.Equal(t, int64(3), records[0].id)
	assert.Equal(t, []byte("value3"), records[0].value)
	assert.Equal(t, int64(3), meta.ListID)
	assert.Equal(t, int64(1), meta.CompactionID)

	meta, records, err = s.list(context.Background(), nil, nil, 2, false, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 1)

	assert.Equal(t, int64(2), records[0].id)
	assert.Equal(t, []byte("value2"), records[0].value)
	assert.Equal(t, int64(2), meta.ListID)
	assert.Equal(t, int64(1), meta.CompactionID)

	meta, records, err = s.list(context.Background(), nil, nil, 0, false, 0, 0, fields.SelectorFromSet(map[string]string{"field.selector": "selector3"}))
	require.NoError(t, err)
	assert.Len(t, records, 1)

	assert.Equal(t, int64(3), records[0].id)
	assert.Equal(t, []byte("value3"), records[0].value)
	assert.Equal(t, int64(3), meta.ListID)
	assert.Equal(t, int64(1), meta.CompactionID)

	meta, records, err = s.list(context.Background(), nil, nil, 0, false, 0, 0, fields.SelectorFromSet(map[string]string{"field.selector": "selector2"}))
	require.NoError(t, err)
	assert.Len(t, records, 0)
}

func TestListAfter(t *testing.T) {
	s := newDatabase(t)

	meta, records, err := s.list(context.Background(), ptr("default"), nil, 1, true, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 2)

	assert.Equal(t, []byte("value2"), records[0].value)
	assert.Equal(t, []byte("value3"), records[1].value)

	assert.Equal(t, int64(3), meta.ListID)
	assert.Equal(t, int64(1), meta.CompactionID)

	meta, records, err = s.list(context.Background(), ptr("default"), nil, 1, true, 0, 0, fields.SelectorFromSet(map[string]string{"field.selector": "selector2"}))
	require.NoError(t, err)
	assert.Len(t, records, 1)

	assert.Equal(t, []byte("value2"), records[0].value)

	assert.Equal(t, int64(3), meta.ListID)
	assert.Equal(t, int64(1), meta.CompactionID)
}

func TestDelete(t *testing.T) {
	s := newDatabase(t)

	r, err := s.get(context.Background(), "default", "test")
	require.NoError(t, err)

	id := r.id
	r.previousID = &id
	r.id = 0

	id, err = s.delete(context.Background(), *r)
	require.NoError(t, err)

	assert.Equal(t, int64(4), id)

	_, records, err := s.list(context.Background(), ptr("default"), ptr("test"), 0, false, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 0)

	_, err = s.get(context.Background(), "default", "test")
	assert.True(t, apierrors.IsNotFound(err))

	_, err = s.sqlDB.ExecContext(context.Background(), "DELETE FROM compaction WHERE name = 'recordstest'")
	require.NoError(t, err)

	_, records, err = s.list(context.Background(), &r.namespace, &r.name, id-1, false, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 1)
	assert.True(t, records[0].created == 0)

	_, records, err = s.list(context.Background(), &r.namespace, &r.name, 1, false, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 1)
	assert.True(t, records[0].created == 1)

	_, records, err = s.list(context.Background(), &r.namespace, &r.name, 1, true, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 3)

	assert.Equal(t, []byte("value2"), records[0].value)
	assert.False(t, records[0].deleted == 1)

	assert.Equal(t, []byte("value3"), records[1].value)
	assert.False(t, records[1].deleted == 1)

	assert.Equal(t, []byte("value3"), records[2].value)
	assert.True(t, records[2].deleted == 1)

	_, err = s.insert(context.Background(), record{
		name:      "test",
		namespace: "default",
		created:   1,
	})
	require.NoError(t, err)
}

func TestCompaction(t *testing.T) {
	s := newDatabase(t)

	test2ID, err := s.insert(context.Background(), record{
		name:    "test2",
		value:   []byte("value1"),
		created: 1,
	})
	require.NoError(t, err)

	test3ID, err := s.insert(context.Background(), record{
		name:    "test3",
		value:   []byte("value1"),
		created: 1,
	})
	require.NoError(t, err)

	_, err = s.insert(context.Background(), record{
		name:       "test2",
		value:      []byte("value2"),
		previousID: &test2ID,
	})
	require.NoError(t, err)

	test3ID, err = s.insert(context.Background(), record{
		name:       "test3",
		value:      []byte("value2"),
		previousID: &test3ID,
	})
	require.NoError(t, err)

	_, err = s.delete(context.Background(), record{
		name:       "test3",
		value:      []byte("value3"),
		previousID: &test3ID,
	})
	require.NoError(t, err)

	_, records, err := s.list(context.Background(), nil, nil, 1, true, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 7)

	deleted, err := s.compact(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(0), deleted)

	deleted, err = s.compact(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(4), deleted)

	var count int64
	err = s.sqlDB.QueryRow("SELECT count(*) FROM recordstest").Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, int64(4), count)

	_, records, err = s.list(context.Background(), nil, nil, 8, false, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 2)

	assert.Equal(t, int64(3), records[0].id)
	assert.Equal(t, "test", records[0].name)
	assert.Equal(t, []byte("value3"), records[0].value)

	assert.Equal(t, int64(6), records[1].id)
	assert.Equal(t, "test2", records[1].name)
	assert.Equal(t, []byte("value2"), records[1].value)
}

func TestCompactionGreaterThan500Records(t *testing.T) {
	s := newDatabase(t)

	// Create 550 other records with created = 1 for all of them.
	for i := range 550 {
		_, err := s.insert(context.Background(), record{
			// Use a hyphen to not conflict with other names.
			name:    fmt.Sprintf("test-%d", i),
			value:   []byte("value"),
			created: 1,
		})
		require.NoError(t, err)
	}

	test2ID, err := s.insert(context.Background(), record{
		name:    "test2",
		value:   []byte("value1"),
		created: 1,
	})
	require.NoError(t, err)

	test3ID, err := s.insert(context.Background(), record{
		name:    "test3",
		value:   []byte("value1"),
		created: 1,
	})
	require.NoError(t, err)

	_, err = s.insert(context.Background(), record{
		name:       "test2",
		value:      []byte("value2"),
		previousID: &test2ID,
	})
	require.NoError(t, err)

	test3ID, err = s.insert(context.Background(), record{
		name:       "test3",
		value:      []byte("value2"),
		previousID: &test3ID,
	})
	require.NoError(t, err)

	_, err = s.delete(context.Background(), record{
		name:       "test3",
		value:      []byte("value3"),
		previousID: &test3ID,
	})
	require.NoError(t, err)

	_, records, err := s.list(context.Background(), nil, nil, 1, true, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 557)

	deleted, err := s.compact(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(0), deleted)

	deleted, err = s.compact(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(4), deleted)

	var count int64
	err = s.sqlDB.QueryRow("SELECT count(*) FROM recordstest").Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, int64(554), count)

	_, records, err = s.list(context.Background(), nil, nil, 558, false, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 552)

	assert.Equal(t, int64(3), records[0].id)
	assert.Equal(t, "test", records[0].name)
	assert.Equal(t, []byte("value3"), records[0].value)

	assert.Equal(t, int64(556), records[551].id)
	assert.Equal(t, "test2", records[551].name)
	assert.Equal(t, []byte("value2"), records[551].value)
}

func TestCompactionCreatedGap(t *testing.T) {
	s := newDatabase(t)

	_, records, err := s.list(context.Background(), ptr("default"), ptr("test"), 0, true, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 3)

	deleted, err := s.compact(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(0), deleted)

	deleted, err = s.compact(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(1), deleted)

	_, err = s.delete(context.Background(), record{
		namespace:  "default",
		name:       "test",
		value:      []byte("value3"),
		previousID: ptr(int64(3)),
	})
	require.NoError(t, err)

	deleted, err = s.compact(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(1), deleted)

	deleted, err = s.compact(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(2), deleted)

	_, records, err = s.list(context.Background(), ptr("default"), ptr("test"), 0, true, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 0)
}

func TestCompactionMiddleGap(t *testing.T) {
	s := newDatabase(t)

	_, err := s.insert(context.Background(), record{
		name:       "test",
		namespace:  "default",
		previousID: ptr(int64(3)),
		vals:       []any{"selector4"},
		value:      []byte("value4"),
	})
	require.NoError(t, err)

	_, records, err := s.list(context.Background(), ptr("default"), ptr("test"), 0, true, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 4)

	_, err = s.sqlDB.Exec("DELETE FROM recordstest WHERE id = 3")
	require.NoError(t, err)

	deleted, err := s.compact(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(0), deleted)

	deleted, err = s.compact(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(1), deleted)

	_, err = s.delete(context.Background(), record{
		namespace:  "default",
		name:       "test",
		value:      []byte("value3"),
		previousID: ptr(int64(4)),
	})
	require.NoError(t, err)

	deleted, err = s.compact(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(1), deleted)

	deleted, err = s.compact(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(2), deleted)

	_, records, err = s.list(context.Background(), ptr("default"), ptr("test"), 0, true, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 0)
}

func TestCompactionDanglingRecord(t *testing.T) {
	s := newDatabase(t)

	_, records, err := s.list(context.Background(), ptr("default"), ptr("test"), 0, true, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 3)

	deleted, err := s.compact(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(0), deleted)

	_, err = s.sqlDB.Exec("DELETE FROM recordstest WHERE id > 1")
	require.NoError(t, err)

	_, err = s.sqlDB.Exec("UPDATE recordstest SET created = NULL")
	require.NoError(t, err)

	deleted, err = s.compact(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(1), deleted)

	_, records, err = s.list(context.Background(), ptr("default"), ptr("test"), 0, true, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, records, 0)
}

func TestConflict(t *testing.T) {
	s := newDatabase(t)
	_, err := s.insert(context.Background(), record{
		name:       "test",
		namespace:  "default",
		previousID: ptr(int64(1)),
		value:      []byte("value"),
	})
	assert.True(t, apierrors.IsConflict(err))
}

func TestUIDMatch(t *testing.T) {
	s := newDatabase(t)
	_, err := s.insert(context.Background(), record{
		name:       "test",
		namespace:  "default",
		previousID: ptr(int64(3)),
		uid:        "uid",
		value:      []byte("value"),
	})
	require.NotNil(t, err)
	assert.Equal(t, `StorageError: invalid object, Code: 4, Key: test, ResourceVersion: 0, AdditionalErrorMsg: Precondition failed: UID in precondition: , UID in object meta: uid`, err.Error())
	_, ok := err.(*storage.StorageError)
	assert.True(t, ok)
}

func TestMonotonicRevisionAfterEmptyCompaction(t *testing.T) {
	s := newDatabase(t)

	// Delete the only object (id=3 -> tombstone id=4).
	deletedID, err := s.delete(context.Background(), record{
		namespace:  "default",
		name:       "test",
		value:      []byte("value3"),
		previousID: ptr(int64(3)),
	})
	require.NoError(t, err)
	assert.Equal(t, int64(4), deletedID)

	// Compact until the table is completely empty.
	for range 3 {
		_, err = s.compact(context.Background())
		require.NoError(t, err)
	}

	var rowCount int64
	require.NoError(t, s.sqlDB.QueryRow("SELECT count(*) FROM recordstest").Scan(&rowCount))
	require.Equal(t, int64(0), rowCount)

	// Watermark must not regress even when the table is empty.
	meta, err := s.getTableMeta(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(4), meta.CompactionID)
	assert.Equal(t, int64(4), meta.ListID)

	// Next insert must receive a revision strictly greater than the previous deleted revision.
	nextID, err := s.insert(context.Background(), record{
		name:      "test-recreated",
		namespace: "default",
		created:   1,
		value:     []byte("value-new"),
	})
	require.NoError(t, err)
	assert.Greater(t, nextID, deletedID)
	assert.Equal(t, int64(5), nextID)
}

type errRowsConnector struct {
	err error
}

func (c errRowsConnector) Connect(context.Context) (driver.Conn, error) {
	return errRowsConn{err: c.err}, nil
}

func (c errRowsConnector) Driver() driver.Driver { return nil }

type errRowsConn struct{ err error }

func (c errRowsConn) Prepare(string) (driver.Stmt, error) { return errRowsStmt{err: c.err}, nil }
func (c errRowsConn) Close() error                        { return nil }
func (c errRowsConn) Begin() (driver.Tx, error)           { return errRowsTx{}, nil }
func (c errRowsConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return errRowsTx{}, nil
}
func (c errRowsConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &errRows{err: c.err}, nil
}

type errRowsStmt struct{ err error }

func (s errRowsStmt) Close() error                               { return nil }
func (s errRowsStmt) NumInput() int                              { return -1 }
func (s errRowsStmt) Exec([]driver.Value) (driver.Result, error) { return nil, nil }
func (s errRowsStmt) Query([]driver.Value) (driver.Rows, error)  { return &errRows{err: s.err}, nil }
func (s errRowsStmt) QueryContext(context.Context, []driver.NamedValue) (driver.Rows, error) {
	return &errRows{err: s.err}, nil
}

type errRowsTx struct{}

func (errRowsTx) Commit() error   { return nil }
func (errRowsTx) Rollback() error { return nil }

type errRows struct {
	yielded bool
	err     error
}

func (r *errRows) Columns() []string {
	return []string{"max_id", "compaction_id", "id", "name", "namespace", "previous_id", "uid", "created", "deleted", "value"}
}
func (r *errRows) Close() error { return nil }
func (r *errRows) Next(dest []driver.Value) error {
	if !r.yielded {
		r.yielded = true
		dest[0] = int64(2)
		dest[1] = int64(1)
		dest[2] = int64(1)
		dest[3] = "obj1"
		dest[4] = "default"
		dest[5] = nil
		dest[6] = "uid-1"
		dest[7] = int64(1)
		dest[8] = int64(0)
		dest[9] = `{"name":"obj1"}`
		return nil
	}
	return r.err
}

func TestDoListChecksRowsErr(t *testing.T) {
	streamErr := stderrors.New("simulated stream read error")
	sqlDB := sql.OpenDB(errRowsConnector{err: streamErr})
	t.Cleanup(func() { _ = sqlDB.Close() })

	s := &db{
		sqlDB: sqlDB,
		stmt:  statements.New("recordstest", nil, false),
		gvk:   testGVK,
	}

	_, _, err := s.list(context.Background(), nil, nil, 0, false, 0, 0, nil)
	require.ErrorIs(t, err, streamErr)
}

func TestListFieldSelectorOperators(t *testing.T) {
	s := newDatabase(t)

	_, err := s.insert(context.Background(), record{
		name:      "obj-a",
		namespace: "default",
		created:   1,
		vals:      []any{"selector-a"},
		value:     []byte("val-a"),
	})
	require.NoError(t, err)

	_, err = s.insert(context.Background(), record{
		name:      "obj-b",
		namespace: "default",
		created:   1,
		vals:      []any{"selector-b"},
		value:     []byte("val-b"),
	})
	require.NoError(t, err)

	// NotEquals must return all non-matching objects rather than an empty set.
	sel, err := fields.ParseSelector("field.selector!=selector-a")
	require.NoError(t, err)
	_, records, err := s.list(context.Background(), ptr("default"), nil, 0, false, 0, 0, sel)
	require.NoError(t, err)
	names := make([]string, 0, len(records))
	for _, r := range records {
		names = append(names, r.name)
	}
	assert.Equal(t, []string{"test", "obj-b"}, names)

	// DoubleEquals must match the exact value.
	sel, err = fields.ParseSelector("field.selector==selector-b")
	require.NoError(t, err)
	_, records, err = s.list(context.Background(), ptr("default"), nil, 0, false, 0, 0, sel)
	require.NoError(t, err)
	require.Len(t, records, 1)
	assert.Equal(t, "obj-b", records[0].name)

	// Multiple NotEquals requirements on the same field must both apply.
	sel, err = fields.ParseSelector("field.selector!=selector-a,field.selector!=selector3")
	require.NoError(t, err)
	_, records, err = s.list(context.Background(), ptr("default"), nil, 0, false, 0, 0, sel)
	require.NoError(t, err)
	require.Len(t, records, 1)
	assert.Equal(t, "obj-b", records[0].name)

	// NotEquals must also work for listafter (Watch path).
	sel, err = fields.ParseSelector("field.selector!=selector-a")
	require.NoError(t, err)
	_, records, err = s.list(context.Background(), ptr("default"), nil, 3, true, 0, 0, sel)
	require.NoError(t, err)
	require.Len(t, records, 1)
	assert.Equal(t, "obj-b", records[0].name)
}

func TestGetDeletedDoesNotResurrectAndEmptyNamespace(t *testing.T) {
	s := newDatabase(t)

	// Delete "default"/"test" (id=3 -> tombstone id=4).
	_, err := s.delete(context.Background(), record{
		namespace:  "default",
		name:       "test",
		value:      []byte("value3"),
		previousID: ptr(int64(3)),
	})
	require.NoError(t, err)

	// Must return NotFound rather than resurrecting id=3.
	_, err = s.get(context.Background(), "default", "test")
	assert.True(t, apierrors.IsNotFound(err))

	// Empty-namespace (cluster-scoped) record must be found via dedicated get path.
	cid, err := s.insert(context.Background(), record{
		namespace: "",
		name:      "cluster-obj",
		created:   1,
		value:     []byte("cluster-v1"),
	})
	require.NoError(t, err)

	rec, err := s.get(context.Background(), "", "cluster-obj")
	require.NoError(t, err)
	assert.Equal(t, cid, rec.id)
	assert.Equal(t, []byte("cluster-v1"), rec.value)

	// Deleting cluster-scoped record must not resurrect previous revision.
	_, err = s.delete(context.Background(), record{
		namespace:  "",
		name:       "cluster-obj",
		value:      []byte("cluster-v1"),
		previousID: &cid,
	})
	require.NoError(t, err)
	_, err = s.get(context.Background(), "", "cluster-obj")
	assert.True(t, apierrors.IsNotFound(err))

	// Cross-namespace fallback: when ns-a/shared is deleted and ns-b/shared is alive,
	// get("", "shared") must find ns-b/shared without resurrecting ns-a/shared.
	nsAID, err := s.insert(context.Background(), record{
		namespace: "ns-a",
		name:      "shared",
		created:   1,
		value:     []byte("ns-a-v1"),
	})
	require.NoError(t, err)
	nsBID, err := s.insert(context.Background(), record{
		namespace: "ns-b",
		name:      "shared",
		created:   1,
		value:     []byte("ns-b-v1"),
	})
	require.NoError(t, err)
	_, err = s.delete(context.Background(), record{
		namespace:  "ns-a",
		name:       "shared",
		value:      []byte("ns-a-v1"),
		previousID: &nsAID,
	})
	require.NoError(t, err)

	rec, err = s.get(context.Background(), "", "shared")
	require.NoError(t, err)
	assert.Equal(t, nsBID, rec.id)
	assert.Equal(t, "ns-b", rec.namespace)
}

func explainSQLitePlan(t *testing.T, sqlDB *sql.DB, query string, args ...any) string {
	t.Helper()
	rows, err := sqlDB.Query("EXPLAIN QUERY PLAN "+query, args...)
	require.NoError(t, err)
	defer rows.Close()

	var lines []string
	for rows.Next() {
		var id, parent, notused int
		var detail string
		require.NoError(t, rows.Scan(&id, &parent, &notused, &detail))
		lines = append(lines, detail)
	}
	require.NoError(t, rows.Err())
	return fmt.Sprintf("%v", lines)
}

func TestExplainQueryPlanUsesCompositeIndex(t *testing.T) {
	if os.Getenv("KINM_TEST_DB") == "postgres" {
		t.Skip("SQLite EXPLAIN QUERY PLAN test")
	}

	s := newDatabase(t)

	getPlan := explainSQLitePlan(t, s.sqlDB, s.stmt.GetSQL(), "default", "test")
	assert.Contains(t, getPlan, "USING INDEX idx_recordstest_ns_name_id")
	assert.NotContains(t, getPlan, "SCAN recordstest")

	listSQL := s.stmt.BuildListSQL(statements.ListQuerySpec{HasNamespace: true})
	listPlan := explainSQLitePlan(t, s.sqlDB, listSQL, "default")
	assert.Contains(t, listPlan, "USING INDEX idx_recordstest_ns_name_id")
	assert.NotContains(t, listPlan, "SCAN recordstest")

	listByNameSQL := s.stmt.BuildListSQL(statements.ListQuerySpec{HasNamespace: true, HasName: true})
	listByNamePlan := explainSQLitePlan(t, s.sqlDB, listByNameSQL, "default", "test")
	assert.Contains(t, listByNamePlan, "USING INDEX idx_recordstest_ns_name_id")
	assert.NotContains(t, listByNamePlan, "SCAN recordstest")
}

type countingConnector struct {
	drv      driver.Driver
	dsn      string
	queries  *atomic.Int64
	prepares *atomic.Int64
	execsMu  *sync.Mutex
	execs    *[]string
	txBegins *atomic.Int64
}

func (c countingConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := c.drv.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &countingConn{
		Conn:     conn,
		queries:  c.queries,
		prepares: c.prepares,
		execsMu:  c.execsMu,
		execs:    c.execs,
		txBegins: c.txBegins,
	}, nil
}

func (c countingConnector) Driver() driver.Driver { return c.drv }

type countingConn struct {
	driver.Conn
	queries  *atomic.Int64
	prepares *atomic.Int64
	execsMu  *sync.Mutex
	execs    *[]string
	txBegins *atomic.Int64
}

func (c *countingConn) recordExec(query string) {
	if c.execsMu != nil && c.execs != nil {
		c.execsMu.Lock()
		*c.execs = append(*c.execs, query)
		c.execsMu.Unlock()
	}
}

func (c *countingConn) Prepare(query string) (driver.Stmt, error) {
	if c.prepares != nil {
		c.prepares.Add(1)
	}
	st, err := c.Conn.Prepare(query)
	if err != nil {
		return nil, err
	}
	return &countingStmt{Stmt: st, queries: c.queries, query: query, onExec: c.recordExec}, nil
}

func (c *countingConn) Begin() (driver.Tx, error) {
	if c.txBegins != nil {
		c.txBegins.Add(1)
	}
	return c.Conn.Begin()
}

func (c *countingConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if c.txBegins != nil {
		c.txBegins.Add(1)
	}
	if btx, ok := c.Conn.(driver.ConnBeginTx); ok {
		return btx.BeginTx(ctx, opts)
	}
	return c.Conn.Begin()
}

func (c *countingConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if c.queries != nil {
		c.queries.Add(1)
	}
	if qc, ok := c.Conn.(driver.QueryerContext); ok {
		return qc.QueryContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func (c *countingConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.recordExec(query)
	if ec, ok := c.Conn.(driver.ExecerContext); ok {
		return ec.ExecContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

type countingStmt struct {
	driver.Stmt
	queries *atomic.Int64
	query   string
	onExec  func(string)
}

func (s *countingStmt) Query(args []driver.Value) (driver.Rows, error) {
	if s.queries != nil {
		s.queries.Add(1)
	}
	return s.Stmt.Query(args)
}

func (s *countingStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if s.queries != nil {
		s.queries.Add(1)
	}
	if qc, ok := s.Stmt.(driver.StmtQueryContext); ok {
		return qc.QueryContext(ctx, args)
	}
	vals := make([]driver.Value, len(args))
	for i, a := range args {
		vals[i] = a.Value
	}
	return s.Stmt.Query(vals)
}

func (s *countingStmt) Exec(args []driver.Value) (driver.Result, error) {
	if s.onExec != nil {
		s.onExec(s.query)
	}
	return s.Stmt.Exec(args)
}

func (s *countingStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if s.onExec != nil {
		s.onExec(s.query)
	}
	if ec, ok := s.Stmt.(driver.StmtExecContext); ok {
		return ec.ExecContext(ctx, args)
	}
	vals := make([]driver.Value, len(args))
	for i, a := range args {
		vals[i] = a.Value
	}
	return s.Stmt.Exec(vals)
}

func openCountingSQLiteDB(t *testing.T) (*sql.DB, *atomic.Int64, *atomic.Int64) {
	t.Helper()
	base, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err)
	drv := base.Driver()
	_ = base.Close()

	var queries, prepares atomic.Int64
	dsn := filepath.Join(t.TempDir(), "counting.db")
	sqlDB := sql.OpenDB(countingConnector{
		drv:      drv,
		dsn:      dsn,
		queries:  &queries,
		prepares: &prepares,
	})
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	return sqlDB, &queries, &prepares
}

func TestPreparedStatementCacheReuseAndTeardown(t *testing.T) {
	if os.Getenv("KINM_TEST_DB") == "postgres" {
		t.Skip("SQLite counting driver test")
	}

	sqlDB, _, prepares := openCountingSQLiteDB(t)
	s := &db{
		sqlDB: sqlDB,
		stmt:  statements.New("cachetest", nil, false),
		gvk:   testGVK,
	}
	require.NoError(t, s.migrate(context.Background(), nil, nil))

	for i := range 5 {
		_, err := s.insert(context.Background(), record{
			name:      fmt.Sprintf("item-%d", i),
			namespace: "default",
			created:   1,
			value:     []byte(fmt.Sprintf("val-%d", i)),
		})
		require.NoError(t, err)
	}

	// Warm up cached prepared statements for get and parameterized-limit list.
	_, err := s.get(context.Background(), "default", "item-0")
	require.NoError(t, err)
	_, _, err = s.list(context.Background(), ptr("default"), nil, 0, false, 0, 1, nil)
	require.NoError(t, err)

	preparesBefore := prepares.Load()

	// Repeated gets and lists with DIFFERENT limit values must reuse cached statements (0 new prepares).
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 10 {
				rec, err := s.get(context.Background(), "default", fmt.Sprintf("item-%d", (id+i)%5))
				assert.NoError(t, err)
				if rec != nil {
					assert.Equal(t, "default", rec.namespace)
				}
				_, _, err = s.list(context.Background(), ptr("default"), nil, 0, false, 0, int64((i%4)+1), nil)
				assert.NoError(t, err)
			}
		}(g)
	}
	wg.Wait()

	assert.Equal(t, preparesBefore, prepares.Load(), "warm get/list with varying LIMIT should prepare 0 new statements")

	// Teardown must cleanly close all cached statements.
	s.closeStmts()
}

func TestAdaptiveListIterAvoidsNPlusOne(t *testing.T) {
	if os.Getenv("KINM_TEST_DB") == "postgres" {
		t.Skip("SQLite counting driver test")
	}

	sqlDB, queries, _ := openCountingSQLiteDB(t)
	scheme := runtime.NewScheme()
	scheme.AddKnownTypes(testGVK.GroupVersion(), &TestKind{}, &TestKindList{})

	s, err := New(context.Background(), sqlDB, testGVK, scheme, "adaptivetest", false, nil)
	require.NoError(t, err)
	t.Cleanup(s.Destroy)

	const total = 200
	for i := range total {
		matchVal := "no"
		if i == 150 || i == 199 {
			matchVal = "yes"
		}
		_, err := s.Create(context.Background(), &TestKind{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("item-%03d", i),
				Namespace: "default",
				UID:       ktypes.UID(fmt.Sprintf("uid-%03d", i)),
				Labels:    map[string]string{"match": matchVal},
			},
			Value: fmt.Sprintf("v-%d", i),
		})
		require.NoError(t, err)
	}

	queries.Store(0)

	// Selective LabelSelector with Limit=1 matching items 150 and 199.
	res, err := s.List(context.Background(), "default", storage.ListOptions{
		Predicate: storage.SelectionPredicate{
			Limit: 1,
			Label: labels.SelectorFromSet(map[string]string{"match": "yes"}),
		},
	})
	require.NoError(t, err)
	list := res.(*TestKindList)
	require.Len(t, list.Items, 1)
	assert.Equal(t, "item-150", list.Items[0].Name)
	assert.NotEmpty(t, list.Continue)

	// Without adaptive chunking, Limit=1 would take ~100 queries; adaptive chunking must take <= 10.
	assert.LessOrEqual(t, queries.Load(), int64(10), "adaptive listiter should avoid N+1 tiny queries")

	// Continue pagination must return the second matching item (item-199) and clear Continue.
	res2, err := s.List(context.Background(), "default", storage.ListOptions{
		Predicate: storage.SelectionPredicate{
			Limit:    1,
			Continue: list.Continue,
			Label:    labels.SelectorFromSet(map[string]string{"match": "yes"}),
		},
	})
	require.NoError(t, err)
	list2 := res2.(*TestKindList)
	require.Len(t, list2.Items, 1)
	assert.Equal(t, "item-199", list2.Items[0].Name)
	assert.Empty(t, list2.Continue)
}

func TestIdempotentSQLiteMigration(t *testing.T) {
	if os.Getenv("KINM_TEST_DB") == "postgres" {
		t.Skip("SQLite migration test")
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
	dsn := filepath.Join(t.TempDir(), "migrate.db")
	sqlDB := sql.OpenDB(countingConnector{
		drv:      drv,
		dsn:      dsn,
		execsMu:  &execsMu,
		execs:    &execs,
		txBegins: &txBegins,
	})
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })

	resetExecs := func() {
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

	extraCols := []string{"spec.a", "spec.b"}
	s := &db{
		sqlDB: sqlDB,
		stmt:  statements.New("migratetest", extraCols, false),
		gvk:   testGVK,
	}

	// 1. Initial migration wraps DDL in a single transaction and does not drop non-existent index.
	resetExecs()
	require.NoError(t, s.migrate(context.Background(), extraCols, extraCols))
	assert.Equal(t, int64(1), txBegins.Load(), "initial SQLite migration must run in a single transaction")
	for _, q := range getExecs() {
		assert.NotContains(t, q, "DROP INDEX", "should not drop non-existent index on initial boot")
	}

	// 2. Second migration with identical schema/index executes ZERO DDL and ZERO transactions.
	resetExecs()
	require.NoError(t, s.migrate(context.Background(), extraCols, extraCols))
	assert.Empty(t, getExecs(), "re-migrating unchanged table must execute zero DDL statements")
	assert.Equal(t, int64(0), txBegins.Load(), "unchanged table migration needs no write transaction")

	// 3. Changing indexFields drops and recreates only idx_<table>_field_names.
	resetExecs()
	require.NoError(t, s.migrate(context.Background(), extraCols, []string{"spec.b"}))
	assert.Equal(t, int64(1), txBegins.Load())
	changedExecs := getExecs()
	require.Len(t, changedExecs, 2)
	assert.Contains(t, changedExecs[0], "DROP INDEX")
	assert.Contains(t, changedExecs[1], "CREATE INDEX")
	assert.Contains(t, changedExecs[1], "spec_b")

	// 4. Re-migrating with the updated indexFields again executes ZERO DDL.
	resetExecs()
	require.NoError(t, s.migrate(context.Background(), extraCols, []string{"spec.b"}))
	assert.Empty(t, getExecs())

	// 5. Clearing indexFields drops the index once, and subsequent runs do nothing.
	resetExecs()
	require.NoError(t, s.migrate(context.Background(), extraCols, nil))
	require.Len(t, getExecs(), 1)
	assert.Contains(t, getExecs()[0], "DROP INDEX")

	resetExecs()
	require.NoError(t, s.migrate(context.Background(), extraCols, nil))
	assert.Empty(t, getExecs())

	// 6. Second table on the same DB must NOT recreate compaction table.
	s2 := &db{
		sqlDB: sqlDB,
		stmt:  statements.New("migratetest2", nil, false),
		gvk:   testGVK,
	}
	resetExecs()
	require.NoError(t, s2.migrate(context.Background(), nil, nil))
	for _, q := range getExecs() {
		assert.NotContains(t, q, "compaction", "compaction table already exists and should not be recreated")
	}

	// 7. Existing legacy table missing composite index and extra columns upgrades cleanly.
	_, err = sqlDB.Exec(`CREATE TABLE legacytest (
		id INTEGER PRIMARY KEY,
		name VARCHAR(255) NOT NULL,
		namespace VARCHAR(255) NOT NULL,
		previous_id INTEGER UNIQUE,
		uid VARCHAR(255) NOT NULL,
		created INTEGER,
		deleted INTEGER DEFAULT 0 NOT NULL,
		value TEXT NOT NULL DEFAULT ''
	)`)
	require.NoError(t, err)

	legacy := &db{
		sqlDB: sqlDB,
		stmt:  statements.New("legacytest", []string{"spec.extra"}, false),
		gvk:   testGVK,
	}
	resetExecs()
	require.NoError(t, legacy.migrate(context.Background(), []string{"spec.extra"}, []string{"spec.extra"}))
	assert.Equal(t, int64(1), txBegins.Load())
	legacyExecs := getExecs()
	require.Len(t, legacyExecs, 3)
	assert.Contains(t, legacyExecs[0], "idx_legacytest_ns_name_id")
	assert.Contains(t, legacyExecs[1], "ADD COLUMN spec_extra")
	assert.Contains(t, legacyExecs[2], "idx_legacytest_field_names")
}

// fakePostgresMigrateConn simulates Postgres catalog queries (information_schema.columns,
// pg_indexes) and records all executed DDL so Postgres BIGINT migration logic is verified
// deterministically without requiring a live Postgres instance.
type fakePostgresMigrateState struct {
	mu       sync.Mutex
	colTypes map[string]string // "table.col" -> data_type ("integer" or "bigint")
	execs    []string
}

type fakePostgresConnector struct {
	state *fakePostgresMigrateState
}

func (c fakePostgresConnector) Connect(context.Context) (driver.Conn, error) {
	return &fakePostgresConn{state: c.state}, nil
}

func (c fakePostgresConnector) Driver() driver.Driver { return nil }

type fakePostgresConn struct {
	state *fakePostgresMigrateState
}

func (c *fakePostgresConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (c *fakePostgresConn) Close() error                        { return nil }
func (c *fakePostgresConn) Begin() (driver.Tx, error)           { return nil, driver.ErrSkip }

func (c *fakePostgresConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.execs = append(c.state.execs, query)

	// Simulate Postgres ALTER TABLE "t" ALTER COLUMN "c" TYPE BIGINT updating column type.
	upper := strings.ToUpper(query)
	if strings.Contains(upper, "ALTER TABLE") && strings.Contains(upper, "TYPE BIGINT") {
		for k := range c.state.colTypes {
			parts := strings.SplitN(k, ".", 2)
			if len(parts) == 2 &&
				strings.Contains(query, `"`+parts[0]+`"`) &&
				strings.Contains(query, `"`+parts[1]+`"`) {
				c.state.colTypes[k] = "bigint"
			}
		}
	}
	return driver.RowsAffected(0), nil
}

func (c *fakePostgresConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()

	if strings.Contains(query, "information_schema.columns") && strings.Contains(query, "data_type") && len(args) >= 2 {
		tbl, _ := args[0].Value.(string)
		col, _ := args[1].Value.(string)
		if dt, ok := c.state.colTypes[tbl+"."+col]; ok {
			return &singleValueRows{cols: []string{"data_type"}, val: dt}, nil
		}
		return &singleValueRows{cols: []string{"data_type"}, empty: true}, nil
	}
	if strings.Contains(query, "pg_indexes") {
		return &singleValueRows{cols: []string{"indexdef"}, empty: true}, nil
	}
	return &singleValueRows{cols: []string{"count"}, val: int64(1)}, nil
}

type singleValueRows struct {
	cols  []string
	val   driver.Value
	empty bool
	done  bool
}

func (r *singleValueRows) Columns() []string { return r.cols }
func (r *singleValueRows) Close() error      { return nil }
func (r *singleValueRows) Next(dest []driver.Value) error {
	if r.empty || r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = r.val
	return nil
}

func TestPostgresBigIntIdempotentMigration(t *testing.T) {
	assert.Equal(t,
		`ALTER TABLE "widgets" ALTER COLUMN "previous_id" TYPE BIGINT`,
		postgresAlterColumnBigIntSQL("widgets", "previous_id"),
	)

	state := &fakePostgresMigrateState{
		colTypes: map[string]string{
			"compaction.id":       "integer",
			"widgets.id":          "integer",
			"widgets.previous_id": "integer",
		},
	}
	sqlDB := sql.OpenDB(fakePostgresConnector{state: state})
	t.Cleanup(func() { _ = sqlDB.Close() })

	d := &db{
		sqlDB: sqlDB,
		stmt:  statements.New("widgets", nil, true),
		gvk:   testGVK,
	}

	// First migrate: all 3 legacy INTEGER columns must be upgraded to BIGINT.
	require.NoError(t, d.migrate(context.Background(), nil, nil))

	var alters []string
	for _, q := range state.execs {
		if strings.Contains(q, "ALTER TABLE") && strings.Contains(q, "TYPE BIGINT") {
			alters = append(alters, q)
		}
	}
	assert.ElementsMatch(t, []string{
		`ALTER TABLE "compaction" ALTER COLUMN "id" TYPE BIGINT`,
		`ALTER TABLE "widgets" ALTER COLUMN "id" TYPE BIGINT`,
		`ALTER TABLE "widgets" ALTER COLUMN "previous_id" TYPE BIGINT`,
	}, alters)

	// Second migrate: columns are now BIGINT -> zero ALTER TABLE statements executed.
	state.execs = nil
	require.NoError(t, d.migrate(context.Background(), nil, nil))
	for _, q := range state.execs {
		assert.NotContains(t, q, "ALTER TABLE", "BIGINT migration must be idempotent once columns are bigint")
	}
}
