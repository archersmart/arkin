package db

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/archersmart/arkin/pkg/db/glogrus"
	"github.com/archersmart/arkin/pkg/db/statements"
	"github.com/jackc/pgx/v5/pgconn"
	pgdriver "gorm.io/driver/postgres"
	"gorm.io/gorm"
)

const postgresColumnDataTypeSQL = `SELECT data_type FROM information_schema.columns WHERE table_schema = COALESCE(NULLIF(current_schema(), ''), 'public') AND table_name = $1 AND column_name = $2`

type sqlQueryExecer interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

type dbQueryExecer struct {
	d *db
}

func (e dbQueryExecer) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return e.d.queryRowContext(ctx, query, args...)
}

func (e dbQueryExecer) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return e.d.execContext(ctx, query, args...)
}

func postgresAlterColumnBigIntSQL(tableName, columnName string) string {
	return fmt.Sprintf(`ALTER TABLE "%s" ALTER COLUMN "%s" TYPE BIGINT`, tableName, columnName)
}

func ensurePostgresColumnBigInt(ctx context.Context, qe sqlQueryExecer, tableName, columnName string) error {
	var dataType string
	err := qe.QueryRowContext(ctx, postgresColumnDataTypeSQL, tableName, columnName).Scan(&dataType)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return err
	}
	if strings.EqualFold(strings.TrimSpace(dataType), "integer") {
		if _, err := qe.ExecContext(ctx, postgresAlterColumnBigIntSQL(tableName, columnName)); err != nil {
			return err
		}
	}
	return nil
}

type postgresDialect struct{}

func (postgresDialect) IsPostgres() bool { return true }

func (postgresDialect) OpenPools(dsn, originID string, _ factoryOptions) (*openedPools, error) {
	if strings.HasPrefix(dsn, "postgresql://") {
		dsn = strings.Replace(dsn, "postgresql://", "postgres://", 1)
	}

	gdb, err := gorm.Open(pgdriver.Open(dsn), &gorm.Config{
		Logger: glogrus.New(glogrus.Config{
			SlowThreshold:             200 * time.Millisecond,
			IgnoreRecordNotFoundError: true,
			LogSQL:                    true,
		}),
	})
	if err != nil {
		return nil, err
	}

	sqlDB, err := gdb.DB()
	if err != nil {
		return nil, err
	}
	sqlDB.SetConnMaxLifetime(maxConnLifetime)
	sqlDB.SetMaxIdleConns(maxIdleConnections)
	sqlDB.SetMaxOpenConns(maxConnections)

	var listener *Listener
	if !notifyDisabled {
		// One connection outside the pool, reconnecting on its own. An unreachable
		// database is not fatal here because watches poll until it answers.
		listener = NewListenerWithOrigin(dsn, originID)
		listener.Start()
	}

	return &openedPools{
		gormDB:   gdb,
		writerDB: sqlDB,
		readerDB: sqlDB,
		listener: listener,
	}, nil
}

func (postgresDialect) EnsureCompactionTable(ctx context.Context, sqlDB *sql.DB) error {
	if _, err := sqlDB.ExecContext(ctx, statements.CreateCompactionTableSQL(true)); err != nil {
		return err
	}
	return ensurePostgresColumnBigInt(ctx, sqlDB, "compaction", "id")
}

func (postgresDialect) MigrateTable(ctx context.Context, d *db, extraColumnNames, indexFields []string) error {
	qe := dbQueryExecer{d: d}

	if !d.compactionReady {
		if _, err := d.execContext(ctx, d.stmt.CreateCompactionSQL()); err != nil {
			return err
		}
		if err := ensurePostgresColumnBigInt(ctx, qe, "compaction", "id"); err != nil {
			return err
		}
	}

	if _, err := d.execContext(ctx, d.stmt.CreateSQL()); err != nil {
		return err
	}

	if err := ensurePostgresColumnBigInt(ctx, qe, d.stmt.TableName(), "id"); err != nil {
		return err
	}
	if err := ensurePostgresColumnBigInt(ctx, qe, d.stmt.TableName(), "previous_id"); err != nil {
		return err
	}

	if _, err := d.execContext(ctx, d.stmt.CreateCompositeIndexSQL()); err != nil {
		return err
	}

	var count int
	for _, name := range extraColumnNames {
		if err := d.queryRowContext(ctx, d.stmt.CheckColumnSQL(name)).Scan(&count); err == nil && count > 0 {
			continue
		}

		if _, err := d.execContext(ctx, d.stmt.AddColumnSQL(name)); err != nil {
			var pgErr *pgconn.PgError
			if stderrors.As(err, &pgErr) && pgErr.Code == "42701" {
				continue
			}
			return err
		}
	}

	desiredIndexCols := normalizeIndexColumns(indexFields)
	fieldIdxName := fmt.Sprintf("idx_%s_field_names", d.stmt.TableName())

	var existingDef string
	err := d.queryRowContext(ctx,
		"SELECT indexdef FROM pg_indexes WHERE schemaname = COALESCE(NULLIF(current_schema(), ''), 'public') AND tablename = $1 AND indexname = $2",
		d.stmt.TableName(), fieldIdxName,
	).Scan(&existingDef)

	switch err {
	case sql.ErrNoRows:
		if len(desiredIndexCols) > 0 {
			if _, err = d.execContext(ctx, d.stmt.AddFieldsIndexSQL(indexFields)); err != nil {
				return err
			}
		}
	case nil:
		expectedSuffix := "(" + strings.Join(desiredIndexCols, ", ") + ")"
		if len(desiredIndexCols) == 0 {
			if _, err = d.execContext(ctx, d.stmt.DropFieldsIndexSQL()); err != nil {
				return err
			}
		} else if !strings.HasSuffix(strings.ToLower(existingDef), expectedSuffix) {
			if _, err = d.execContext(ctx, d.stmt.DropFieldsIndexSQL()); err != nil {
				return err
			}
			if _, err = d.execContext(ctx, d.stmt.AddFieldsIndexSQL(indexFields)); err != nil {
				return err
			}
		}
	default:
		if _, err = d.execContext(ctx, d.stmt.DropFieldsIndexSQL()); err != nil {
			return err
		}
		if len(desiredIndexCols) > 0 {
			if _, err = d.execContext(ctx, d.stmt.AddFieldsIndexSQL(indexFields)); err != nil {
				return err
			}
		}
	}

	d.closeStmts()
	return nil
}

func (postgresDialect) IsAlreadyExists(err error) bool {
	pgErr, ok := err.(sqlError)
	return ok && pgErr.SQLState() == "23505"
}

func (postgresDialect) BatchYield() time.Duration {
	return 0
}

func advisoryLockKey(lockName string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte("arkin:compact:"))
	_, _ = h.Write([]byte(lockName))
	return int64(h.Sum64())
}

func (postgresDialect) TryMaintenanceLock(ctx context.Context, sqlDB *sql.DB, lockName string) (bool, func(), error) {
	if sqlDB == nil {
		return true, func() {}, nil
	}
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		return false, nil, err
	}

	key := advisoryLockKey(lockName)
	var acquired bool
	if err := conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1)", key).Scan(&acquired); err != nil {
		_ = conn.Close()
		return false, nil, err
	}
	if !acquired {
		_ = conn.Close()
		return false, nil, nil
	}

	release := func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = conn.ExecContext(unlockCtx, "SELECT pg_advisory_unlock($1)", key)
		_ = conn.Close()
	}
	return true, release, nil
}

// WatchPollDelay returns a jittered safety-net interval when a Postgres Listener
// is connected, or fallbackWatchPollInterval when disconnected.
func (postgresDialect) WatchPollDelay(listener *Listener) time.Duration {
	if listener == nil || !listener.Connected() {
		return fallbackWatchPollInterval
	}
	return watchPollInterval + rand.N(watchPollInterval/4)
}
