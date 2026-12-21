package db

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"
)

type openedPools struct {
	gormDB   *gorm.DB
	writerDB *sql.DB
	readerDB *sql.DB
	listener *Listener
}

// dialect is the internal two-adapter seam separating SQLite and PostgreSQL
// connection pools, migrations, maintenance locks, conflict errors, and
// Watch Stream polling behavior.
type dialect interface {
	IsPostgres() bool
	OpenPools(dsn, originID string, cfg factoryOptions) (*openedPools, error)
	EnsureCompactionTable(ctx context.Context, sqlDB *sql.DB) error
	MigrateTable(ctx context.Context, d *db, extraColumnNames, indexFields []string) error
	IsAlreadyExists(err error) bool
	BatchYield() time.Duration
	TryMaintenanceLock(ctx context.Context, sqlDB *sql.DB, lockName string) (bool, func(), error)
	WatchPollDelay(listener *Listener) time.Duration
}

var (
	sqliteDialectInstance   dialect = sqliteDialect{}
	postgresDialectInstance dialect = postgresDialect{}
)

func dialectFor(postgres bool) dialect {
	if postgres {
		return postgresDialectInstance
	}
	return sqliteDialectInstance
}

func dialectForDSN(dsn string) (dialect, error) {
	switch {
	case strings.HasPrefix(dsn, "sqlite://"):
		return sqliteDialectInstance, nil
	case strings.HasPrefix(dsn, "postgresql://"), strings.HasPrefix(dsn, "postgres://"):
		return postgresDialectInstance, nil
	default:
		return nil, fmt.Errorf("unsupported database: %s", dsn)
	}
}
