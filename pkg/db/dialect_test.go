package db

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type stubSQLStateErr string

func (e stubSQLStateErr) Error() string    { return string(e) }
func (e stubSQLStateErr) SQLState() string { return string(e) }

type stubSQLCodeErr int

func (e stubSQLCodeErr) Error() string { return "sqlite error" }
func (e stubSQLCodeErr) Code() int     { return int(e) }

func TestDialectSeamContracts(t *testing.T) {
	sq, err := dialectForDSN("sqlite://:memory:")
	require.NoError(t, err)
	assert.False(t, sq.IsPostgres())
	assert.Equal(t, defaultSQLiteBatchYield, sq.BatchYield())
	assert.Equal(t, time.Duration(0), sq.WatchPollDelay(nil))
	assert.True(t, sq.IsAlreadyExists(stubSQLCodeErr(2067)))
	assert.False(t, sq.IsAlreadyExists(stubSQLStateErr("23505")))
	assert.False(t, sq.IsAlreadyExists(errors.New("other")))

	acquired, release, err := sq.TryMaintenanceLock(context.Background(), nil, "things")
	require.NoError(t, err)
	assert.True(t, acquired)
	release()

	pg, err := dialectForDSN("postgresql://localhost:5432/test")
	require.NoError(t, err)
	assert.True(t, pg.IsPostgres())
	assert.Equal(t, time.Duration(0), pg.BatchYield())
	assert.Equal(t, fallbackWatchPollInterval, pg.WatchPollDelay(nil))
	assert.True(t, pg.IsAlreadyExists(stubSQLStateErr("23505")))
	assert.False(t, pg.IsAlreadyExists(stubSQLCodeErr(2067)))

	_, err = dialectForDSN("mysql://localhost/test")
	require.Error(t, err)
}
