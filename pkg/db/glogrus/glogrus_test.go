package glogrus

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"gorm.io/gorm"
)

func TestTraceShortCircuitsWhenNotErrorNotSlowAndBelowTrace(t *testing.T) {
	var buf bytes.Buffer
	base := logrus.New()
	base.SetOutput(&buf)
	base.SetLevel(logrus.InfoLevel)

	l := New(Config{
		Logger:                    base,
		SlowThreshold:             200 * time.Millisecond,
		IgnoreRecordNotFoundError: true,
		LogSQL:                    true,
	})

	called := false
	l.Trace(context.Background(), time.Now(), func() (string, int64) {
		called = true
		return "SELECT 1", 1
	}, nil)
	assert.False(t, called, "fc() must not be called when not error, not slow, and level < Trace")
	assert.Empty(t, buf.String())

	// Ignored ErrRecordNotFound on a fast query at InfoLevel must also short-circuit.
	l.Trace(context.Background(), time.Now(), func() (string, int64) {
		called = true
		return "SELECT 1", 0
	}, gorm.ErrRecordNotFound)
	assert.False(t, called, "fc() must not be called for ignored ErrRecordNotFound")
	assert.Empty(t, buf.String())
}

func TestTraceInvokesCallbackOnErrorSlowAndTraceLevel(t *testing.T) {
	var buf bytes.Buffer
	base := logrus.New()
	base.SetOutput(&buf)
	base.SetLevel(logrus.InfoLevel)

	l := New(Config{
		Logger:        base,
		SlowThreshold: 50 * time.Millisecond,
		LogSQL:        true,
	})

	// Error path invokes fc().
	called := false
	l.Trace(context.Background(), time.Now(), func() (string, int64) {
		called = true
		return "SELECT fail", 0
	}, errors.New("boom"))
	assert.True(t, called)
	assert.Contains(t, buf.String(), "sql query error")
	assert.Contains(t, buf.String(), "SELECT fail")

	// Slow query path invokes fc().
	buf.Reset()
	called = false
	l.Trace(context.Background(), time.Now().Add(-100*time.Millisecond), func() (string, int64) {
		called = true
		return "SELECT slow", 3
	}, nil)
	assert.True(t, called)
	assert.Contains(t, buf.String(), "sql query slow")
	assert.Contains(t, buf.String(), "SELECT slow")

	// TraceLevel invokes fc() even for fast non-error queries.
	buf.Reset()
	base.SetLevel(logrus.TraceLevel)
	called = false
	l.Trace(context.Background(), time.Now(), func() (string, int64) {
		called = true
		return "SELECT trace", 1
	}, nil)
	assert.True(t, called)
	assert.Contains(t, buf.String(), "sql query executed")
	assert.Contains(t, buf.String(), "SELECT trace")
}
