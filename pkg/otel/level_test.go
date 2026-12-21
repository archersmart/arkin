package otel

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestLevelCacheAndRefresh(t *testing.T) {
	t.Cleanup(func() {
		SetLevel(LevelOff)
	})

	t.Setenv("KINM_TRACE_LEVEL", "basic")
	require.Equal(t, LevelBasic, RefreshLevel())
	require.Equal(t, LevelBasic, CurrentLevel())

	// Changing the env var does not take effect until RefreshLevel is called,
	// confirming CurrentLevel reads from the atomic cache instead of os.Getenv.
	t.Setenv("KINM_TRACE_LEVEL", "verbose")
	require.Equal(t, LevelBasic, CurrentLevel())

	require.Equal(t, LevelVerbose, RefreshLevel())
	require.Equal(t, LevelVerbose, CurrentLevel())

	// SetLevel updates the atomic cache directly and normalizes invalid values.
	SetLevel(Level("unknown"))
	require.Equal(t, DefaultLevel, CurrentLevel())

	SetLevel(LevelBasic)
	require.Equal(t, LevelBasic, CurrentLevel())
}

func TestEnabledAndStartSpan(t *testing.T) {
	t.Cleanup(func() {
		SetLevel(LevelOff)
	})

	validSC := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 2, 3, 4},
		SpanID:     trace.SpanID{5, 6, 7, 8},
		TraceFlags: trace.FlagsSampled,
	})
	parentCtx := trace.ContextWithSpanContext(context.Background(), validSC)

	SetLevel(LevelOff)
	require.False(t, Enabled(parentCtx, LevelBasic))
	require.False(t, Enabled(parentCtx, LevelVerbose))
	require.False(t, Enabled(context.Background(), LevelBasic))

	SetLevel(LevelBasic)
	require.False(t, Enabled(context.Background(), LevelBasic), "no parent span context")
	//nolint:staticcheck // SA1012: explicitly verifying nil-context defensive guard.
	require.False(t, Enabled(nil, LevelBasic), "nil context")
	require.True(t, Enabled(parentCtx, LevelBasic))
	require.False(t, Enabled(parentCtx, LevelVerbose))

	SetLevel(LevelVerbose)
	require.True(t, Enabled(parentCtx, LevelBasic))
	require.True(t, Enabled(parentCtx, LevelVerbose))

	// Zero-alloc check on hot path when tracing is disabled.
	SetLevel(LevelOff)
	allocs := testing.AllocsPerRun(100, func() {
		if Enabled(parentCtx, LevelBasic) {
			t.Fatal("expected tracing disabled")
		}
	})
	require.Zero(t, allocs)

	// StartSpanIfParent returns noop span when disabled or missing parent.
	_, sp := StartSpanIfParent(parentCtx, noop.NewTracerProvider().Tracer("test"), "op")
	require.False(t, sp.SpanContext().IsValid())
}
