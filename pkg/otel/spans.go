package otel

import (
	"context"

	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// Enabled reports whether a span at the requested minimum trace level would be
// started for ctx, allowing callers to skip eager attribute allocations when
// tracing is disabled or there is no active parent span.
func Enabled(ctx context.Context, min Level) bool {
	if int(cachedLevel.Load()) < levelRank(min.normalized()) {
		return false
	}
	if ctx == nil {
		return false
	}
	return trace.SpanContextFromContext(ctx).IsValid()
}

func StartSpanIfParent(ctx context.Context, tracer trace.Tracer, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	return StartSpanLevelIfParent(ctx, tracer, LevelBasic, name, opts...)
}

func StartSpanLevelIfParent(ctx context.Context, tracer trace.Tracer, min Level, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	if !Enabled(ctx, min) {
		return ctx, noop.Span{}
	}
	if tracer == nil {
		return ctx, noop.Span{}
	}
	return tracer.Start(ctx, name, opts...)
}
