package obs_test

import (
	"context"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/hxf/im-ddd/pkg/obs"
)

func TestInitTracer_EmptyEndpointNoop(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")

	shutdown, err := obs.InitTracer(context.Background(), "test-svc")
	if err != nil {
		t.Fatalf("InitTracer returned unexpected error: %v", err)
	}
	if shutdown == nil {
		t.Fatal("InitTracer returned nil shutdown func")
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("no-op shutdown returned unexpected error: %v", err)
	}
}

func TestTraceparentPropagationAndTraceIDFallback(t *testing.T) {
	prevTP := otel.GetTracerProvider()
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
	})

	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSpanProcessor(sr),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	)
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
	})

	// Ensure propagator is configured via InitTracer (no-op exporter path).
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	if _, err := obs.InitTracer(context.Background(), "test-svc"); err != nil {
		t.Fatalf("InitTracer failed: %v", err)
	}

	parentCtx, parentSpan := obs.Tracer("obs-test").Start(context.Background(), "parent-op")
	parentSC := parentSpan.SpanContext()
	if !parentSC.IsValid() {
		t.Fatal("expected valid parent span context")
	}

	// TraceIDFromContext should fall back to OTel span trace ID when manual trace ID is absent.
	if got := obs.TraceIDFromContext(parentCtx); got != parentSC.TraceID().String() {
		t.Fatalf("expected TraceIDFromContext=%q, got %q", parentSC.TraceID().String(), got)
	}

	// Manual trace ID still takes precedence over OTel span trace ID.
	manualCtx := obs.WithTraceID(parentCtx, "manual-trace-123")
	if got := obs.TraceIDFromContext(manualCtx); got != "manual-trace-123" {
		t.Fatalf("expected manual trace ID, got %q", got)
	}

	traceparent := obs.InjectTraceparent(parentCtx)
	if !strings.HasPrefix(traceparent, "00-") {
		t.Fatalf("expected W3C traceparent starting with '00-', got %q", traceparent)
	}
	if got := obs.TraceparentOrTraceID(parentCtx); got != traceparent {
		t.Fatalf("expected TraceparentOrTraceID=%q, got %q", traceparent, got)
	}

	// Propagate across contexts via ExtractTraceparent.
	extractedCtx := obs.ExtractTraceparent(context.Background(), traceparent)
	childCtx, childSpan := obs.Tracer("obs-test").Start(extractedCtx, "child-op")
	childSC := childSpan.SpanContext()

	if childSC.TraceID() != parentSC.TraceID() {
		t.Fatalf("child TraceID mismatch: got %s, want %s", childSC.TraceID(), parentSC.TraceID())
	}
	if got := obs.TraceIDFromContext(childCtx); got != parentSC.TraceID().String() {
		t.Fatalf("expected child TraceIDFromContext=%q, got %q", parentSC.TraceID().String(), got)
	}

	childSpan.End()
	parentSpan.End()

	ended := sr.Ended()
	if len(ended) != 2 {
		t.Fatalf("expected 2 ended spans, got %d", len(ended))
	}

	var foundChild bool
	for _, s := range ended {
		if s.Name() == "child-op" {
			foundChild = true
			if s.Parent().TraceID() != parentSC.TraceID() {
				t.Fatalf("child parent TraceID mismatch: got %s, want %s", s.Parent().TraceID(), parentSC.TraceID())
			}
			if s.Parent().SpanID() != parentSC.SpanID() {
				t.Fatalf("child parent SpanID mismatch: got %s, want %s", s.Parent().SpanID(), parentSC.SpanID())
			}
		}
	}
	if !foundChild {
		t.Fatal("did not find ended child-op span in SpanRecorder")
	}
}
