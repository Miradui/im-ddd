package obs

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"

	"go.opentelemetry.io/otel/trace"

	"github.com/hxf/im-ddd/pkg/config"
)

type ctxKey int

const (
	traceIDCtxKey ctxKey = iota + 1
	requestIDCtxKey
	loggerCtxKey
)

// MaxTraceIDBytes bounds internal trace IDs and logged request correlation IDs
// so untrusted client metadata cannot inflate logs, envelopes, or Kafka headers.
const MaxTraceIDBytes = 128

// WithTraceID returns a child context carrying traceID for automatic structured log injection.
func WithTraceID(ctx context.Context, traceID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	traceID = strings.TrimSpace(traceID)
	if traceID == "" {
		return ctx
	}
	return context.WithValue(ctx, traceIDCtxKey, traceID)
}

// WithRequestID returns a child context carrying a client/request correlation ID
// separately from internal distributed trace IDs.
func WithRequestID(ctx context.Context, requestID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	requestID = strings.TrimSpace(requestID)
	if requestID == "" {
		return ctx
	}
	return context.WithValue(ctx, requestIDCtxKey, requestID)
}

// RequestIDFromContext extracts the request correlation ID stored in ctx, if any.
func RequestIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(requestIDCtxKey).(string)
	return v
}

// TraceIDFromContext extracts the trace ID stored in ctx, falling back to the active
// OpenTelemetry span's TraceID if no manual trace ID is attached.
func TraceIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v, _ := ctx.Value(traceIDCtxKey).(string); v != "" {
		return v
	}
	if sc := trace.SpanContextFromContext(ctx); sc.HasTraceID() {
		return sc.TraceID().String()
	}
	return ""
}

// WithLogger attaches a logger to ctx.
func WithLogger(ctx context.Context, logger *slog.Logger) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if logger == nil {
		return ctx
	}
	return context.WithValue(ctx, loggerCtxKey, logger)
}

// LoggerFromContext retrieves the logger attached to ctx or falls back to slog.Default().
func LoggerFromContext(ctx context.Context) *slog.Logger {
	if ctx != nil {
		if l, ok := ctx.Value(loggerCtxKey).(*slog.Logger); ok && l != nil {
			return l
		}
	}
	return slog.Default()
}

// NewLogger creates a structured slog.Logger configured by cfg writing to os.Stdout.
func NewLogger(cfg config.LogConfig) *slog.Logger {
	return NewLoggerWithWriter(cfg, os.Stdout)
}

// NewLoggerWithWriter creates a structured slog.Logger writing to w (useful for tests or custom sinks).
func NewLoggerWithWriter(cfg config.LogConfig, w io.Writer) *slog.Logger {
	if w == nil {
		w = os.Stdout
	}
	opts := &slog.HandlerOptions{
		Level:     parseLevel(cfg.Level),
		AddSource: cfg.AddSource,
	}

	var base slog.Handler
	switch strings.ToLower(strings.TrimSpace(cfg.Format)) {
	case "text":
		base = slog.NewTextHandler(w, opts)
	default:
		base = slog.NewJSONHandler(w, opts)
	}

	wrapped := &traceContextHandler{next: base}
	logger := slog.New(wrapped)
	if svc := strings.TrimSpace(cfg.ServiceName); svc != "" {
		logger = logger.With(slog.String("service", svc))
	}
	return logger
}

func parseLevel(level string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

type traceContextHandler struct {
	next slog.Handler
}

func (h *traceContextHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h *traceContextHandler) Handle(ctx context.Context, r slog.Record) error {
	traceID := TraceIDFromContext(ctx)
	requestID := RequestIDFromContext(ctx)
	if traceID != "" || requestID != "" {
		r = r.Clone()
		if traceID != "" {
			if len(traceID) > MaxTraceIDBytes {
				traceID = traceID[:MaxTraceIDBytes]
			}
			r.AddAttrs(slog.String("trace_id", traceID))
		}
		if requestID != "" {
			if len(requestID) > MaxTraceIDBytes {
				requestID = requestID[:MaxTraceIDBytes]
			}
			r.AddAttrs(slog.String("request_id", requestID))
		}
	}
	return h.next.Handle(ctx, r)
}

func (h *traceContextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &traceContextHandler{next: h.next.WithAttrs(attrs)}
}

func (h *traceContextHandler) WithGroup(name string) slog.Handler {
	return &traceContextHandler{next: h.next.WithGroup(name)}
}
