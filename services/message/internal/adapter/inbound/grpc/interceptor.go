package grpc

import (
	"context"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/hxf/im-ddd/pkg/obs"
)

const traceIDMetadataKey = "x-trace-id"

// UnaryServerInterceptor propagates trace IDs into context, attaches the service logger,
// recovers panics, and emits structured RPC latency logs.
func UnaryServerInterceptor(logger *slog.Logger) grpc.UnaryServerInterceptor {
	if logger == nil {
		logger = slog.Default()
	}

	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (resp any, err error) {
		start := time.Now()

		if md, ok := metadata.FromIncomingContext(ctx); ok {
			if vals := md.Get(traceIDMetadataKey); len(vals) > 0 {
				if v := strings.TrimSpace(vals[0]); v != "" && len(v) <= obs.MaxTraceIDBytes {
					ctx = obs.WithTraceID(ctx, v)
				}
			}
		}
		ctx = obs.WithLogger(ctx, logger)

		defer func() {
			if r := recover(); r != nil {
				logger.ErrorContext(ctx, "grpc handler panic recovered",
					slog.String("method", info.FullMethod),
					slog.Any("panic", r),
					slog.String("stack", string(debug.Stack())),
				)
				err = status.Error(codes.Internal, "internal server error")
			}

			code := status.Code(err)
			attrs := []slog.Attr{
				slog.String("method", info.FullMethod),
				slog.String("code", code.String()),
				slog.Duration("duration", time.Since(start)),
			}
			if err != nil {
				attrs = append(attrs, slog.Any("error", err))
				logger.LogAttrs(ctx, slog.LevelWarn, "grpc request failed", attrs...)
			} else {
				logger.LogAttrs(ctx, slog.LevelDebug, "grpc request completed", attrs...)
			}
		}()

		return handler(ctx, req)
	}
}
