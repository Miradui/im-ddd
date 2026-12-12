package obs

import (
	"context"
	"net/url"
	"os"
	"strings"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/stats"
)

func init() {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
}

// InitTracer configures the global OpenTelemetry W3C propagator and, when
// OTEL_EXPORTER_OTLP_ENDPOINT is set, initializes an OTLP/HTTP TracerProvider
// for serviceName. When OTEL_EXPORTER_OTLP_ENDPOINT is empty, a no-op shutdown
// function is returned.
func InitTracer(ctx context.Context, serviceName string) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	noopShutdown := func(context.Context) error { return nil }
	endpoint := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	if endpoint == "" {
		return noopShutdown, nil
	}

	var opts []otlptracehttp.Option
	if strings.HasPrefix(endpoint, "http://") || strings.HasPrefix(endpoint, "https://") {
		u, parseErr := url.Parse(endpoint)
		if parseErr == nil && (u.Path == "" || u.Path == "/") && u.Host != "" {
			opts = append(opts, otlptracehttp.WithEndpoint(u.Host))
			if u.Scheme == "http" {
				opts = append(opts, otlptracehttp.WithInsecure())
			}
		} else {
			opts = append(opts, otlptracehttp.WithEndpointURL(endpoint))
		}
	} else {
		opts = append(opts,
			otlptracehttp.WithEndpoint(endpoint),
			otlptracehttp.WithInsecure(),
		)
	}

	exp, err := otlptracehttp.New(ctx, opts...)
	if err != nil {
		return noopShutdown, err
	}

	res := resource.NewWithAttributes(
		semconv.SchemaURL,
		semconv.ServiceName(strings.TrimSpace(serviceName)),
	)
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	)
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}

// Tracer returns an OpenTelemetry Tracer for the given instrumentation scope name.
func Tracer(name string) trace.Tracer {
	return otel.Tracer(name)
}

// GRPCServerStatsHandler returns the OpenTelemetry gRPC server stats.Handler.
func GRPCServerStatsHandler() stats.Handler {
	return otelgrpc.NewServerHandler()
}

// GRPCClientStatsHandler returns the OpenTelemetry gRPC client stats.Handler.
func GRPCClientStatsHandler() stats.Handler {
	return otelgrpc.NewClientHandler()
}

// InjectTraceparent serializes the active span context in ctx into a W3C traceparent header value.
func InjectTraceparent(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	return carrier["traceparent"]
}

// ExtractTraceparent extracts a W3C traceparent header into ctx using the global propagator.
func ExtractTraceparent(ctx context.Context, traceparent string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	traceparent = strings.TrimSpace(traceparent)
	if traceparent == "" {
		return ctx
	}
	carrier := propagation.MapCarrier{"traceparent": traceparent}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}

// TraceparentOrTraceID returns the W3C traceparent string if an active span exists in ctx,
// otherwise falling back to TraceIDFromContext(ctx).
func TraceparentOrTraceID(ctx context.Context) string {
	if tp := InjectTraceparent(ctx); tp != "" {
		return tp
	}
	return TraceIDFromContext(ctx)
}
