package obs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// AdminServerConfig configures the lightweight Prometheus /metrics and /healthz HTTP server.
type AdminServerConfig struct {
	Addr              string
	Logger            *slog.Logger
	Gatherer          prometheus.Gatherer
	ReadinessCheck    func(ctx context.Context) error
	ReadHeaderTimeout time.Duration
	ShutdownTimeout   time.Duration
}

// AdminServer wraps a background HTTP server exposing /metrics, /healthz, and /readyz.
type AdminServer struct {
	srv      *http.Server
	listener net.Listener
	doneCh   chan struct{}
}

// Addr returns the bound listener address (helpful when configured with ":0").
func (s *AdminServer) Addr() string {
	if s.listener == nil {
		return s.srv.Addr
	}
	return s.listener.Addr().String()
}

// Shutdown gracefully stops the admin HTTP server.
func (s *AdminServer) Shutdown(ctx context.Context) error {
	err := s.srv.Shutdown(ctx)
	<-s.doneCh
	return err
}

// Done returns a channel closed once the server goroutine has exited.
func (s *AdminServer) Done() <-chan struct{} {
	return s.doneCh
}

// StartAdminServer binds the configured address, serves /metrics, /healthz, and /readyz,
// and shuts down gracefully when ctx is canceled.
func StartAdminServer(ctx context.Context, cfg AdminServerConfig) (*AdminServer, error) {
	if cfg.Addr == "" {
		cfg.Addr = ":9100"
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Gatherer == nil {
		cfg.Gatherer = prometheus.DefaultGatherer
	}
	if cfg.ReadHeaderTimeout <= 0 {
		cfg.ReadHeaderTimeout = 5 * time.Second
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 5 * time.Second
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(cfg.Gatherer, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if cfg.ReadinessCheck != nil {
			if err := cfg.ReadinessCheck(r.Context()); err != nil {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = fmt.Fprintf(w, `{"status":"not_ready","error":%q}`, err.Error())
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ready"}`))
	})

	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return nil, fmt.Errorf("obs: listen admin server %q: %w", cfg.Addr, err)
	}

	srv := &http.Server{
		Addr:              ln.Addr().String(),
		Handler:           mux,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
	}

	admin := &AdminServer{
		srv:      srv,
		listener: ln,
		doneCh:   make(chan struct{}),
	}

	go func() {
		defer close(admin.doneCh)
		cfg.Logger.Info("admin http server started", slog.String("addr", ln.Addr().String()))
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			cfg.Logger.Error("admin http server error", slog.Any("error", err))
		}
	}()

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			cfg.Logger.Warn("admin http server shutdown error", slog.Any("error", err))
		}
	}()

	return admin, nil
}
