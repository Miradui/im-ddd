package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/hxf/im-ddd/services/push/internal/adapter"
)

// PushQueryStore provides debug read access to recently dispatched offline pushes.
type PushQueryStore interface {
	Query(userID uint64, filterByUser bool) []adapter.PushRecord
}

// Config configures the push admin & debug HTTP server.
type Config struct {
	Addr           string
	Logger         *slog.Logger
	Gatherer       prometheus.Gatherer
	ReadinessCheck func(ctx context.Context) error
	Store          PushQueryStore
}

// Server serves /healthz, /readyz, /metrics, and GET /debug/pushes?user_id=...
type Server struct {
	srv      *http.Server
	listener net.Listener
	doneCh   chan struct{}
}

// NewHandler builds the HTTP handler mux (exported for direct unit testing with httptest).
func NewHandler(cfg Config) http.Handler {
	gatherer := cfg.Gatherer
	if gatherer == nil {
		gatherer = prometheus.DefaultGatherer
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(gatherer, promhttp.HandlerOpts{}))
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
	mux.HandleFunc("/debug/pushes", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusMethodNotAllowed)
			_, _ = w.Write([]byte(`{"error":"method not allowed"}`))
			return
		}

		var (
			userID       uint64
			filterByUser bool
		)
		if rawUID := strings.TrimSpace(r.URL.Query().Get("user_id")); rawUID != "" {
			parsed, err := strconv.ParseUint(rawUID, 10, 64)
			if err != nil {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"invalid user_id"}`))
				return
			}
			userID = parsed
			filterByUser = true
		}

		pushes := []adapter.PushRecord{}
		if cfg.Store != nil {
			pushes = cfg.Store.Query(userID, filterByUser)
			if pushes == nil {
				pushes = []adapter.PushRecord{}
			}
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"pushes": pushes,
		})
	})

	return mux
}

// Start binds cfg.Addr and runs the HTTP server until ctx is canceled.
func Start(ctx context.Context, cfg Config) (*Server, error) {
	if strings.TrimSpace(cfg.Addr) == "" {
		cfg.Addr = ":19110"
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return nil, fmt.Errorf("push/httpserver: listen %q: %w", cfg.Addr, err)
	}

	srv := &http.Server{
		Addr:              ln.Addr().String(),
		Handler:           NewHandler(cfg),
		ReadHeaderTimeout: 5 * time.Second,
	}

	s := &Server{
		srv:      srv,
		listener: ln,
		doneCh:   make(chan struct{}),
	}

	go func() {
		defer close(s.doneCh)
		cfg.Logger.Info("push admin/debug HTTP server started", slog.String("addr", ln.Addr().String()))
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			cfg.Logger.Error("push admin/debug HTTP server error", slog.Any("error", err))
		}
	}()

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			cfg.Logger.Warn("push admin/debug HTTP server shutdown error", slog.Any("error", err))
		}
	}()

	return s, nil
}

// Addr returns the bound listener address.
func (s *Server) Addr() string {
	if s.listener == nil {
		return s.srv.Addr
	}
	return s.listener.Addr().String()
}

// Done closes when the HTTP server goroutine exits.
func (s *Server) Done() <-chan struct{} {
	return s.doneCh
}
