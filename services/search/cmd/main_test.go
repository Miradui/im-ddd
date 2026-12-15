package main

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestReplayRequiresDurableIndex(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }))
	defer srv.Close()
	cfg := runtimeConfig{SearchBackend: "auto", OpenSearchURL: srv.URL}
	_, backend, err := initIndexStore(t.Context(), cfg, slog.Default())
	if err != nil || backend != "memory" || indexerConfig(cfg, backend).EnableReplay {
		t.Fatalf("unsafe fallback: %q, %v", backend, err)
	}
	if !indexerConfig(cfg, "opensearch").EnableReplay {
		t.Fatal("durable backend must drain pending replays")
	}
}
