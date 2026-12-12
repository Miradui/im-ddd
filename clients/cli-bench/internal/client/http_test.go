package client

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"
)

func TestSingleConvID(t *testing.T) {
	if got := SingleConvID(200, 100); got != "c2c:100_200" {
		t.Fatalf("SingleConvID(200,100)=%q want c2c:100_200", got)
	}
	if got := SingleConvID(100, 200); got != "c2c:100_200" {
		t.Fatalf("SingleConvID(100,200)=%q want c2c:100_200", got)
	}
}

func TestDiscoverWSEndpoints(t *testing.T) {
	// Case 1: /api/v1/ws-endpoints returns direct ws:// list
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/ws-endpoints" {
			_, _ = w.Write([]byte(`{"ws_endpoints":[{"id":"gw-1","url":"ws://10.0.0.1:8881/ws"},{"id":"gw-2","url":"ws://10.0.0.2:8882/ws"}]}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv1.Close()

	cli1 := NewHTTPClient(srv1.URL, 5*time.Second)
	got1 := cli1.DiscoverWSEndpoints(context.Background())
	want1 := []string{"ws://10.0.0.1:8881/ws", "ws://10.0.0.2:8882/ws"}
	if !reflect.DeepEqual(got1, want1) {
		t.Fatalf("DiscoverWSEndpoints(ws-endpoints)=%v want %v", got1, want1)
	}

	// Case 2: /api/v1/ws-endpoints 404 -> falls back to /api/v1/gateways
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/gateways" {
			_, _ = w.Write([]byte(`{"gateways":[{"id":"gw-1","url":"ws://127.0.0.1:9001/ws"}]}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv2.Close()

	cli2 := NewHTTPClient(srv2.URL, 5*time.Second)
	got2 := cli2.DiscoverWSEndpoints(context.Background())
	want2 := []string{"ws://127.0.0.1:9001/ws"}
	if !reflect.DeepEqual(got2, want2) {
		t.Fatalf("DiscoverWSEndpoints(gateways)=%v want %v", got2, want2)
	}

	// Case 3: Relative URLs only -> falls back to DefaultFallbackWSURLs
	srv3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"gateways":[{"id":"gw-1","url":"/ws-gw1"}]}`))
	}))
	defer srv3.Close()

	cli3 := NewHTTPClient(srv3.URL, 5*time.Second)
	got3 := cli3.DiscoverWSEndpoints(context.Background())
	if !reflect.DeepEqual(got3, DefaultFallbackWSURLs) {
		t.Fatalf("DiscoverWSEndpoints(fallback)=%v want %v", got3, DefaultFallbackWSURLs)
	}
}
