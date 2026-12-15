package adapter

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRingBufferConcurrentDuplicateAndEviction(t *testing.T) {
	ring := NewMockRingBufferAdapter(2, slog.New(slog.NewTextHandler(io.Discard, nil)))
	send := func(user uint64) {
		if err := ring.Send(context.Background(), PushRecord{UserID: user, MsgID: 7}); err != nil {
			t.Error(err)
		}
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() { send(1) })
	}
	wg.Wait()
	if ring.Len() != 1 {
		t.Fatalf("retained %d copies, want 1", ring.Len())
	}
	send(2)
	send(1) // A duplicate does not refresh the eviction order.
	send(3)
	send(1) // The evicted key is eligible again.
	if got := ring.Query(0, false); len(got) != 2 || got[0].UserID != 3 || got[1].UserID != 1 {
		t.Fatalf("unexpected eviction order: %+v", got)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestWebhookCancellationAndRedaction(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		defer req.Body.Close()
		if deadline, ok := req.Context().Deadline(); !ok || time.Until(deadline) > 5*time.Second {
			t.Error("webhook request missing five-second limit")
		}
		cancel()
		return nil, errors.New("private-transport-error")
	})}
	wh := NewWebhookAdapter("https://example.invalid/?token=private-secret", client, nil)
	if err := wh.Send(ctx, PushRecord{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("caller cancellation lost: %v", err)
	}
	for _, url := range []string{"https://example.invalid/?token=private-secret", "http://%private-secret"} {
		wh := NewWebhookAdapter(url, client, nil)
		if err := wh.Send(context.Background(), PushRecord{}); err == nil || strings.Contains(err.Error(), "private-") {
			t.Fatal("expected sanitized request failure")
		}
	}
}

func TestWebhookDoesNotFollowRedirect(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			http.Redirect(w, r, "/ok", http.StatusFound)
			return
		}
		t.Error("unexpected redirected request")
	}))
	defer srv.Close()
	wh := NewWebhookAdapter(srv.URL, srv.Client(), nil)
	if err := wh.Send(context.Background(), PushRecord{}); err == nil {
		t.Fatal("redirect must not acknowledge a notification")
	}
}
