package adapter

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
)

// WebhookAdapter asynchronously POSTs offline push notifications as JSON to an external HTTP webhook.
type WebhookAdapter struct {
	url    string
	client *http.Client
	logger *slog.Logger
	sem    chan struct{}
	wg     sync.WaitGroup
}

var _ PushAdapter = (*WebhookAdapter)(nil)

// NewWebhookAdapter constructs an async HTTP webhook adapter with bounded concurrency.
func NewWebhookAdapter(webhookURL string, httpClient *http.Client, logger *slog.Logger) *WebhookAdapter {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 5 * time.Second}
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &WebhookAdapter{
		url:    strings.TrimSpace(webhookURL),
		client: httpClient,
		logger: logger,
		sem:    make(chan struct{}, 32),
	}
}

// Send enqueues an asynchronous HTTP POST to the configured webhook URL without blocking the Kafka consumer.
func (w *WebhookAdapter) Send(_ context.Context, rec PushRecord) error {
	if w.url == "" {
		return nil
	}

	payload, err := json.Marshal(rec)
	if err != nil {
		pushDispatchedTotal.WithLabelValues("webhook", "marshal_error").Inc()
		w.logger.Warn("push webhook marshal failed", slog.Any("error", err))
		return nil
	}

	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		w.sem <- struct{}{}
		defer func() { <-w.sem }()

		reqCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, w.url, bytes.NewReader(payload))
		if err != nil {
			pushDispatchedTotal.WithLabelValues("webhook", "error").Inc()
			w.logger.Warn("push webhook build request failed", slog.String("url", w.url), slog.Any("error", err))
			return
		}
		req.Header.Set("Content-Type", "application/json")

		resp, err := w.client.Do(req)
		if err != nil {
			pushDispatchedTotal.WithLabelValues("webhook", "error").Inc()
			w.logger.Warn("push webhook post failed",
				slog.String("url", w.url),
				slog.Uint64("user_id", rec.UserID),
				slog.Any("error", err),
			)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		_, _ = io.Copy(io.Discard, resp.Body)

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			pushDispatchedTotal.WithLabelValues("webhook", "non_2xx").Inc()
			w.logger.Warn("push webhook returned non-2xx",
				slog.String("url", w.url),
				slog.Int("status_code", resp.StatusCode),
				slog.Uint64("user_id", rec.UserID),
			)
			return
		}
		pushDispatchedTotal.WithLabelValues("webhook", "ok").Inc()
	}()
	return nil
}

// Wait blocks until all in-flight asynchronous webhook deliveries finish.
func (w *WebhookAdapter) Wait() {
	w.wg.Wait()
}
