package adapter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

// WebhookAdapter requires a successful POST before Kafka can commit the record.
type WebhookAdapter struct {
	url    string
	client *http.Client
	logger *slog.Logger
}

var _ PushAdapter = (*WebhookAdapter)(nil)

// NewWebhookAdapter constructs a synchronous HTTP webhook adapter.
func NewWebhookAdapter(webhookURL string, httpClient *http.Client, logger *slog.Logger) *WebhookAdapter {
	if httpClient == nil {
		httpClient = &http.Client{}
	}
	// Don't turn redirects into successful GETs or forward notifications elsewhere.
	client := *httpClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if logger == nil {
		logger = slog.Default()
	}
	return &WebhookAdapter{
		url:    strings.TrimSpace(webhookURL),
		client: &client,
		logger: logger,
	}
}

// Send can be retried after an ambiguous outcome; receivers must honor Idempotency-Key.
func (w *WebhookAdapter) Send(ctx context.Context, rec PushRecord) error {
	if w.url == "" {
		return nil
	}

	payload, err := json.Marshal(rec)
	if err != nil {
		pushDispatchedTotal.WithLabelValues("webhook", "marshal_error").Inc()
		return errors.New("push webhook: marshal failed")
	}

	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, w.url, bytes.NewReader(payload))
	if err != nil {
		pushDispatchedTotal.WithLabelValues("webhook", "error").Inc()
		return errors.New("push webhook: build request failed")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", rec.idempotencyKey())

	resp, err := w.client.Do(req)
	if err != nil {
		pushDispatchedTotal.WithLabelValues("webhook", "error").Inc()
		if reqCtx.Err() != nil {
			return reqCtx.Err()
		}
		// net/http errors can contain the full URL, including credentials.
		return errors.New("push webhook: post failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		pushDispatchedTotal.WithLabelValues("webhook", "non_2xx").Inc()
		w.logger.WarnContext(ctx, "push webhook returned non-2xx", slog.Int("status_code", resp.StatusCode))
		return fmt.Errorf("push webhook: HTTP %d", resp.StatusCode)
	}
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		pushDispatchedTotal.WithLabelValues("webhook", "error").Inc()
		if reqCtx.Err() != nil {
			return reqCtx.Err()
		}
		return errors.New("push webhook: read response failed")
	}
	pushDispatchedTotal.WithLabelValues("webhook", "ok").Inc()
	return nil
}
