package capacity

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/hxf/im-ddd/clients/cli-bench/internal/metrics"
)

// Config controls one M6.5 capacity or soak scenario execution.
type Config struct {
	Scenario       string
	APIURL         string
	WSURLs         []string
	MetricTargets  []MetricTarget
	Timeout        time.Duration
	AuthWorkers    int
	DialWorkers    int

	// Idle / Reconnect options
	Conns          int
	Users          int
	Hold           time.Duration
	Heartbeat      time.Duration
	ProbeMsgs      int
	ReconnectWaves int

	// Single / MultiDevice / Hotspot / Group options
	Pairs          int
	Devices        int
	Members        int
	Senders        int
	MsgsPerSender  int
	RatePerSender  float64
	PullVerify     int

	// Soak options
	Duration       time.Duration
	SampleInterval time.Duration
	FloodEvery     time.Duration
	FloodMsgs      int
	GroupEvery     time.Duration
}

// SoakSample records one periodic telemetry window during a sustained soak run.
type SoakSample struct {
	ElapsedSec       float64                    `json:"elapsed_sec"`
	WindowSent       int64                      `json:"window_sent"`
	WindowAcked      int64                      `json:"window_acked"`
	WindowDelivered  int64                      `json:"window_delivered"`
	WindowErrors     int64                      `json:"window_errors"`
	AckP50Ms         float64                    `json:"ack_p50_ms"`
	AckP99Ms         float64                    `json:"ack_p99_ms"`
	DeliveryP50Ms    float64                    `json:"delivery_p50_ms"`
	DeliveryP99Ms    float64                    `json:"delivery_p99_ms"`
	FloodEvents      int                        `json:"flood_events,omitempty"`
	GroupWaves       int                        `json:"group_waves,omitempty"`
	Services         map[string]ServiceSnapshot `json:"services,omitempty"`
}

// Report is the unified structured output for all M6.5 capacity scenarios.
type Report struct {
	Scenario            string                 `json:"scenario"`
	APIURL              string                 `json:"api_url"`
	Gateways            []string               `json:"gateways"`
	StartedAt           time.Time              `json:"started_at"`
	DurationMs          float64                `json:"duration_ms"`
	ProvisionDurationMs float64                `json:"provision_duration_ms"`
	ActiveConnections   int                    `json:"active_connections"`
	TargetConnections   int                    `json:"target_connections,omitempty"`
	FanoutMode          string                 `json:"fanout_mode,omitempty"`
	SentCount           int64                  `json:"sent_count"`
	AckedCount          int64                  `json:"acked_count"`
	ExpectedDeliveries  int64                  `json:"expected_deliveries"`
	ActualDeliveries    int64                  `json:"actual_deliveries"`
	SelfSyncDeliveries  int64                  `json:"self_sync_deliveries,omitempty"`
	DuplicateCount      int64                  `json:"duplicate_count"`
	ErrorCount          int64                  `json:"error_count"`
	RateLimitedCount    int64                  `json:"rate_limited_count"`
	SeqContiguous       *bool                  `json:"seq_contiguous,omitempty"`
	PullVerified        int                    `json:"pull_verified,omitempty"`
	CompletenessRatio   float64                `json:"completeness_ratio"`
	ThroughputMsgPerSec float64                `json:"throughput_msg_per_sec,omitempty"`
	DeliveryPerSec      float64                `json:"delivery_per_sec,omitempty"`
	ConnectAuth         metrics.LatencyStats   `json:"connect_auth_ms"`
	SendAckRTT          metrics.LatencyStats   `json:"send_ack_rtt_ms"`
	DeliveryLatency     metrics.LatencyStats   `json:"delivery_latency_ms"`
	ReconnectLatency    metrics.LatencyStats   `json:"reconnect_latency_ms,omitempty"`
	Notes               []string               `json:"notes,omitempty"`
	Services            []ServiceDelta         `json:"services,omitempty"`
	SoakSamples         []SoakSample           `json:"soak_samples,omitempty"`
	Passed              bool                   `json:"passed"`
}

// Render formats the capacity report as json or markdown.
func (r *Report) Render(format string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "json":
		b, err := json.MarshalIndent(r, "", "  ")
		if err != nil {
			return "", err
		}
		return string(b) + "\n", nil
	case "", "table", "markdown":
		return r.renderMarkdown(), nil
	default:
		return "", fmt.Errorf("unsupported output format %q (expected json | markdown | table)", format)
	}
}

func (r *Report) renderMarkdown() string {
	var sb strings.Builder
	status := "PASS"
	if !r.Passed {
		status = "FAIL"
	}
	fmt.Fprintf(&sb, "## Capacity Scenario: `%s` [%s]\n\n", r.Scenario, status)
	fmt.Fprintf(&sb, "- Duration: `%.1f ms` (provision: `%.1f ms`)\n", r.DurationMs, r.ProvisionDurationMs)
	fmt.Fprintf(&sb, "- Active Connections: `%d`", r.ActiveConnections)
	if r.FanoutMode != "" {
		fmt.Fprintf(&sb, " | FanoutMode: `%s`", r.FanoutMode)
	}
	sb.WriteString("\n")
	fmt.Fprintf(&sb, "- Sent/Acked: `%d / %d` | Deliveries: `%d / %d` (`%.2f%%`) | Dup: `%d` | Errors: `%d` | 429: `%d`\n",
		r.SentCount, r.AckedCount, r.ActualDeliveries, r.ExpectedDeliveries, r.CompletenessRatio*100,
		r.DuplicateCount, r.ErrorCount, r.RateLimitedCount)
	if r.ConnectAuth.Count > 0 {
		fmt.Fprintf(&sb, "- Connect+Auth (ms): P50=`%.2f` P95=`%.2f` P99=`%.2f` Max=`%.2f` (n=%d)\n",
			r.ConnectAuth.P50Ms, r.ConnectAuth.P95Ms, r.ConnectAuth.P99Ms, r.ConnectAuth.MaxMs, r.ConnectAuth.Count)
	}
	if r.ReconnectLatency.Count > 0 {
		fmt.Fprintf(&sb, "- Reconnect Storm (ms): P50=`%.2f` P95=`%.2f` P99=`%.2f` Max=`%.2f` (n=%d)\n",
			r.ReconnectLatency.P50Ms, r.ReconnectLatency.P95Ms, r.ReconnectLatency.P99Ms, r.ReconnectLatency.MaxMs, r.ReconnectLatency.Count)
	}
	if r.SendAckRTT.Count > 0 {
		fmt.Fprintf(&sb, "- Send ACK RTT (ms): P50=`%.2f` P95=`%.2f` P99=`%.2f` Max=`%.2f` (n=%d)\n",
			r.SendAckRTT.P50Ms, r.SendAckRTT.P95Ms, r.SendAckRTT.P99Ms, r.SendAckRTT.MaxMs, r.SendAckRTT.Count)
	}
	if r.DeliveryLatency.Count > 0 {
		fmt.Fprintf(&sb, "- Delivery Latency (ms): P50=`%.2f` P95=`%.2f` P99=`%.2f` Max=`%.2f` (n=%d)\n",
			r.DeliveryLatency.P50Ms, r.DeliveryLatency.P95Ms, r.DeliveryLatency.P99Ms, r.DeliveryLatency.MaxMs, r.DeliveryLatency.Count)
	}
	if len(r.Notes) > 0 {
		for _, n := range r.Notes {
			fmt.Fprintf(&sb, "- Note: %s\n", n)
		}
	}
	if len(r.Services) > 0 {
		sb.WriteString("\n| Service | CPU ms | Alloc MiB | RSS Peak/After MiB | Heap Peak/After MiB | Goroutines Peak/After | GC Δ / ms | Peak Conns |\n")
		sb.WriteString("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
		for _, s := range r.Services {
			fmt.Fprintf(&sb, "| %s | %.1f | %.1f | %.1f / %.1f | %.1f / %.1f | %.0f / %.0f | %.0f / %.1f | %.0f |\n",
				s.Service, s.CPUMs, s.AllocMiB,
				s.PeakRSSMiB, s.AfterRSSMiB,
				s.PeakHeapMiB, s.AfterHeapMiB,
				s.PeakGoroutines, s.AfterGoroutines,
				s.GCCountDelta, s.GCPauseMsDelta, s.PeakActiveConns)
		}
	}
	return sb.String()
}
