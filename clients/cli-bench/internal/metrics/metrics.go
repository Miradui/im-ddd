package metrics

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"text/tabwriter"
	"time"
)

// LatencyStats holds millisecond latency summary statistics.
type LatencyStats struct {
	Count int     `json:"count"`
	MinMs float64 `json:"min_ms"`
	AvgMs float64 `json:"avg_ms"`
	P50Ms float64 `json:"p50_ms"`
	P95Ms float64 `json:"p95_ms"`
	P99Ms float64 `json:"p99_ms"`
	MaxMs float64 `json:"max_ms"`
}

// Recorder is a concurrency-safe latency sample accumulator.
type Recorder struct {
	mu      sync.Mutex
	samples []time.Duration
}

// NewRecorder creates a Recorder with optional initial capacity.
func NewRecorder(capHint int) *Recorder {
	if capHint < 0 {
		capHint = 0
	}
	return &Recorder{
		samples: make([]time.Duration, 0, capHint),
	}
}

// Record appends a latency observation. Negative durations are clamped to 0.
func (r *Recorder) Record(d time.Duration) {
	if d < 0 {
		d = 0
	}
	r.mu.Lock()
	r.samples = append(r.samples, d)
	r.mu.Unlock()
}

// Count returns the number of recorded samples.
func (r *Recorder) Count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.samples)
}

// Summary computes LatencyStats over all recorded samples.
func (r *Recorder) Summary() LatencyStats {
	r.mu.Lock()
	cp := make([]time.Duration, len(r.samples))
	copy(cp, r.samples)
	r.mu.Unlock()
	return Summarize(cp)
}

// Summarize computes LatencyStats from an arbitrary (sorted or unsorted) slice of durations.
// It does not mutate the input slice.
func Summarize(samples []time.Duration) LatencyStats {
	n := len(samples)
	if n == 0 {
		return LatencyStats{}
	}
	sorted := make([]time.Duration, n)
	copy(sorted, samples)
	slices.Sort(sorted)

	var sumNs float64
	for _, d := range sorted {
		sumNs += float64(d.Nanoseconds())
	}

	return LatencyStats{
		Count: n,
		MinMs: round3(durToMs(sorted[0])),
		AvgMs: round3((sumNs / float64(n)) / 1e6),
		P50Ms: round3(durToMs(PercentileSorted(sorted, 50))),
		P95Ms: round3(durToMs(PercentileSorted(sorted, 95))),
		P99Ms: round3(durToMs(PercentileSorted(sorted, 99))),
		MaxMs: round3(durToMs(sorted[n-1])),
	}
}

// PercentileSorted returns the nearest-rank p-th percentile (0 <= p <= 100) from a pre-sorted slice.
func PercentileSorted(sorted []time.Duration, p float64) time.Duration {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	if p <= 0 {
		return sorted[0]
	}
	if p >= 100 {
		return sorted[n-1]
	}
	rank := int(math.Ceil((p / 100.0) * float64(n)))
	idx := rank - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return sorted[idx]
}

func durToMs(d time.Duration) float64 {
	return float64(d.Nanoseconds()) / 1e6
}

func round3(v float64) float64 {
	return math.Round(v*1000) / 1000
}

// PositionLatencyStats summarizes ACK and delivery latency for one 1-based send position per pair.
type PositionLatencyStats struct {
	Position   int          `json:"position"`
	SendAckRTT LatencyStats `json:"send_ack_rtt_ms"`
	E2ELatency LatencyStats `json:"e2e_delivery_latency_ms"`
}

// BenchReport captures the full outcome of a distributed benchmark run.
type BenchReport struct {
	APIURL                   string                 `json:"api_url"`
	Gateways                 []string               `json:"gateways"`
	Pairs                    int                    `json:"pairs"`
	ActiveConnections        int                    `json:"active_connections"`
	MsgsPerPair              int                    `json:"msgs_per_pair"`
	TotalTargetMsgs          int                    `json:"total_target_msgs"`
	RatePerSender            float64                `json:"rate_per_sender"`
	DurationMs               float64                `json:"duration_ms"`
	ConnectAuth              LatencyStats           `json:"connect_auth_ms"`
	SendAckRTT               LatencyStats           `json:"send_ack_rtt_ms"`
	E2ELatency               LatencyStats           `json:"e2e_delivery_latency_ms"`
	ByPosition               []PositionLatencyStats `json:"by_position,omitempty"`
	SentCount                int64                  `json:"sent_count"`
	AckedCount               int64        `json:"acked_count"`
	DeliveredCount           int64        `json:"delivered_count"`
	DuplicateAckCount        int64        `json:"duplicate_ack_count"`
	DuplicatePushCount       int64        `json:"duplicate_push_count"`
	InvalidAckCount          int64        `json:"invalid_ack_count"`
	InvalidPushCount         int64        `json:"invalid_push_count"`
	AckFailedCount           int64        `json:"ack_failed_count"`
	RateLimitedCount         int64        `json:"rate_limited_count"`
	ErrorCount               int64        `json:"error_count"`
	UplinkThroughputMsgSec   float64      `json:"uplink_throughput_msg_per_sec"`
	DeliveryThroughputMsgSec float64      `json:"delivery_throughput_msg_per_sec"`
	DeliveryCompletenessPct  float64      `json:"delivery_completeness_pct"`
	Passed                   bool         `json:"passed"`
}

// Render formats the BenchReport as "table", "markdown", or "json".
func (r *BenchReport) Render(format string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "", "table":
		return r.RenderTable(), nil
	case "markdown", "md":
		return r.RenderMarkdown(), nil
	case "json":
		return r.RenderJSON()
	default:
		return "", fmt.Errorf("unsupported output format %q (expected table|markdown|json)", format)
	}
}

// RenderJSON renders the BenchReport as indented JSON.
func (r *BenchReport) RenderJSON() (string, error) {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return "", err
	}
	return string(b) + "\n", nil
}

// RenderTable renders the BenchReport as a clean aligned terminal table.
func (r *BenchReport) RenderTable() string {
	var buf bytes.Buffer
	status := "PASS"
	if !r.Passed {
		status = "FAIL"
	}

	fmt.Fprintf(&buf, "=== im-ddd Distributed Benchmark Report [%s] ===\n", status)
	fmt.Fprintf(&buf, "API: %s | Gateways: %s\n", r.APIURL, strings.Join(r.Gateways, ", "))
	fmt.Fprintf(&buf, "Pairs: %d (%d WS conns) | Msgs/Pair: %d (Total: %d) | Rate Cap: %s | Elapsed: %.2fs\n\n",
		r.Pairs, r.ActiveConnections, r.MsgsPerPair, r.TotalTargetMsgs, formatRate(r.RatePerSender), r.DurationMs/1000.0)

	tw := tabwriter.NewWriter(&buf, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "METRIC\tCOUNT\tP50 (ms)\tP95 (ms)\tP99 (ms)\tAVG (ms)\tMAX (ms)")
	fmt.Fprintln(tw, "------\t-----\t--------\t--------\t--------\t--------\t--------")
	writeLatencyRow(tw, "WS Connect+Auth", r.ConnectAuth)
	writeLatencyRow(tw, "SendAck RTT", r.SendAckRTT)
	writeLatencyRow(tw, "E2E Cross-GW Delivery", r.E2ELatency)
	_ = tw.Flush()

	fmt.Fprintln(&buf)
	tw2 := tabwriter.NewWriter(&buf, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw2, "SUMMARY\tVALUE")
	fmt.Fprintln(tw2, "-------\t-----")
	fmt.Fprintf(tw2, "Uplink Throughput (ACK)\t%.2f msg/s\n", r.UplinkThroughputMsgSec)
	fmt.Fprintf(tw2, "Delivery Throughput\t%.2f msg/s\n", r.DeliveryThroughputMsgSec)
	fmt.Fprintf(tw2, "Sent / Acked / Delivered\t%d / %d / %d\n", r.SentCount, r.AckedCount, r.DeliveredCount)
	fmt.Fprintf(tw2, "Delivery Completeness\t%.2f%% (%d/%d)\n", r.DeliveryCompletenessPct, r.DeliveredCount, r.AckedCount)
	fmt.Fprintf(tw2, "Duplicate ACKs\t%d\n", r.DuplicateAckCount)
	fmt.Fprintf(tw2, "Duplicate Pushes\t%d\n", r.DuplicatePushCount)
	fmt.Fprintf(tw2, "Invalid ACKs\t%d\n", r.InvalidAckCount)
	fmt.Fprintf(tw2, "Invalid Pushes\t%d\n", r.InvalidPushCount)
	fmt.Fprintf(tw2, "Ack Failures\t%d\n", r.AckFailedCount)
	fmt.Fprintf(tw2, "Rate Limited (429)\t%d\n", r.RateLimitedCount)
	fmt.Fprintf(tw2, "Total Errors\t%d\n", r.ErrorCount)
	fmt.Fprintf(tw2, "Verdict\t%s\n", status)
	_ = tw2.Flush()

	if len(r.ByPosition) > 0 {
		fmt.Fprintln(&buf)
		tw3 := tabwriter.NewWriter(&buf, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw3, "POS\tACK N\tACK P50\tACK P99\tDELIV N\tDELIV P50\tDELIV P99")
		fmt.Fprintln(tw3, "---\t-----\t-------\t-------\t-------\t---------\t---------")
		for _, pos := range r.ByPosition {
			fmt.Fprintf(tw3, "%d\t%d\t%.2f\t%.2f\t%d\t%.2f\t%.2f\n",
				pos.Position,
				pos.SendAckRTT.Count, pos.SendAckRTT.P50Ms, pos.SendAckRTT.P99Ms,
				pos.E2ELatency.Count, pos.E2ELatency.P50Ms, pos.E2ELatency.P99Ms,
			)
		}
		_ = tw3.Flush()
	}

	return buf.String()
}

func writeLatencyRow(tw *tabwriter.Writer, name string, s LatencyStats) {
	fmt.Fprintf(tw, "%s\t%d\t%.2f\t%.2f\t%.2f\t%.2f\t%.2f\n",
		name, s.Count, s.P50Ms, s.P95Ms, s.P99Ms, s.AvgMs, s.MaxMs)
}

// RenderMarkdown renders the BenchReport as GitHub-flavored Markdown tables.
func (r *BenchReport) RenderMarkdown() string {
	var buf bytes.Buffer
	status := "PASS"
	if !r.Passed {
		status = "FAIL"
	}

	fmt.Fprintf(&buf, "## im-ddd Distributed Benchmark Report (%s)\n\n", status)
	fmt.Fprintf(&buf, "- **API**: `%s`\n", r.APIURL)
	fmt.Fprintf(&buf, "- **Gateways**: `%s`\n", strings.Join(r.Gateways, "`, `"))
	fmt.Fprintf(&buf, "- **Topology**: %d pairs (%d active WS connections), %d msgs/pair (%d total), rate cap: %s\n",
		r.Pairs, r.ActiveConnections, r.MsgsPerPair, r.TotalTargetMsgs, formatRate(r.RatePerSender))
	fmt.Fprintf(&buf, "- **Elapsed**: %.2fs\n\n", r.DurationMs/1000.0)

	fmt.Fprintln(&buf, "| Metric | Count | P50 (ms) | P95 (ms) | P99 (ms) | Avg (ms) | Max (ms) |")
	fmt.Fprintln(&buf, "| --- | ---: | ---: | ---: | ---: | ---: | ---: |")
	writeMDLatencyRow(&buf, "WS Connect+Auth", r.ConnectAuth)
	writeMDLatencyRow(&buf, "SendAck RTT", r.SendAckRTT)
	writeMDLatencyRow(&buf, "E2E Cross-GW Delivery", r.E2ELatency)

	fmt.Fprintln(&buf)
	fmt.Fprintln(&buf, "| Summary | Value |")
	fmt.Fprintln(&buf, "| --- | --- |")
	fmt.Fprintf(&buf, "| Uplink Throughput (ACK) | %.2f msg/s |\n", r.UplinkThroughputMsgSec)
	fmt.Fprintf(&buf, "| Delivery Throughput | %.2f msg/s |\n", r.DeliveryThroughputMsgSec)
	fmt.Fprintf(&buf, "| Sent / Acked / Delivered | %d / %d / %d |\n", r.SentCount, r.AckedCount, r.DeliveredCount)
	fmt.Fprintf(&buf, "| Delivery Completeness | %.2f%% (%d/%d) |\n", r.DeliveryCompletenessPct, r.DeliveredCount, r.AckedCount)
	fmt.Fprintf(&buf, "| Duplicate ACKs | %d |\n", r.DuplicateAckCount)
	fmt.Fprintf(&buf, "| Duplicate Pushes | %d |\n", r.DuplicatePushCount)
	fmt.Fprintf(&buf, "| Invalid ACKs | %d |\n", r.InvalidAckCount)
	fmt.Fprintf(&buf, "| Invalid Pushes | %d |\n", r.InvalidPushCount)
	fmt.Fprintf(&buf, "| Ack Failures | %d |\n", r.AckFailedCount)
	fmt.Fprintf(&buf, "| Rate Limited (429) | %d |\n", r.RateLimitedCount)
	fmt.Fprintf(&buf, "| Total Errors | %d |\n", r.ErrorCount)
	fmt.Fprintf(&buf, "| Verdict | **%s** |\n", status)

	if len(r.ByPosition) > 0 {
		fmt.Fprintln(&buf)
		fmt.Fprintln(&buf, "| Position | ACK Count | ACK P50 (ms) | ACK P99 (ms) | Delivery Count | Delivery P50 (ms) | Delivery P99 (ms) |")
		fmt.Fprintln(&buf, "| ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
		for _, pos := range r.ByPosition {
			fmt.Fprintf(&buf, "| %d | %d | %.2f | %.2f | %d | %.2f | %.2f |\n",
				pos.Position,
				pos.SendAckRTT.Count, pos.SendAckRTT.P50Ms, pos.SendAckRTT.P99Ms,
				pos.E2ELatency.Count, pos.E2ELatency.P50Ms, pos.E2ELatency.P99Ms,
			)
		}
	}

	return buf.String()
}

func writeMDLatencyRow(buf *bytes.Buffer, name string, s LatencyStats) {
	fmt.Fprintf(buf, "| %s | %d | %.2f | %.2f | %.2f | %.2f | %.2f |\n",
		name, s.Count, s.P50Ms, s.P95Ms, s.P99Ms, s.AvgMs, s.MaxMs)
}

func formatRate(rate float64) string {
	if rate <= 0 {
		return "unlimited"
	}
	return fmt.Sprintf("%.1f msg/s/sender", rate)
}
