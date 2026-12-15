package metrics

import (
	"encoding/json"
	"math"
	"strings"
	"sync"
	"testing"
	"time"
)

func almostEqual(a, b, eps float64) bool {
	return math.Abs(a-b) <= eps
}

func TestSummarize_EdgeCases(t *testing.T) {
	// Empty dataset
	empty := Summarize(nil)
	if empty.Count != 0 || empty.P50Ms != 0 || empty.P95Ms != 0 || empty.P99Ms != 0 || empty.AvgMs != 0 || empty.MaxMs != 0 {
		t.Fatalf("expected zero LatencyStats for empty input, got %+v", empty)
	}

	// Single element
	single := Summarize([]time.Duration{42500 * time.Microsecond}) // 42.5ms
	if single.Count != 1 {
		t.Fatalf("Count=%d want 1", single.Count)
	}
	for name, val := range map[string]float64{
		"min": single.MinMs,
		"avg": single.AvgMs,
		"p50": single.P50Ms,
		"p95": single.P95Ms,
		"p99": single.P99Ms,
		"max": single.MaxMs,
	} {
		if !almostEqual(val, 42.5, 0.001) {
			t.Fatalf("single %s=%.3f want 42.5", name, val)
		}
	}

	// Two elements
	two := Summarize([]time.Duration{20 * time.Millisecond, 10 * time.Millisecond})
	if two.MinMs != 10 || two.MaxMs != 20 || two.AvgMs != 15 || two.P50Ms != 10 || two.P95Ms != 20 || two.P99Ms != 20 {
		t.Fatalf("unexpected stats for 2 elements: %+v", two)
	}
}

func TestSummarize_SortedAndUnsorted100(t *testing.T) {
	sorted := make([]time.Duration, 100)
	unsorted := make([]time.Duration, 100)
	for i := 0; i < 100; i++ {
		d := time.Duration(i+1) * time.Millisecond
		sorted[i] = d
		// Reverse order + deterministic permutation
		unsorted[99-i] = d
	}

	s1 := Summarize(sorted)
	s2 := Summarize(unsorted)

	if s1 != s2 {
		t.Fatalf("sorted and unsorted summaries differ: sorted=%+v unsorted=%+v", s1, s2)
	}
	// Verify input slice was NOT mutated by Summarize
	if unsorted[0] != 100*time.Millisecond || unsorted[99] != 1*time.Millisecond {
		t.Fatalf("Summarize mutated caller's unsorted slice")
	}

	if s1.Count != 100 || s1.MinMs != 1 || s1.P50Ms != 50 || s1.P95Ms != 95 || s1.P99Ms != 99 || s1.MaxMs != 100 {
		t.Fatalf("unexpected 1..100ms stats: %+v", s1)
	}
	if !almostEqual(s1.AvgMs, 50.5, 0.001) {
		t.Fatalf("AvgMs=%.3f want 50.5", s1.AvgMs)
	}
}

func TestPercentileSorted_BoundaryValues(t *testing.T) {
	if got := PercentileSorted(nil, 50); got != 0 {
		t.Fatalf("empty percentile=%v want 0", got)
	}
	vals := []time.Duration{5 * time.Millisecond, 15 * time.Millisecond, 25 * time.Millisecond}
	if got := PercentileSorted(vals, 0); got != 5*time.Millisecond {
		t.Fatalf("p0=%v want 5ms", got)
	}
	if got := PercentileSorted(vals, -10); got != 5*time.Millisecond {
		t.Fatalf("p-10=%v want 5ms", got)
	}
	if got := PercentileSorted(vals, 100); got != 25*time.Millisecond {
		t.Fatalf("p100=%v want 25ms", got)
	}
	if got := PercentileSorted(vals, 120); got != 25*time.Millisecond {
		t.Fatalf("p120=%v want 25ms", got)
	}
}

func TestRecorder_ConcurrentAndNegativeClamp(t *testing.T) {
	rec := NewRecorder(16)
	rec.Record(-5 * time.Millisecond)

	var wg sync.WaitGroup
	for i := 1; i <= 50; i++ {
		wg.Add(1)
		go func(ms int) {
			defer wg.Done()
			rec.Record(time.Duration(ms) * time.Millisecond)
		}(i)
	}
	wg.Wait()

	if rec.Count() != 51 {
		t.Fatalf("Count=%d want 51", rec.Count())
	}
	s := rec.Summary()
	if s.MinMs != 0 || s.MaxMs != 50 {
		t.Fatalf("unexpected concurrent summary: %+v", s)
	}
}

func TestBenchReport_RenderFormats(t *testing.T) {
	rep := &BenchReport{
		APIURL:                   "http://127.0.0.1:8080",
		Gateways:                 []string{"ws://127.0.0.1:8881/ws", "ws://127.0.0.1:8882/ws"},
		Pairs:                    10,
		ActiveConnections:        20,
		MsgsPerPair:              20,
		TotalTargetMsgs:          200,
		RatePerSender:            0,
		DurationMs:               1250.5,
		ConnectAuth:              LatencyStats{Count: 20, P50Ms: 8.1, P95Ms: 14.2, P99Ms: 18.9, AvgMs: 9.0, MaxMs: 19.5},
		SendAckRTT:               LatencyStats{Count: 200, P50Ms: 3.4, P95Ms: 7.8, P99Ms: 11.2, AvgMs: 4.1, MaxMs: 13.0},
		E2ELatency:               LatencyStats{Count: 200, P50Ms: 6.2, P95Ms: 12.5, P99Ms: 17.4, AvgMs: 7.0, MaxMs: 21.1},
		SentCount:                200,
		AckedCount:               200,
		DeliveredCount:           200,
		DuplicateAckCount:        3,
		DuplicatePushCount:       4,
		AckFailedCount:           0,
		RateLimitedCount:         0,
		ErrorCount:               0,
		UplinkThroughputMsgSec:   159.94,
		DeliveryThroughputMsgSec: 155.52,
		DeliveryCompletenessPct:  100.0,
		Passed:                   true,
	}

	// Table
	tableOut, err := rep.Render("table")
	if err != nil {
		t.Fatalf("Render(table) error: %v", err)
	}
	for _, want := range []string{
		"PASS", "WS Connect+Auth", "SendAck RTT", "E2E Cross-GW Delivery", "100.00%", "159.94 msg/s",
		"Delivery Throughput", "155.52 msg/s", "Duplicate ACKs", "Duplicate Pushes", "Invalid ACKs", "Invalid Pushes",
	} {
		if !strings.Contains(tableOut, want) {
			t.Fatalf("table output missing %q:\n%s", want, tableOut)
		}
	}

	// Markdown
	mdOut, err := rep.Render("markdown")
	if err != nil {
		t.Fatalf("Render(markdown) error: %v", err)
	}
	for _, want := range []string{
		"## im-ddd Distributed Benchmark Report (PASS)", "| Metric | Count | P50 (ms)", "| SendAck RTT | 200 |", "**PASS**",
		"| Delivery Throughput | 155.52 msg/s |", "| Duplicate ACKs | 3 |", "| Duplicate Pushes | 4 |",
		"| Invalid ACKs | 0 |", "| Invalid Pushes | 0 |",
	} {
		if !strings.Contains(mdOut, want) {
			t.Fatalf("markdown output missing %q:\n%s", want, mdOut)
		}
	}

	// JSON round-trip
	jsonOut, err := rep.Render("json")
	if err != nil {
		t.Fatalf("Render(json) error: %v", err)
	}
	var decoded BenchReport
	if err := json.Unmarshal([]byte(jsonOut), &decoded); err != nil {
		t.Fatalf("Render(json) produced invalid JSON: %v\n%s", err, jsonOut)
	}
	if !decoded.Passed || decoded.AckedCount != 200 || decoded.DeliveredCount != 200 || decoded.E2ELatency.P99Ms != 17.4 {
		t.Fatalf("JSON round-trip mismatch: %+v", decoded)
	}
	for _, want := range []string{
		`"uplink_throughput_msg_per_sec": 159.94`, `"delivery_throughput_msg_per_sec": 155.52`,
		`"duplicate_ack_count": 3`, `"duplicate_push_count": 4`, `"invalid_ack_count": 0`, `"invalid_push_count": 0`,
	} {
		if !strings.Contains(jsonOut, want) {
			t.Fatalf("json output missing %q:\n%s", want, jsonOut)
		}
	}

	// Invalid format
	if _, err := rep.Render("xml"); err == nil {
		t.Fatalf("expected error for unsupported format")
	}

	// Default JSON omits by_position when empty.
	if strings.Contains(jsonOut, `"by_position"`) {
		t.Fatalf("expected by_position omitted when empty:\n%s", jsonOut)
	}

	// With ByPosition populated, table/markdown/json all include breakdown.
	rep.ByPosition = []PositionLatencyStats{
		{
			Position:   1,
			SendAckRTT: LatencyStats{Count: 10, P50Ms: 5.0, P99Ms: 9.5},
			E2ELatency: LatencyStats{Count: 10, P50Ms: 12.0, P99Ms: 18.0},
		},
	}
	posTable, err := rep.Render("table")
	if err != nil || !strings.Contains(posTable, "POS") || !strings.Contains(posTable, "9.50") {
		t.Fatalf("table with by_position failed: err=%v\n%s", err, posTable)
	}
	posMD, err := rep.Render("markdown")
	if err != nil || !strings.Contains(posMD, "| Position | ACK Count |") || !strings.Contains(posMD, "| 1 | 10 | 5.00 | 9.50 | 10 | 12.00 | 18.00 |") {
		t.Fatalf("markdown with by_position failed: err=%v\n%s", err, posMD)
	}
	posJSON, err := rep.Render("json")
	if err != nil || !strings.Contains(posJSON, `"by_position"`) || !strings.Contains(posJSON, `"position": 1`) {
		t.Fatalf("json with by_position failed: err=%v\n%s", err, posJSON)
	}
}
