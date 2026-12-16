package capacity

import (
	"strings"
	"testing"
)

func TestParsePrometheusTextAndDeltas(t *testing.T) {
	const beforeRaw = `
# HELP process_cpu_seconds_total Total user and system CPU time spent in seconds.
process_cpu_seconds_total 1.50
process_resident_memory_bytes 52428800
go_memstats_heap_alloc_bytes 10485760
go_memstats_heap_inuse_bytes 20971520
go_memstats_alloc_bytes_total 104857600
go_goroutines 42
go_gc_duration_seconds_count 10
go_gc_duration_seconds_sum 0.010
im_gateway_active_connections 0
im_delivery_events_total{result="ok",topic="im.message.accepted"} 100
im_delivery_events_total{result="error",topic="im.message.accepted"} 1
`
	const peakRaw = `
process_cpu_seconds_total 2.25
process_resident_memory_bytes 104857600
go_memstats_heap_alloc_bytes 41943040
go_memstats_heap_inuse_bytes 62914560
go_memstats_alloc_bytes_total 157286400
go_goroutines 2042
go_gc_duration_seconds_count 15
go_gc_duration_seconds_sum 0.025
im_gateway_active_connections 1000
im_delivery_events_total{result="error",topic="im.message.accepted"} 1
`
	const afterRaw = `
process_cpu_seconds_total 2.50
process_resident_memory_bytes 73400320
go_memstats_heap_alloc_bytes 15728640
go_memstats_heap_inuse_bytes 26214400
go_memstats_alloc_bytes_total 167772160
go_goroutines 45
go_gc_duration_seconds_count 18
go_gc_duration_seconds_sum 0.030
im_gateway_active_connections 0
im_delivery_events_total{result="error",topic="im.message.accepted"} 2
`

	var b, p, a ServiceSnapshot
	b.Service, p.Service, a.Service = "gateway-1", "gateway-1", "gateway-1"
	parsePrometheusText(strings.NewReader(beforeRaw), &b)
	parsePrometheusText(strings.NewReader(peakRaw), &p)
	parsePrometheusText(strings.NewReader(afterRaw), &a)

	deltas := ComputeServiceDeltas(
		map[string]ServiceSnapshot{"gateway-1": b},
		map[string]ServiceSnapshot{"gateway-1": p},
		map[string]ServiceSnapshot{"gateway-1": a},
	)
	if len(deltas) != 1 {
		t.Fatalf("expected 1 delta, got %d", len(deltas))
	}
	d := deltas[0]
	if d.CPUMs != 1000 {
		t.Fatalf("expected CPUMs=1000, got %.2f", d.CPUMs)
	}
	if d.AllocMiB != 60 {
		t.Fatalf("expected AllocMiB=60, got %.2f", d.AllocMiB)
	}
	if d.PeakRSSMiB != 100 || d.AfterRSSMiB != 70 {
		t.Fatalf("unexpected RSS MiB peak=%.2f after=%.2f", d.PeakRSSMiB, d.AfterRSSMiB)
	}
	if d.PeakHeapMiB != 60 || d.AfterHeapMiB != 25 {
		t.Fatalf("unexpected Heap MiB peak=%.2f after=%.2f", d.PeakHeapMiB, d.AfterHeapMiB)
	}
	if d.PeakGoroutines != 2042 || d.AfterGoroutines != 45 {
		t.Fatalf("unexpected goroutines peak=%.0f after=%.0f", d.PeakGoroutines, d.AfterGoroutines)
	}
	if d.PeakActiveConns != 1000 || d.AfterActiveConns != 0 {
		t.Fatalf("unexpected active conns peak=%.0f after=%.0f", d.PeakActiveConns, d.AfterActiveConns)
	}
	if d.GCCountDelta != 8 || d.GCPauseMsDelta != 20 {
		t.Fatalf("unexpected GC delta count=%.0f pause=%.2f", d.GCCountDelta, d.GCPauseMsDelta)
	}
	if d.DeliveryErrDelta != 1 {
		t.Fatalf("expected DeliveryErrDelta=1, got %.0f", d.DeliveryErrDelta)
	}
}

func TestIsContiguousSeqs(t *testing.T) {
	if !isContiguousSeqs(map[uint64]struct{}{1: {}, 2: {}, 3: {}}) {
		t.Fatal("expected 1..3 contiguous")
	}
	if isContiguousSeqs(map[uint64]struct{}{1: {}, 3: {}}) {
		t.Fatal("expected gap at 2 to fail")
	}
	if isContiguousSeqs(map[uint64]struct{}{2: {}, 3: {}}) {
		t.Fatal("expected missing 1 to fail")
	}
	if isContiguousSeqs(map[uint64]struct{}{}) {
		t.Fatal("expected empty set to fail")
	}
}
