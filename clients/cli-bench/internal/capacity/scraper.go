package capacity

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// MetricTarget identifies one service's Prometheus /metrics endpoint.
type MetricTarget struct {
	Name string
	URL  string
}

// ServiceSnapshot holds point-in-time runtime and IM metrics scraped from one service.
type ServiceSnapshot struct {
	Service        string  `json:"service"`
	CPUSeconds     float64 `json:"cpu_seconds"`
	RSSBytes       float64 `json:"rss_bytes"`
	HeapAllocBytes float64 `json:"heap_alloc_bytes"`
	HeapInuseBytes float64 `json:"heap_inuse_bytes"`
	TotalAllocByte float64 `json:"total_alloc_bytes"`
	Goroutines     float64 `json:"goroutines"`
	GCCount        float64 `json:"gc_count"`
	GCPauseSeconds float64 `json:"gc_pause_seconds"`
	ActiveConns    float64 `json:"active_conns"`
	SlowDrops      float64 `json:"slow_drops"`
	RateLimited    float64 `json:"rate_limited"`
	DeliveryErrors float64 `json:"delivery_errors"`
	OutboxFailed   float64 `json:"outbox_failed"`
	ScrapeError    string  `json:"scrape_error,omitempty"`
}

// ServiceDelta summarizes resource consumption between a before and peak/after snapshot.
type ServiceDelta struct {
	Service           string  `json:"service"`
	CPUMs             float64 `json:"cpu_ms"`
	AllocMiB          float64 `json:"alloc_mib"`
	BeforeRSSMiB      float64 `json:"before_rss_mib"`
	PeakRSSMiB        float64 `json:"peak_rss_mib"`
	AfterRSSMiB       float64 `json:"after_rss_mib"`
	BeforeHeapMiB     float64 `json:"before_heap_mib"`
	PeakHeapMiB       float64 `json:"peak_heap_mib"`
	AfterHeapMiB      float64 `json:"after_heap_mib"`
	BeforeGoroutines  float64 `json:"before_goroutines"`
	PeakGoroutines    float64 `json:"peak_goroutines"`
	AfterGoroutines   float64 `json:"after_goroutines"`
	GCCountDelta      float64 `json:"gc_count_delta"`
	GCPauseMsDelta    float64 `json:"gc_pause_ms_delta"`
	PeakActiveConns   float64 `json:"peak_active_conns"`
	AfterActiveConns  float64 `json:"after_active_conns"`
	SlowDropsDelta    float64 `json:"slow_drops_delta"`
	RateLimitedDelta  float64 `json:"rate_limited_delta"`
	DeliveryErrDelta  float64 `json:"delivery_err_delta"`
	OutboxFailedDelta float64 `json:"outbox_failed_delta"`
}

// ParseMetricTargets parses "name=url,name2=url2" into MetricTarget entries.
func ParseMetricTargets(raw string) []MetricTarget {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return DefaultMetricTargets()
	}
	parts := strings.Split(raw, ",")
	out := make([]MetricTarget, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		name, urlStr, ok := strings.Cut(p, "=")
		if !ok {
			continue
		}
		name = strings.TrimSpace(name)
		urlStr = strings.TrimSpace(urlStr)
		if name != "" && urlStr != "" {
			out = append(out, MetricTarget{Name: name, URL: urlStr})
		}
	}
	return out
}

// DefaultMetricTargets returns the default local dev-m1.sh Prometheus endpoints.
func DefaultMetricTargets() []MetricTarget {
	return []MetricTarget{
		{Name: "gateway-1", URL: "http://127.0.0.1:18081/metrics"},
		{Name: "gateway-2", URL: "http://127.0.0.1:18082/metrics"},
		{Name: "message-svc", URL: "http://127.0.0.1:19102/metrics"},
		{Name: "delivery-svc", URL: "http://127.0.0.1:19105/metrics"},
		{Name: "presence-svc", URL: "http://127.0.0.1:19104/metrics"},
		{Name: "conversation-svc", URL: "http://127.0.0.1:19103/metrics"},
		{Name: "group-svc", URL: "http://127.0.0.1:19107/metrics"},
		{Name: "api-gateway", URL: "http://127.0.0.1:18080/metrics"},
	}
}

// Scraper fetches Prometheus text metrics concurrently from all configured targets.
type Scraper struct {
	targets []MetricTarget
	client  *http.Client
}

// NewScraper constructs a Scraper for targets.
func NewScraper(targets []MetricTarget) *Scraper {
	return &Scraper{
		targets: targets,
		client: &http.Client{
			Timeout: 3 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        32,
				MaxIdleConnsPerHost: 8,
				IdleConnTimeout:     30 * time.Second,
			},
		},
	}
}

// ScrapeAll fetches snapshots for all targets in parallel.
func (s *Scraper) ScrapeAll(ctx context.Context) map[string]ServiceSnapshot {
	if s == nil || len(s.targets) == 0 {
		return nil
	}
	var (
		mu  sync.Mutex
		wg  sync.WaitGroup
		out = make(map[string]ServiceSnapshot, len(s.targets))
	)
	for _, t := range s.targets {
		wg.Add(1)
		go func(target MetricTarget) {
			defer wg.Done()
			snap := s.scrapeOne(ctx, target)
			mu.Lock()
			out[target.Name] = snap
			mu.Unlock()
		}(t)
	}
	wg.Wait()
	return out
}

func (s *Scraper) scrapeOne(ctx context.Context, target MetricTarget) ServiceSnapshot {
	snap := ServiceSnapshot{Service: target.Name}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.URL, nil)
	if err != nil {
		snap.ScrapeError = err.Error()
		return snap
	}
	resp, err := s.client.Do(req)
	if err != nil {
		snap.ScrapeError = err.Error()
		return snap
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		snap.ScrapeError = fmt.Sprintf("http %d", resp.StatusCode)
		return snap
	}
	parsePrometheusText(resp.Body, &snap)
	return snap
}

func parsePrometheusText(r io.Reader, snap *ServiceSnapshot) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		metricExpr := fields[0]
		val, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			continue
		}
		name := metricExpr
		labels := ""
		if idx := strings.IndexByte(metricExpr, '{'); idx >= 0 {
			name = metricExpr[:idx]
			labels = metricExpr[idx:]
		}
		switch name {
		case "process_cpu_seconds_total":
			snap.CPUSeconds = val
		case "process_resident_memory_bytes":
			snap.RSSBytes = val
		case "go_memstats_heap_alloc_bytes":
			snap.HeapAllocBytes = val
		case "go_memstats_heap_inuse_bytes":
			snap.HeapInuseBytes = val
		case "go_memstats_alloc_bytes_total":
			snap.TotalAllocByte = val
		case "go_goroutines":
			snap.Goroutines = val
		case "go_gc_duration_seconds_count":
			snap.GCCount = val
		case "go_gc_duration_seconds_sum":
			snap.GCPauseSeconds = val
		case "im_gateway_active_connections":
			snap.ActiveConns = val
		case "im_gateway_slow_consumer_drops_total":
			snap.SlowDrops = val
		case "im_gateway_rate_limited_total":
			snap.RateLimited = val
		case "im_delivery_events_total":
			if strings.Contains(labels, `result="error"`) {
				snap.DeliveryErrors += val
			}
		case "im_outbox_events_failed_total":
			snap.OutboxFailed += val
		}
	}
}

// ComputeServiceDeltas computes sorted resource deltas from before, peak, and after snapshots.
func ComputeServiceDeltas(before, peak, after map[string]ServiceSnapshot) []ServiceDelta {
	if len(before) == 0 && len(after) == 0 {
		return nil
	}
	names := make([]string, 0, len(after))
	seen := make(map[string]struct{}, len(after))
	for k := range before {
		seen[k] = struct{}{}
		names = append(names, k)
	}
	for k := range after {
		if _, ok := seen[k]; !ok {
			names = append(names, k)
		}
	}
	sort.Strings(names)

	const mib = 1024 * 1024
	out := make([]ServiceDelta, 0, len(names))
	for _, name := range names {
		b := before[name]
		a := after[name]
		p, hasPeak := peak[name]
		if !hasPeak {
			p = a
		}
		out = append(out, ServiceDelta{
			Service:           name,
			CPUMs:             round2((a.CPUSeconds - b.CPUSeconds) * 1000),
			AllocMiB:          round2((a.TotalAllocByte - b.TotalAllocByte) / mib),
			BeforeRSSMiB:      round2(b.RSSBytes / mib),
			PeakRSSMiB:        round2(max3(b.RSSBytes, p.RSSBytes, a.RSSBytes) / mib),
			AfterRSSMiB:       round2(a.RSSBytes / mib),
			BeforeHeapMiB:     round2(b.HeapInuseBytes / mib),
			PeakHeapMiB:       round2(max3(b.HeapInuseBytes, p.HeapInuseBytes, a.HeapInuseBytes) / mib),
			AfterHeapMiB:      round2(a.HeapInuseBytes / mib),
			BeforeGoroutines:  b.Goroutines,
			PeakGoroutines:    max3(b.Goroutines, p.Goroutines, a.Goroutines),
			AfterGoroutines:   a.Goroutines,
			GCCountDelta:      a.GCCount - b.GCCount,
			GCPauseMsDelta:    round2((a.GCPauseSeconds - b.GCPauseSeconds) * 1000),
			PeakActiveConns:   max3(b.ActiveConns, p.ActiveConns, a.ActiveConns),
			AfterActiveConns:  a.ActiveConns,
			SlowDropsDelta:    a.SlowDrops - b.SlowDrops,
			RateLimitedDelta:  a.RateLimited - b.RateLimited,
			DeliveryErrDelta:  a.DeliveryErrors - b.DeliveryErrors,
			OutboxFailedDelta: a.OutboxFailed - b.OutboxFailed,
		})
	}
	return out
}

func max3(a, b, c float64) float64 {
	m := a
	if b > m {
		m = b
	}
	if c > m {
		m = c
	}
	return m
}

func round2(v float64) float64 {
	return float64(int64(v*100+0.5)) / 100
}
