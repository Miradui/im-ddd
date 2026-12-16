package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/hxf/im-ddd/clients/cli-bench/internal/bench"
	"github.com/hxf/im-ddd/clients/cli-bench/internal/capacity"
	"github.com/hxf/im-ddd/clients/cli-bench/internal/chaos"
	"github.com/hxf/im-ddd/clients/cli-bench/internal/chat"
	"github.com/hxf/im-ddd/clients/cli-bench/internal/client"
)

func main() {
	if len(os.Args) < 2 {
		printRootUsage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	subcmd := os.Args[1]
	args := os.Args[2:]

	switch subcmd {
	case "bench":
		os.Exit(runBench(ctx, args))
	case "capacity":
		os.Exit(runCapacity(ctx, args))
	case "chaos":
		os.Exit(runChaos(ctx, args))
	case "chat":
		os.Exit(runChat(ctx, args))
	case "-h", "--help", "help":
		printRootUsage()
		os.Exit(0)
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", subcmd)
		printRootUsage()
		os.Exit(2)
	}
}

func printRootUsage() {
	fmt.Fprintf(os.Stderr, `cli-bench — Distributed Benchmark, Fault Drill, and Interactive Chat CLI for im-ddd

Usage:
  cli-bench <subcommand> [flags]

Subcommands:
  bench     Run concurrent cross-gateway load & latency benchmark (P50/P95/P99, throughput, completeness)
  capacity  Run M6.5 tiered capacity & soak scenarios (idle, single, hotspot, group, multidevice, reconnect, soak)
  chaos     Run the 4 automated distributed fault drill scenarios (PASS/FAIL checklist)
  chat      Start an interactive WebSocket + REST chat client

Run 'cli-bench <subcommand> --help' for subcommand-specific flags.
`)
}

func runBench(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	apiURL := fs.String("api", "http://127.0.0.1:8080", "Control-plane HTTP API base URL")
	wsRaw := fs.String("ws", "", "Comma-separated gateway WS URLs (empty = auto-discover via {api}/api/v1/ws-endpoints)")
	pairs := fs.Int("pairs", 10, "Number of concurrent sender/receiver user pairs (2*pairs active WS connections)")
	msgs := fs.Int("msgs", 20, "Number of messages sent per pair")
	rate := fs.Float64("rate", 0, "Optional per-sender messages/sec cap (0 = unlimited)")
	timeout := fs.Duration("timeout", 60*time.Second, "Overall benchmark timeout")
	byPos := fs.Bool("by-pos", false, "Include per-send-position ACK and delivery latency breakdown")
	output := fs.String("output", "table", "Output format: table | markdown | json")

	if err := fs.Parse(args); err != nil {
		return 2
	}

	report, err := bench.Run(ctx, bench.Config{
		APIURL:        *apiURL,
		WSURLs:        client.ParseWSURLList(*wsRaw),
		Pairs:         *pairs,
		MsgsPerPair:   *msgs,
		RatePerSender: *rate,
		Timeout:       *timeout,
		ByPos:         *byPos,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "bench failed: %v\n", err)
		return 1
	}

	rendered, err := report.Render(*output)
	if err != nil {
		fmt.Fprintf(os.Stderr, "render report failed: %v\n", err)
		return 1
	}
	fmt.Print(rendered)

	if !report.Passed {
		return 1
	}
	return 0
}

func runCapacity(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("capacity", flag.ContinueOnError)
	scenario := fs.String("scenario", "idle", "Scenario: idle | single | hotspot | group | multidevice | reconnect | soak")
	apiURL := fs.String("api", "http://127.0.0.1:8080", "Control-plane HTTP API base URL")
	wsRaw := fs.String("ws", "", "Comma-separated gateway WS URLs (empty = auto-discover)")
	metricsRaw := fs.String("metrics", "", "Comma-separated name=url Prometheus endpoints (empty = default local ports)")
	timeout := fs.Duration("timeout", 15*time.Minute, "Overall scenario timeout")
	authWorkers := fs.Int("auth-workers", 32, "Concurrent user registration/login workers")
	dialWorkers := fs.Int("dial-workers", 128, "Concurrent WebSocket dial/auth workers")

	conns := fs.Int("conns", 1000, "Target concurrent WebSocket connections (idle, reconnect)")
	users := fs.Int("users", 0, "Distinct user accounts to provision (0 = min(conns, 1000))")
	hold := fs.Duration("hold", 20*time.Second, "Idle connection hold duration")
	heartbeat := fs.Duration("heartbeat", 25*time.Second, "Client PING heartbeat interval")
	probeMsgs := fs.Int("probe-msgs", 20, "Cross-gateway probe messages during idle / after reconnect")
	waves := fs.Int("waves", 2, "Reconnect storm waves")

	pairs := fs.Int("pairs", 20, "Concurrent user pairs (single, multidevice, soak)")
	devices := fs.Int("devices", 3, "Online devices per user (multidevice)")
	members := fs.Int("members", 100, "Group member count (group, optional soak group)")
	senders := fs.Int("senders", 5, "Concurrent senders (hotspot, group)")
	msgs := fs.Int("msgs", 10, "Messages per sender (single, hotspot, group, multidevice)")
	rate := fs.Float64("rate", 0, "Per-sender rate cap msg/s (0 = unlimited for bursts; default 5 for soak)")
	pullVerify := fs.Int("pull-verify", 10, "Number of ReadFanout receivers to verify SyncMessages pull")

	duration := fs.Duration("duration", 3*time.Minute, "Sustained soak duration (e.g. 3m, 24h)")
	sampleInterval := fs.Duration("sample-interval", 15*time.Second, "Soak telemetry sampling interval")
	floodEvery := fs.Duration("flood-every", 45*time.Second, "Soak periodic burst flood interval (0 = disabled)")
	floodMsgs := fs.Int("flood-msgs", 25, "Messages per pair in each soak burst flood")
	groupEvery := fs.Duration("group-every", 60*time.Second, "Soak periodic group fanout interval (0 = disabled)")
	output := fs.String("output", "markdown", "Output format: markdown | json")

	if err := fs.Parse(args); err != nil {
		return 2
	}

	report, err := capacity.Run(ctx, capacity.Config{
		Scenario:       *scenario,
		APIURL:         *apiURL,
		WSURLs:         client.ParseWSURLList(*wsRaw),
		MetricTargets:  capacity.ParseMetricTargets(*metricsRaw),
		Timeout:        *timeout,
		AuthWorkers:    *authWorkers,
		DialWorkers:    *dialWorkers,
		Conns:          *conns,
		Users:          *users,
		Hold:           *hold,
		Heartbeat:      *heartbeat,
		ProbeMsgs:      *probeMsgs,
		ReconnectWaves: *waves,
		Pairs:          *pairs,
		Devices:        *devices,
		Members:        *members,
		Senders:        *senders,
		MsgsPerSender:  *msgs,
		RatePerSender:  *rate,
		PullVerify:     *pullVerify,
		Duration:       *duration,
		SampleInterval: *sampleInterval,
		FloodEvery:     *floodEvery,
		FloodMsgs:      *floodMsgs,
		GroupEvery:     *groupEvery,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "capacity failed: %v\n", err)
		return 1
	}

	rendered, err := report.Render(*output)
	if err != nil {
		fmt.Fprintf(os.Stderr, "render report failed: %v\n", err)
		return 1
	}
	fmt.Print(rendered)

	if !report.Passed {
		return 1
	}
	return 0
}

func runChaos(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("chaos", flag.ContinueOnError)
	apiURL := fs.String("api", "http://127.0.0.1:8080", "Control-plane HTTP API base URL")
	gw1 := fs.String("gw1", "ws://127.0.0.1:8881/ws", "Gateway 1 WebSocket URL")
	gw2 := fs.String("gw2", "ws://127.0.0.1:8882/ws", "Gateway 2 WebSocket URL")
	gw2ChaosURL := fs.String("gw2-chaos-url", "", "Optional Gateway 2 HTTP chaos drop endpoint (e.g. http://127.0.0.1:8882/debug/chaos/drop-seq)")
	timeout := fs.Duration("timeout", 30*time.Second, "Timeout per scenario")

	if err := fs.Parse(args); err != nil {
		return 2
	}

	_, allPassed := chaos.Run(ctx, chaos.Config{
		APIURL:      *apiURL,
		GW1:         *gw1,
		GW2:         *gw2,
		GW2ChaosURL: *gw2ChaosURL,
		Timeout:     *timeout,
		Out:         os.Stdout,
	})
	if !allPassed {
		return 1
	}
	return 0
}

func runChat(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("chat", flag.ContinueOnError)
	apiURL := fs.String("api", "http://127.0.0.1:8080", "Control-plane HTTP API base URL")
	wsURL := fs.String("ws", "", "Gateway WebSocket URL (empty = auto-discover)")
	username := fs.String("username", "", "Account username (required)")
	password := fs.String("password", "", "Account password (required)")
	register := fs.Bool("register", false, "Register the account before logging in")
	device := fs.String("device", "", "Device identifier (auto-generated if empty)")

	if err := fs.Parse(args); err != nil {
		return 2
	}

	if err := chat.Run(ctx, chat.Config{
		APIURL:   *apiURL,
		WSURL:    *wsURL,
		Username: *username,
		Password: *password,
		Register: *register,
		DeviceID: *device,
		In:       os.Stdin,
		Out:      os.Stdout,
	}); err != nil {
		fmt.Fprintf(os.Stderr, "chat error: %v\n", err)
		return 1
	}
	return 0
}
