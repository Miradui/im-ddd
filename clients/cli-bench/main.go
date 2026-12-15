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
  bench   Run concurrent cross-gateway load & latency benchmark (P50/P95/P99, throughput, completeness)
  chaos   Run the 4 automated distributed fault drill scenarios (PASS/FAIL checklist)
  chat    Start an interactive WebSocket + REST chat client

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
