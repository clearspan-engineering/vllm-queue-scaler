package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/clearspan-engineering/vllm-queue-scaler/internal/policy"
	"github.com/clearspan-engineering/vllm-queue-scaler/internal/report"
	"github.com/clearspan-engineering/vllm-queue-scaler/internal/scraper"
	"github.com/clearspan-engineering/vllm-queue-scaler/internal/server"
	"github.com/clearspan-engineering/vllm-queue-scaler/internal/sim"
)

// Version is set via -ldflags at build time.
var Version = "0.1.0"

// newScraperClient allows tests to inject an in-memory HTTP transport.
var newScraperClient = scraper.NewClient

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("vllm-queue-scaler", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		flagDemo            bool
		flagSimulate        bool
		flagOnce            bool
		flagServe           bool
		flagValidateConfig  bool
		flagVersion         bool
		flagConfig          string
		flagTargets         string
		flagFormat          string
		flagOutput          string
		flagListen          string
		flagPollInterval    time.Duration
		flagScrapeTimeout   time.Duration
		flagCurrentReplicas int
	)

	fs.BoolVar(&flagDemo, "demo", false, "Run built-in 30-step enterprise traffic burst & KV-cache cliff simulation")
	fs.BoolVar(&flagSimulate, "simulate", false, "Run 30-step offline simulation using --config policy (or defaults)")
	fs.BoolVar(&flagOnce, "once", false, "Run a one-shot live scrape against --targets and emit a scaling decision")
	fs.BoolVar(&flagServe, "serve", false, "Run HTTP metrics adapter & KEDA scaler server")
	fs.BoolVar(&flagValidateConfig, "validate-config", false, "Strictly validate --config JSON and exit")
	fs.BoolVar(&flagVersion, "version", false, "Print version and exit")
	fs.StringVar(&flagConfig, "config", "", "Path to JSON policy configuration file")
	fs.StringVar(&flagTargets, "targets", "", "Comma-separated vLLM/SGLang /metrics URLs (overrides config targets)")
	fs.StringVar(&flagFormat, "format", report.FormatTerminal, "Output format: terminal, markdown, or json")
	fs.StringVar(&flagOutput, "output", "", "Write rendered output to file (mode 0600)")
	fs.StringVar(&flagListen, "listen", ":8080", "Listen address in --serve mode")
	fs.DurationVar(&flagPollInterval, "poll-interval", 10*time.Second, "Background scrape interval in --serve mode")
	fs.DurationVar(&flagScrapeTimeout, "scrape-timeout", 3*time.Second, "Per-target HTTP scrape timeout")
	fs.IntVar(&flagCurrentReplicas, "current-replicas", 0, "Current replica count (defaults to target count or minReplicas)")

	fs.Usage = func() {
		fmt.Fprintf(stderr, "vllm-queue-scaler %s — KV-cache & queue-aware Kubernetes autoscaler for vLLM & SGLang\n\n", Version)
		fmt.Fprintln(stderr, "Usage:")
		fmt.Fprintln(stderr, "  vllm-queue-scaler --demo [--format terminal|markdown|json] [--output file]")
		fmt.Fprintln(stderr, "  vllm-queue-scaler --simulate [--config policy.json] [--format terminal|markdown|json]")
		fmt.Fprintln(stderr, "  vllm-queue-scaler --once --targets http://vllm-0:8000/metrics [--config policy.json]")
		fmt.Fprintln(stderr, "  vllm-queue-scaler --serve --config policy.json [--listen :8080]")
		fmt.Fprintln(stderr, "  vllm-queue-scaler --validate-config --config policy.json")
		fmt.Fprintln(stderr, "\nFlags:")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 1
	}

	if flagVersion {
		fmt.Fprintf(stdout, "vllm-queue-scaler %s\n", Version)
		return 0
	}

	if err := report.ValidateFormat(flagFormat); err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}

	// Count mutually exclusive modes.
	modes := 0
	for _, m := range []bool{flagDemo, flagSimulate, flagOnce, flagServe, flagValidateConfig} {
		if m {
			modes++
		}
	}
	if modes == 0 {
		fs.Usage()
		return 1
	}
	if modes > 1 {
		fmt.Fprintln(stderr, "error: specify only one mode (--demo, --simulate, --once, --serve, or --validate-config)")
		return 1
	}

	if flagValidateConfig {
		if strings.TrimSpace(flagConfig) == "" {
			fmt.Fprintln(stderr, "error: --validate-config requires --config <path>")
			return 1
		}
		cfg, err := policy.LoadConfig(flagConfig)
		if err != nil {
			fmt.Fprintf(stderr, "invalid config: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "config valid: pool=%s gpu=%s min=%d max=%d targetKV=%.0f%% targetQueue=%.1f targetTTFT=%.0fms\n",
			cfg.PoolName, cfg.GPUProfile, cfg.MinReplicas, cfg.MaxReplicas,
			cfg.TargetKVCachePct*100, cfg.TargetQueuePerReplica, cfg.TargetTTFTP95Ms)
		return 0
	}

	cfg := policy.DefaultConfig()
	if strings.TrimSpace(flagConfig) != "" {
		loaded, err := policy.LoadConfig(flagConfig)
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}
		cfg = loaded
	}

	if flagDemo || flagSimulate {
		if flagDemo && strings.TrimSpace(flagConfig) == "" {
			cfg.PoolName = "vllm-llama3-8b-l4-demo"
			cfg.GPUProfile = "L4"
			cfg.MinReplicas = 1
			cfg.MaxReplicas = 12
		}
		res := sim.RunSimulation(cfg)
		if err := emitOutput(stdout, flagOutput, flagFormat, func(w io.Writer, opts report.Options) error {
			return report.RenderSimulation(w, res, opts)
		}); err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}
		return 0
	}

	targets := resolveTargets(flagTargets, cfg.Targets)
	if len(targets) == 0 {
		fmt.Fprintln(stderr, "error: no scrape targets provided (use --targets or set targets in --config)")
		return 1
	}
	for _, t := range targets {
		if _, err := scraper.ValidateTargetURL(t); err != nil {
			fmt.Fprintf(stderr, "error: target %q: %v\n", t, err)
			return 1
		}
	}

	currentReplicas := flagCurrentReplicas
	if currentReplicas <= 0 {
		currentReplicas = len(targets)
	}

	sc := newScraperClient(flagScrapeTimeout)
	eng := policy.NewEngine(cfg)

	if flagOnce {
		ctx, cancel := context.WithTimeout(context.Background(), flagScrapeTimeout+2*time.Second)
		defer cancel()

		pods := sc.ScrapeAll(ctx, targets)
		dec := eng.Evaluate(time.Now().UTC(), currentReplicas, pods)

		if err := emitOutput(stdout, flagOutput, flagFormat, func(w io.Writer, opts report.Options) error {
			return report.RenderDecision(w, dec, opts)
		}); err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}
		return 0
	}

	// --serve mode
	authToken := os.Getenv("SCALER_AUTH_TOKEN")
	srv := server.New(sc, eng, server.Options{
		ListenAddr:      flagListen,
		Targets:         targets,
		CurrentReplicas: currentReplicas,
		PollInterval:    flagPollInterval,
		AuthToken:       authToken,
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go srv.StartPoller(ctx)

	httpSrv := srv.NewHTTPServer(flagListen)
	errCh := make(chan error, 1)
	go func() {
		fmt.Fprintf(stderr, "vllm-queue-scaler %s listening on %s (pool=%s targets=%d poll=%s auth=%t)\n",
			Version, httpSrv.Addr, cfg.PoolName, len(targets), flagPollInterval, authToken != "")
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			fmt.Fprintf(stderr, "server error: %v\n", err)
			return 1
		}
		return 0
	case <-ctx.Done():
		fmt.Fprintln(stderr, "shutdown signal received; draining HTTP server...")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := httpSrv.Shutdown(shutdownCtx); err != nil {
			fmt.Fprintf(stderr, "graceful shutdown error: %v\n", err)
			return 1
		}
		return 0
	}
}

func resolveTargets(flagTargets string, configTargets []string) []string {
	if strings.TrimSpace(flagTargets) != "" {
		raw := strings.Split(flagTargets, ",")
		out := make([]string, 0, len(raw))
		for _, item := range raw {
			if trimmed := strings.TrimSpace(item); trimmed != "" {
				out = append(out, trimmed)
			}
		}
		return out
	}
	out := make([]string, 0, len(configTargets))
	for _, item := range configTargets {
		if trimmed := strings.TrimSpace(item); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func emitOutput(stdout io.Writer, outputPath, format string, renderFn func(io.Writer, report.Options) error) error {
	if strings.TrimSpace(outputPath) != "" {
		var buf bytes.Buffer
		if err := renderFn(&buf, report.Options{Format: format, Color: false}); err != nil {
			return err
		}
		if err := os.WriteFile(outputPath, buf.Bytes(), 0o600); err != nil {
			return fmt.Errorf("write output %q: %w", outputPath, err)
		}
		return nil
	}
	return renderFn(stdout, report.Options{
		Format: format,
		Color:  report.ShouldUseColor(stdout),
	})
}
