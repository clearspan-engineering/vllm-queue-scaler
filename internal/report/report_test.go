package report

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/clearspan-engineering/vllm-queue-scaler/internal/policy"
	"github.com/clearspan-engineering/vllm-queue-scaler/internal/scraper"
	"github.com/clearspan-engineering/vllm-queue-scaler/internal/sim"
)

func TestRenderSimulation_AllFormats(t *testing.T) {
	cfg := policy.DefaultConfig()
	res := sim.RunSimulation(cfg)

	// Terminal (no color)
	var termBuf bytes.Buffer
	if err := RenderSimulation(&termBuf, res, Options{Format: FormatTerminal, Color: false}); err != nil {
		t.Fatalf("terminal render failed: %v", err)
	}
	if strings.Contains(termBuf.String(), "\033[") {
		t.Fatalf("expected no ANSI codes when Color=false")
	}
	if !strings.Contains(termBuf.String(), "Side-by-Side Comparison") {
		t.Fatalf("expected summary comparison in terminal output")
	}

	// Markdown
	var mdBuf bytes.Buffer
	if err := RenderSimulation(&mdBuf, res, Options{Format: FormatMarkdown}); err != nil {
		t.Fatalf("markdown render failed: %v", err)
	}
	if !strings.Contains(mdBuf.String(), "| Metric | Naive GPU% HPA |") {
		t.Fatalf("expected markdown summary table")
	}

	// JSON
	var jsonBuf bytes.Buffer
	if err := RenderSimulation(&jsonBuf, res, Options{Format: FormatJSON}); err != nil {
		t.Fatalf("json render failed: %v", err)
	}
	var decoded sim.SimulationResult
	if err := json.Unmarshal(jsonBuf.Bytes(), &decoded); err != nil {
		t.Fatalf("invalid simulation JSON: %v", err)
	}
	if decoded.SchemaVersion != "1.0" || len(decoded.Steps) != 30 {
		t.Fatalf("unexpected decoded JSON: version=%s steps=%d", decoded.SchemaVersion, len(decoded.Steps))
	}
}

func TestRenderDecision_AllFormatsAndNoColor(t *testing.T) {
	dec := policy.Decision{
		Timestamp:          time.Now().UTC(),
		PoolName:           "vllm-prod",
		CurrentReplicas:    2,
		RawDesiredReplicas: 4,
		DesiredReplicas:    4,
		Action:             policy.ActionScaleUp,
		LimitingSignal:     policy.SignalKVCache,
		SaturationScore:    120.5,
		Reasons:            []string{"kv cache exceeded 75%"},
		Aggregate: policy.AggregateMetrics{
			HealthyPods:   2,
			TotalPods:     2,
			MaxKVCachePct: 0.90,
		},
		Cost: policy.CostEstimate{
			GPUProfile:        "L4",
			CurrentHourlyUSD:  1.50,
			DesiredHourlyUSD:  3.00,
			CurrentMonthlyUSD: 1095,
			DesiredMonthlyUSD: 2190,
		},
		Pods: []scraper.PodMetrics{
			{Target: "http://vllm-0:8000/metrics", Backend: "vllm", Healthy: true, KVCacheUsagePct: 0.90},
		},
	}

	for _, format := range []string{FormatTerminal, FormatMarkdown, FormatJSON} {
		var buf bytes.Buffer
		if err := RenderDecision(&buf, dec, Options{Format: format}); err != nil {
			t.Fatalf("RenderDecision(%s) failed: %v", format, err)
		}
		if !strings.Contains(buf.String(), "vllm-prod") {
			t.Fatalf("expected pool name in %s output", format)
		}
	}

	// Non-TTY buffer should return false for ShouldUseColor
	var buf bytes.Buffer
	if ShouldUseColor(&buf) {
		t.Fatalf("expected ShouldUseColor=false for bytes.Buffer")
	}

	t.Setenv("NO_COLOR", "1")
	if ShouldUseColor(&buf) {
		t.Fatalf("expected ShouldUseColor=false when NO_COLOR set")
	}
}
