package policy

import (
	"strings"
	"testing"
	"time"

	"github.com/clearspan-engineering/vllm-queue-scaler/internal/scraper"
)

func TestParseConfig_StrictUnknownFieldsRejected(t *testing.T) {
	badJSON := `{"poolName":"test","unknownField":123}`
	if _, err := ParseConfig(strings.NewReader(badJSON)); err == nil {
		t.Fatalf("expected error for unknown JSON field")
	}

	trailingJSON := `{"poolName":"test"}{"extra":true}`
	if _, err := ParseConfig(strings.NewReader(trailingJSON)); err == nil {
		t.Fatalf("expected error for trailing JSON object")
	}

	validJSON := `{
		"poolName": "vllm-h100",
		"gpuProfile": "H100",
		"gpusPerReplica": 2,
		"minReplicas": 0,
		"maxReplicas": 8
	}`
	cfg, err := ParseConfig(strings.NewReader(validJSON))
	if err != nil {
		t.Fatalf("expected valid config, got error: %v", err)
	}
	if cfg.GPUHourlyUSD != 4.50 {
		t.Fatalf("expected H100 default price 4.50, got %v", cfg.GPUHourlyUSD)
	}
	if cfg.TargetKVCachePct != 0.75 {
		t.Fatalf("expected default targetKVCachePct 0.75, got %v", cfg.TargetKVCachePct)
	}
}

func TestEngine_AsymmetricCooldownStabilization(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MinReplicas = 1
	cfg.MaxReplicas = 10
	cfg.ScaleUpCooldownSeconds = 30
	cfg.ScaleDownCooldownSeconds = 300
	cfg.MaxScaleDownStep = 1

	eng := NewEngine(cfg)
	t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	// Step 1: High KV cache triggers immediate scale-up
	highLoad := []scraper.PodMetrics{
		{Target: "pod-0", Healthy: true, KVCacheUsagePct: 0.92, RequestsWaiting: 10, RequestsRunning: 20, TTFTP95Ms: 950},
		{Target: "pod-1", Healthy: true, KVCacheUsagePct: 0.88, RequestsWaiting: 8, RequestsRunning: 20, TTFTP95Ms: 850},
	}
	d1 := eng.Evaluate(t0, 2, highLoad)
	if d1.Action != ActionScaleUp || d1.DesiredReplicas <= 2 {
		t.Fatalf("expected scale up on high KV/queue, got action=%s desired=%d", d1.Action, d1.DesiredReplicas)
	}
	if d1.LimitingSignal != SignalWaitingQueue && d1.LimitingSignal != SignalKVCache {
		t.Fatalf("expected waiting_queue or kv_cache limiting signal, got %s", d1.LimitingSignal)
	}

	// Step 2: 10s later, still saturated -> blocked by 30s scale-up cooldown
	d2 := eng.Evaluate(t0.Add(10*time.Second), d1.DesiredReplicas, []scraper.PodMetrics{
		{Target: "pod-0", Healthy: true, KVCacheUsagePct: 0.95, RequestsWaiting: 25, RequestsRunning: 30, TTFTP95Ms: 1200},
	})
	if !d2.CooldownActive || d2.DesiredReplicas != d1.DesiredReplicas {
		t.Fatalf("expected scale-up cooldown active at +10s, got cooldown=%v desired=%d", d2.CooldownActive, d2.DesiredReplicas)
	}

	// Step 3: 60s later, traffic drops to low -> blocked by 300s scale-down cooldown
	lowLoad := []scraper.PodMetrics{
		{Target: "pod-0", Healthy: true, KVCacheUsagePct: 0.15, RequestsWaiting: 0, RequestsRunning: 2, TTFTP95Ms: 120},
	}
	d3 := eng.Evaluate(t0.Add(60*time.Second), d1.DesiredReplicas, lowLoad)
	if !d3.CooldownActive || d3.DesiredReplicas != d1.DesiredReplicas {
		t.Fatalf("expected scale-down stabilization active at +60s, got cooldown=%v desired=%d", d3.CooldownActive, d3.DesiredReplicas)
	}

	// Step 4: 310s later -> conservative scale-down by MaxScaleDownStep=1
	d4 := eng.Evaluate(t0.Add(310*time.Second), d1.DesiredReplicas, lowLoad)
	if d4.Action != ActionScaleDown || d4.DesiredReplicas != d1.DesiredReplicas-1 {
		t.Fatalf("expected conservative scale-down by 1 at +310s, got action=%s desired=%d (from %d)", d4.Action, d4.DesiredReplicas, d1.DesiredReplicas)
	}
}

func TestEngine_PreemptionPanicBypassesCooldown(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ScaleUpCooldownSeconds = 60
	cfg.PreemptionBurstFactor = 1.5
	cfg.MaxReplicas = 12
	eng := NewEngine(cfg)

	t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	// First scrape establishes baseline counter and triggers normal scale-up
	d1 := eng.Evaluate(t0, 2, []scraper.PodMetrics{
		{Target: "pod-0", Healthy: true, KVCacheUsagePct: 0.85, RequestsWaiting: 6, RequestsRunning: 16, PreemptionsTotal: 1},
	})
	if d1.Action != ActionScaleUp {
		t.Fatalf("expected initial scale-up, got %s", d1.Action)
	}

	// 5 seconds later (inside scale-up cooldown), preemptions jump from 1 -> 5
	d2 := eng.Evaluate(t0.Add(5*time.Second), d1.DesiredReplicas, []scraper.PodMetrics{
		{Target: "pod-0", Healthy: true, KVCacheUsagePct: 0.90, RequestsWaiting: 8, RequestsRunning: 16, PreemptionsTotal: 5},
	})
	if !d2.PreemptionPanic {
		t.Fatalf("expected PreemptionPanic=true")
	}
	if d2.Action != ActionPreemptionPanic || d2.LimitingSignal != SignalPreemptions {
		t.Fatalf("expected preemption_panic action & preemptions signal, got action=%s signal=%s", d2.Action, d2.LimitingSignal)
	}
	if d2.DesiredReplicas <= d1.DesiredReplicas {
		t.Fatalf("expected preemption panic to bypass cooldown and scale up beyond %d, got %d", d1.DesiredReplicas, d2.DesiredReplicas)
	}
	if d2.PreemptionDelta != 4 {
		t.Fatalf("expected preemption delta 4, got %v", d2.PreemptionDelta)
	}
}

func TestEngine_ScaleToZeroAndWakeup(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MinReplicas = 0
	cfg.MaxReplicas = 6
	cfg.ScaleToZeroIdleMinutes = 10
	cfg.ScaleDownCooldownSeconds = 60
	eng := NewEngine(cfg)

	t0 := time.Date(2026, 1, 1, 22, 0, 0, 0, time.UTC)
	idlePod := []scraper.PodMetrics{
		{Target: "pod-0", Healthy: true, KVCacheUsagePct: 0.0, RequestsWaiting: 0, RequestsRunning: 0},
	}

	// Idle start: holds 1 warm replica
	d1 := eng.Evaluate(t0, 1, idlePod)
	if d1.DesiredReplicas != 1 || d1.ScaleToZeroEligible {
		t.Fatalf("expected warm hold at t0, got desired=%d eligible=%v", d1.DesiredReplicas, d1.ScaleToZeroEligible)
	}

	// 5 minutes later: still within 10m idle window
	d2 := eng.Evaluate(t0.Add(5*time.Minute), 1, idlePod)
	if d2.DesiredReplicas != 1 || d2.ScaleToZeroEligible {
		t.Fatalf("expected warm hold at +5m, got desired=%d eligible=%v", d2.DesiredReplicas, d2.ScaleToZeroEligible)
	}

	// 11 minutes later: eligible and scales to zero
	d3 := eng.Evaluate(t0.Add(11*time.Minute), 1, idlePod)
	if !d3.ScaleToZeroEligible || d3.DesiredReplicas != 0 || d3.Action != ActionScaleToZero || d3.LimitingSignal != SignalIdleScaleToZero {
		t.Fatalf("expected scale to zero at +11m, got %+v", d3)
	}

	// Wake-up on incoming waiting request
	d4 := eng.Evaluate(t0.Add(12*time.Minute), 0, []scraper.PodMetrics{
		{Target: "gateway", Healthy: true, KVCacheUsagePct: 0.0, RequestsWaiting: 3, RequestsRunning: 0},
	})
	if d4.DesiredReplicas < 1 || d4.Action != ActionScaleUp {
		t.Fatalf("expected wake-up from zero, got action=%s desired=%d", d4.Action, d4.DesiredReplicas)
	}
}

func TestEngine_UnhealthyPodsHoldSafely(t *testing.T) {
	cfg := DefaultConfig()
	eng := NewEngine(cfg)
	d := eng.Evaluate(time.Now().UTC(), 4, []scraper.PodMetrics{
		{Target: "pod-0", Healthy: false, Error: "connection refused"},
	})
	if d.DesiredReplicas != 4 || d.Action != ActionHold {
		t.Fatalf("expected safe hold at 4 replicas when pods unhealthy, got desired=%d action=%s", d.DesiredReplicas, d.Action)
	}
	if d.Cost.CurrentMonthlyUSD <= 0 {
		t.Fatalf("expected positive monthly cost estimate, got %+v", d.Cost)
	}
}

func TestEngine_ScaleDownHysteresisNeverScalesUp(t *testing.T) {
	cfg := DefaultConfig()
	cfg.TargetKVCachePct = 0.75
	cfg.MaxReplicas = 12
	eng := NewEngine(cfg)
	// Ratio is 0.68 / 0.75 = 0.906 -> rawDesired = ceil(11 * 0.906) = 10 < 11,
	// hysteresis holds at 11 and must never scale UP to 12.
	d := eng.Evaluate(time.Now().UTC(), 11, []scraper.PodMetrics{
		{Target: "pod-0", Healthy: true, KVCacheUsagePct: 0.68, RequestsWaiting: 0, RequestsRunning: 20, TTFTP95Ms: 380},
	})
	if d.DesiredReplicas != 11 || d.Action != ActionHold {
		t.Fatalf("expected hysteresis hold at 11, got desired=%d action=%s", d.DesiredReplicas, d.Action)
	}
}
