package sim

import (
	"testing"

	"github.com/clearspan-engineering/vllm-queue-scaler/internal/policy"
)

func TestRunSimulation_QueueScalerBeatsNaiveGPUHPA(t *testing.T) {
	cfg := policy.DefaultConfig()
	cfg.PoolName = "vllm-sim-l4"
	cfg.MinReplicas = 1
	cfg.MaxReplicas = 12

	res := RunSimulation(cfg)
	if len(res.Steps) != 30 {
		t.Fatalf("expected 30 simulation steps, got %d", len(res.Steps))
	}
	if res.ScalerSummary.PeakTTFTP95Ms >= res.NaiveSummary.PeakTTFTP95Ms {
		t.Fatalf("expected queue scaler peak TTFT (%.1fms) < naive HPA peak TTFT (%.1fms)",
			res.ScalerSummary.PeakTTFTP95Ms, res.NaiveSummary.PeakTTFTP95Ms)
	}
	if res.ScalerSummary.TotalPreemption >= res.NaiveSummary.TotalPreemption {
		t.Fatalf("expected queue scaler preemptions (%d) < naive HPA preemptions (%d)",
			res.ScalerSummary.TotalPreemption, res.NaiveSummary.TotalPreemption)
	}
	if res.Comparison.GPUHoursSavedVsStatic <= 0 {
		t.Fatalf("expected positive GPU-hours saved vs static peak, got %.2f", res.Comparison.GPUHoursSavedVsStatic)
	}
	if res.Comparison.PeakTTFTReductionPct <= 25.0 {
		t.Fatalf("expected substantial peak TTFT reduction (>25%%), got %.1f%%", res.Comparison.PeakTTFTReductionPct)
	}
}
