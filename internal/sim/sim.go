package sim

import (
	"fmt"
	"math"
	"time"

	"github.com/clearspan-engineering/vllm-queue-scaler/internal/policy"
	"github.com/clearspan-engineering/vllm-queue-scaler/internal/scraper"
)

// WorkloadStep defines incoming enterprise LLM traffic for one 1-minute interval.
type WorkloadStep struct {
	Step            int     `json:"step"`
	Phase           string  `json:"phase"`
	RequestsPerSec  float64 `json:"requestsPerSec"`
	AvgPromptTokens int     `json:"avgPromptTokens"`
}

// ControllerSnapshot captures observed pool state for one controller at one step.
type ControllerSnapshot struct {
	ReadyReplicas   int     `json:"readyReplicas"`
	DesiredReplicas int     `json:"desiredReplicas"`
	GPUUtilPct      float64 `json:"gpuUtilPct"`
	KVCachePct      float64 `json:"kvCachePct"`
	WaitingQueue    float64 `json:"waitingQueue"`
	TTFTP95Ms       float64 `json:"ttftP95Ms"`
	Preemptions     int     `json:"preemptions"`
	SaturationScore float64 `json:"saturationScore"`
	Action          string  `json:"action"`
	LimitingSignal  string  `json:"limitingSignal"`
	PreemptionPanic bool    `json:"preemptionPanic"`
}

// StepResult pairs Naive GPU% HPA and vllm-queue-scaler outcomes for one simulation minute.
type StepResult struct {
	Step            int                `json:"step"`
	Phase           string             `json:"phase"`
	RequestsPerSec  float64            `json:"requestsPerSec"`
	AvgPromptTokens int                `json:"avgPromptTokens"`
	NaiveHPA        ControllerSnapshot `json:"naiveHpa"`
	QueueScaler     ControllerSnapshot `json:"queueScaler"`
}

// ControllerSummary aggregates key reliability and cost metrics across the full wave.
type ControllerSummary struct {
	PeakTTFTP95Ms   float64 `json:"peakTtftP95Ms"`
	AvgTTFTP95Ms    float64 `json:"avgTtftP95Ms"`
	TotalPreemption int     `json:"totalPreemptions"`
	SLAViolations   int     `json:"slaViolations"`
	PeakReplicas    int     `json:"peakReplicas"`
	MinReplicas     int     `json:"minReplicas"`
	AvgReplicas     float64 `json:"avgReplicas"`
	GPUHours        float64 `json:"gpuHours"`
	EstimatedUSD    float64 `json:"estimatedUsd"`
}

// ComparisonMetrics highlights the delta between Naive GPU% HPA, Static Peak, and vllm-queue-scaler.
type ComparisonMetrics struct {
	PeakTTFTReductionPct     float64 `json:"peakTtftReductionPct"`
	PreemptionsPrevented     int     `json:"preemptionsPrevented"`
	SLAViolationsPrevented   int     `json:"slaViolationsPrevented"`
	StaticPeakGPUHours       float64 `json:"staticPeakGpuHours"`
	GPUHoursSavedVsStatic    float64 `json:"gpuHoursSavedVsStatic"`
	MonthlyUSDSavedVsStatic  float64 `json:"monthlyUsdSavedVsStatic"`
	GPUHoursDeltaVsNaiveHPA  float64 `json:"gpuHoursDeltaVsNaiveHpa"`
}

// SimulationResult is the full output of a 30-step offline simulation run.
type SimulationResult struct {
	SchemaVersion string            `json:"schemaVersion"`
	PoolName      string            `json:"poolName"`
	GPUProfile    string            `json:"gpuProfile"`
	TargetTTFTMs  float64           `json:"targetTtftMs"`
	TargetKVPct   float64           `json:"targetKvPct"`
	Steps         []StepResult      `json:"steps"`
	NaiveSummary  ControllerSummary `json:"naiveHpaSummary"`
	ScalerSummary ControllerSummary `json:"queueScalerSummary"`
	Comparison    ComparisonMetrics `json:"comparison"`
}

// EnterpriseTrafficWave returns a deterministic 30-step enterprise traffic scenario:
// idle -> morning ramp -> RAG long-context burst -> KV-cache preemption spike -> cooldown -> evening drain.
func EnterpriseTrafficWave() []WorkloadStep {
	return []WorkloadStep{
		// Steps 1-4: Idle / Pre-market
		{Step: 1, Phase: "idle", RequestsPerSec: 0, AvgPromptTokens: 2000},
		{Step: 2, Phase: "idle", RequestsPerSec: 1, AvgPromptTokens: 2000},
		{Step: 3, Phase: "idle", RequestsPerSec: 2, AvgPromptTokens: 2200},
		{Step: 4, Phase: "idle", RequestsPerSec: 3, AvgPromptTokens: 2400},
		// Steps 5-10: Morning ramp (short-context chat)
		{Step: 5, Phase: "morning-ramp", RequestsPerSec: 10, AvgPromptTokens: 3200},
		{Step: 6, Phase: "morning-ramp", RequestsPerSec: 16, AvgPromptTokens: 3800},
		{Step: 7, Phase: "morning-ramp", RequestsPerSec: 22, AvgPromptTokens: 4200},
		{Step: 8, Phase: "morning-ramp", RequestsPerSec: 28, AvgPromptTokens: 4800},
		{Step: 9, Phase: "morning-ramp", RequestsPerSec: 34, AvgPromptTokens: 5600},
		{Step: 10, Phase: "morning-ramp", RequestsPerSec: 40, AvgPromptTokens: 6400},
		// Steps 11-16: RAG long-context burst (16k-26k token retrieved chunks)
		{Step: 11, Phase: "rag-long-ctx", RequestsPerSec: 46, AvgPromptTokens: 14000},
		{Step: 12, Phase: "rag-long-ctx", RequestsPerSec: 52, AvgPromptTokens: 18000},
		{Step: 13, Phase: "rag-long-ctx", RequestsPerSec: 58, AvgPromptTokens: 21000},
		{Step: 14, Phase: "rag-long-ctx", RequestsPerSec: 64, AvgPromptTokens: 23000},
		{Step: 15, Phase: "rag-long-ctx", RequestsPerSec: 70, AvgPromptTokens: 25000},
		{Step: 16, Phase: "rag-long-ctx", RequestsPerSec: 74, AvgPromptTokens: 26000},
		// Steps 17-20: KV-cache preemption spike (peak long-context + batch jobs)
		{Step: 17, Phase: "preempt-spike", RequestsPerSec: 84, AvgPromptTokens: 28000},
		{Step: 18, Phase: "preempt-spike", RequestsPerSec: 92, AvgPromptTokens: 30000},
		{Step: 19, Phase: "preempt-spike", RequestsPerSec: 88, AvgPromptTokens: 29000},
		{Step: 20, Phase: "preempt-spike", RequestsPerSec: 76, AvgPromptTokens: 24000},
		// Steps 21-26: Cooldown / Afternoon cruise
		{Step: 21, Phase: "cooldown", RequestsPerSec: 48, AvgPromptTokens: 12000},
		{Step: 22, Phase: "cooldown", RequestsPerSec: 34, AvgPromptTokens: 8000},
		{Step: 23, Phase: "cooldown", RequestsPerSec: 24, AvgPromptTokens: 6000},
		{Step: 24, Phase: "cooldown", RequestsPerSec: 16, AvgPromptTokens: 4500},
		{Step: 25, Phase: "cooldown", RequestsPerSec: 12, AvgPromptTokens: 4000},
		{Step: 26, Phase: "cooldown", RequestsPerSec: 8, AvgPromptTokens: 3500},
		// Steps 27-30: Evening drain
		{Step: 27, Phase: "evening-drain", RequestsPerSec: 4, AvgPromptTokens: 2500},
		{Step: 28, Phase: "evening-drain", RequestsPerSec: 1, AvgPromptTokens: 2000},
		{Step: 29, Phase: "evening-drain", RequestsPerSec: 0, AvgPromptTokens: 2000},
		{Step: 30, Phase: "evening-drain", RequestsPerSec: 0, AvgPromptTokens: 2000},
	}
}

// RunSimulation executes the 30-step offline comparison of Naive GPU% HPA vs vllm-queue-scaler.
func RunSimulation(cfg policy.Config) SimulationResult {
	wave := EnterpriseTrafficWave()
	engine := policy.NewEngine(cfg)

	startReplicas := cfg.MinReplicas
	if startReplicas < 1 {
		startReplicas = 1
	}

	// Both pools start identically at startReplicas with a 1-step GPU pod cold-start lag on scale-up.
	naiveReady := startReplicas
	naiveDesired := startReplicas
	naiveLastScaleUp := -100
	naiveLastScaleDown := -100

	scalerReady := startReplicas
	scalerDesired := startReplicas
	scalerCumPreemptions := 0.0

	baseTime := time.Date(2026, 3, 15, 8, 0, 0, 0, time.UTC)
	steps := make([]StepResult, 0, len(wave))

	for i, w := range wave {
		now := baseTime.Add(time.Duration(i) * time.Minute)

		// Apply previous step's scale actions (1-minute GPU warm-pool startup latency on scale-up; immediate scale-down).
		if i > 0 {
			naiveReady = naiveDesired
			scalerReady = scalerDesired
		}

		// 1) Simulate Naive GPU% HPA physics & scaling
		naivePhys := simulatePoolPhysics(naiveReady, w.RequestsPerSec, w.AvgPromptTokens)
		naiveNext, naiveAction := evaluateNaiveGPUHPA(cfg, i, naiveReady, naivePhys.gpuUtilPct, &naiveLastScaleUp, &naiveLastScaleDown)
		naiveDesired = naiveNext

		// 2) Simulate vllm-queue-scaler physics & run real policy.Engine
		scalerPhys := simulatePoolPhysics(scalerReady, w.RequestsPerSec, w.AvgPromptTokens)
		scalerCumPreemptions += float64(scalerPhys.preemptions)

		pods := buildSyntheticPods(scalerReady, scalerPhys, scalerCumPreemptions)
		decision := engine.Evaluate(now, scalerReady, pods)
		scalerDesired = decision.DesiredReplicas

		steps = append(steps, StepResult{
			Step:            w.Step,
			Phase:           w.Phase,
			RequestsPerSec:  w.RequestsPerSec,
			AvgPromptTokens: w.AvgPromptTokens,
			NaiveHPA: ControllerSnapshot{
				ReadyReplicas:   naiveReady,
				DesiredReplicas: naiveDesired,
				GPUUtilPct:      round3(naivePhys.gpuUtilPct),
				KVCachePct:      round3(naivePhys.kvCachePct),
				WaitingQueue:    round1(naivePhys.waitingQueue),
				TTFTP95Ms:       round1(naivePhys.ttftP95Ms),
				Preemptions:     naivePhys.preemptions,
				SaturationScore: round1((naivePhys.gpuUtilPct / 0.75) * 100),
				Action:          naiveAction,
				LimitingSignal:  "gpu_util",
			},
			QueueScaler: ControllerSnapshot{
				ReadyReplicas:   scalerReady,
				DesiredReplicas: scalerDesired,
				GPUUtilPct:      round3(scalerPhys.gpuUtilPct),
				KVCachePct:      round3(scalerPhys.kvCachePct),
				WaitingQueue:    round1(scalerPhys.waitingQueue),
				TTFTP95Ms:       round1(scalerPhys.ttftP95Ms),
				Preemptions:     scalerPhys.preemptions,
				SaturationScore: decision.SaturationScore,
				Action:          decision.Action,
				LimitingSignal:  decision.LimitingSignal,
				PreemptionPanic: decision.PreemptionPanic,
			},
		})
	}

	naiveSum := summarizeController(steps, cfg, true)
	scalerSum := summarizeController(steps, cfg, false)

	peakReduction := 0.0
	if naiveSum.PeakTTFTP95Ms > 0 {
		peakReduction = round1(((naiveSum.PeakTTFTP95Ms - scalerSum.PeakTTFTP95Ms) / naiveSum.PeakTTFTP95Ms) * 100)
	}

	// Static peak baseline: holding the peak replicas needed by the queue-scaler for the full 30-step window.
	staticReplicas := scalerSum.PeakReplicas
	if staticReplicas < 1 {
		staticReplicas = 1
	}
	stepHours := float64(len(steps)) / 60.0
	staticGPUHours := round2(float64(staticReplicas*cfg.GPUsPerReplica) * stepHours)
	savedVsStatic := round2(staticGPUHours - scalerSum.GPUHours)
	// Extrapolate wave savings to monthly 730-hour run rate.
	savedFraction := 0.0
	if staticGPUHours > 0 {
		savedFraction = savedVsStatic / staticGPUHours
	}
	staticMonthlyUSD := float64(staticReplicas*cfg.GPUsPerReplica) * cfg.EffectiveGPUHourlyUSD() * policy.HoursPerMonth
	monthlySavedVsStatic := round2(staticMonthlyUSD * savedFraction)

	return SimulationResult{
		SchemaVersion: "1.0",
		PoolName:      cfg.PoolName,
		GPUProfile:    cfg.GPUProfile,
		TargetTTFTMs:  cfg.TargetTTFTP95Ms,
		TargetKVPct:   cfg.TargetKVCachePct,
		Steps:         steps,
		NaiveSummary:  naiveSum,
		ScalerSummary: scalerSum,
		Comparison: ComparisonMetrics{
			PeakTTFTReductionPct:    peakReduction,
			PreemptionsPrevented:    naiveSum.TotalPreemption - scalerSum.TotalPreemption,
			SLAViolationsPrevented:  naiveSum.SLAViolations - scalerSum.SLAViolations,
			StaticPeakGPUHours:      staticGPUHours,
			GPUHoursSavedVsStatic:   savedVsStatic,
			MonthlyUSDSavedVsStatic: monthlySavedVsStatic,
			GPUHoursDeltaVsNaiveHPA: round2(scalerSum.GPUHours - naiveSum.GPUHours),
		},
	}
}

type poolPhysics struct {
	gpuUtilPct   float64
	kvCachePct   float64
	waitingQueue float64
	runningReqs  float64
	ttftP95Ms    float64
	preemptions  int
}

// simulatePoolPhysics models realistic vLLM KV-cache memory pressure vs GPU compute utilization.
// Long-context RAG workloads saturate VRAM KV blocks far earlier than GPU SM% crosses typical 75% HPA targets.
func simulatePoolPhysics(replicas int, rps float64, avgPromptTokens int) poolPhysics {
	if replicas < 1 {
		replicas = 1
	}
	if rps <= 0 {
		return poolPhysics{
			gpuUtilPct:   0.04,
			kvCachePct:   0.01,
			waitingQueue: 0,
			runningReqs:  0,
			ttftP95Ms:    95,
			preemptions:  0,
		}
	}

	const kvTokensPerReplica = 480000.0
	const rpsCapacityPerReplica = 14.0

	// Active tokens resident in KV cache across in-flight requests (~1.8s average residence).
	activeTokens := rps * float64(avgPromptTokens) * 1.8
	rawKV := activeTokens / (float64(replicas) * kvTokensPerReplica)
	kvPct := math.Min(0.99, rawKV)

	// Running requests bounded by replica batch slots.
	running := math.Min(rps*1.8, float64(replicas)*28.0)

	// Waiting queue builds whenever KV cache exceeds 70% or arrival rate exceeds per-replica service capacity.
	waiting := 0.0
	if rawKV > 0.70 {
		waiting += (rawKV - 0.70) * float64(replicas) * 26.0
	}
	if rps > float64(replicas)*rpsCapacityPerReplica {
		waiting += (rps - float64(replicas)*rpsCapacityPerReplica) * 1.5
	}
	if rawKV > 0.92 {
		// Nonlinear queueing cliff once KV-cache blocks are exhausted.
		waiting += math.Pow(rawKV-0.92, 1.5) * float64(replicas) * 120.0
	}

	// KV-cache evictions / preemptions begin above 88% raw KV demand.
	preemptions := 0
	if rawKV > 0.88 {
		preemptions = int(math.Ceil((rawKV - 0.88) * 32.0 * float64(replicas)))
	}

	// P95 TTFT combines prompt prefill + queueing delay + KV contention + preemption recomputation.
	queuePerRep := waiting / float64(replicas)
	ttft := 160.0 + (float64(avgPromptTokens)/1000.0)*8.5 + queuePerRep*95.0
	if kvPct > 0.80 {
		ttft += (kvPct - 0.80) * 2800.0
	}
	if preemptions > 0 {
		ttft += float64(preemptions) * 48.0
	}

	// GPU compute utilization: memory-bandwidth bound during long-context decode, so SM% hovers 50-71%
	// even when KV cache is near 90%+. Only jumps past 75% once preemption recomputation storms hit.
	computeLoad := (rps / (float64(replicas) * 22.0)) * 0.58
	contextFactor := math.Min(0.14, (float64(avgPromptTokens)/30000.0)*0.14)
	recomputeSpike := math.Min(0.24, float64(preemptions)*0.008)
	gpuUtil := math.Min(0.98, 0.12+computeLoad+contextFactor+recomputeSpike)

	return poolPhysics{
		gpuUtilPct:   gpuUtil,
		kvCachePct:   kvPct,
		waitingQueue: waiting,
		runningReqs:  running,
		ttftP95Ms:    ttft,
		preemptions:  preemptions,
	}
}

func evaluateNaiveGPUHPA(cfg policy.Config, stepIdx, current int, gpuUtil float64, lastUp, lastDown *int) (int, string) {
	const targetGPU = 0.75
	ratio := gpuUtil / targetGPU
	raw := int(math.Ceil(float64(current) * ratio))
	if raw < cfg.MinReplicas {
		raw = cfg.MinReplicas
	}
	if raw < 1 && cfg.MinReplicas == 0 && gpuUtil > 0.05 {
		raw = 1
	}
	if raw > cfg.MaxReplicas {
		raw = cfg.MaxReplicas
	}

	// Standard K8s HPA: fast scale-up (1 min), 5-min stabilization on scale-down.
	if raw > current {
		if stepIdx-*lastUp < 1 {
			return current, policy.ActionHold
		}
		// Standard HPA scales up by max 100% or +2 per step.
		step := raw - current
		maxStep := current
		if maxStep < 2 {
			maxStep = 2
		}
		if step > maxStep {
			raw = current + maxStep
		}
		*lastUp = stepIdx
		return raw, policy.ActionScaleUp
	}

	if raw < current {
		lastEvt := *lastUp
		if *lastDown > lastEvt {
			lastEvt = *lastDown
		}
		if stepIdx-lastEvt < 5 {
			return current, policy.ActionHold
		}
		// Conservative -1 scale-down.
		next := current - 1
		if next < cfg.MinReplicas {
			next = cfg.MinReplicas
		}
		*lastDown = stepIdx
		return next, policy.ActionScaleDown
	}

	return current, policy.ActionHold
}

func buildSyntheticPods(replicas int, phys poolPhysics, cumPreemptions float64) []scraper.PodMetrics {
	if replicas < 1 {
		replicas = 1
	}
	pods := make([]scraper.PodMetrics, replicas)
	for i := 0; i < replicas; i++ {
		// Add slight realistic shard skew (+2% KV cache on pod-0)
		kv := phys.kvCachePct
		if i == 0 && kv > 0.05 {
			kv = math.Min(0.99, kv+0.02)
		}
		pods[i] = scraper.PodMetrics{
			Target:           fmt.Sprintf("http://vllm-pod-%d:8000/metrics", i),
			Backend:          "vllm",
			KVCacheUsagePct:  kv,
			RequestsWaiting:  phys.waitingQueue / float64(replicas),
			RequestsRunning:  phys.runningReqs / float64(replicas),
			PreemptionsTotal: cumPreemptions / float64(replicas),
			TTFTP95Ms:        phys.ttftP95Ms,
			Healthy:          true,
		}
	}
	return pods
}

func summarizeController(steps []StepResult, cfg policy.Config, naive bool) ControllerSummary {
	if len(steps) == 0 {
		return ControllerSummary{}
	}
	sum := ControllerSummary{
		MinReplicas: math.MaxInt,
	}
	var ttftTotal float64
	var repTotal int

	for _, st := range steps {
		snap := st.QueueScaler
		if naive {
			snap = st.NaiveHPA
		}
		if snap.TTFTP95Ms > sum.PeakTTFTP95Ms {
			sum.PeakTTFTP95Ms = snap.TTFTP95Ms
		}
		ttftTotal += snap.TTFTP95Ms
		sum.TotalPreemption += snap.Preemptions
		if snap.TTFTP95Ms > cfg.TargetTTFTP95Ms {
			sum.SLAViolations++
		}
		if snap.ReadyReplicas > sum.PeakReplicas {
			sum.PeakReplicas = snap.ReadyReplicas
		}
		if snap.ReadyReplicas < sum.MinReplicas {
			sum.MinReplicas = snap.ReadyReplicas
		}
		repTotal += snap.ReadyReplicas
	}

	sum.PeakTTFTP95Ms = round1(sum.PeakTTFTP95Ms)
	sum.AvgTTFTP95Ms = round1(ttftTotal / float64(len(steps)))
	sum.AvgReplicas = round2(float64(repTotal) / float64(len(steps)))
	sum.GPUHours = round2(float64(repTotal*cfg.GPUsPerReplica) / 60.0)
	sum.EstimatedUSD = round2(sum.GPUHours * cfg.EffectiveGPUHourlyUSD())
	return sum
}

func round1(v float64) float64 { return math.Round(v*10) / 10 }
func round2(v float64) float64 { return math.Round(v*100) / 100 }
func round3(v float64) float64 { return math.Round(v*1000) / 1000 }
