package policy

import (
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/clearspan-engineering/vllm-queue-scaler/internal/scraper"
)

const (
	// HoursPerMonth is the standard cloud billing monthly average (365 * 24 / 12).
	HoursPerMonth = 730.0

	// LimitingSignal values emitted in Decision traces.
	SignalKVCache         = "kv_cache"
	SignalWaitingQueue    = "waiting_queue"
	SignalTTFTP95         = "ttft_p95"
	SignalPreemptions     = "preemptions"
	SignalIdleScaleToZero = "idle_scale_to_zero"
	SignalSteady          = "steady"

	// Scaling action values.
	ActionHold            = "hold"
	ActionScaleUp         = "scale_up"
	ActionScaleDown       = "scale_down"
	ActionScaleToZero     = "scale_to_zero"
	ActionPreemptionPanic = "preemption_panic"
)

// AggregateMetrics summarizes scraped telemetry across all pods in the pool.
type AggregateMetrics struct {
	HealthyPods       int     `json:"healthyPods"`
	TotalPods         int     `json:"totalPods"`
	MaxKVCachePct     float64 `json:"maxKVCachePct"`
	AvgKVCachePct     float64 `json:"avgKVCachePct"`
	TotalWaitingQueue float64 `json:"totalWaitingQueue"`
	QueuePerReplica   float64 `json:"queuePerReplica"`
	TotalRunning      float64 `json:"totalRunning"`
	MaxTTFTP95Ms      float64 `json:"maxTTFTP95Ms"`
	TotalPreemptions  float64 `json:"totalPreemptions"`
}

// CostEstimate projects hourly and monthly GPU spend for current vs desired replica counts.
type CostEstimate struct {
	GPUProfile        string  `json:"gpuProfile"`
	GPUsPerReplica    int     `json:"gpusPerReplica"`
	GPUHourlyUSD      float64 `json:"gpuHourlyUSD"`
	CurrentHourlyUSD  float64 `json:"currentHourlyUSD"`
	DesiredHourlyUSD  float64 `json:"desiredHourlyUSD"`
	CurrentMonthlyUSD float64 `json:"currentMonthlyUSD"`
	DesiredMonthlyUSD float64 `json:"desiredMonthlyUSD"`
}

// Decision is the complete, auditable output of a single autoscaling evaluation cycle.
type Decision struct {
	Timestamp                time.Time            `json:"timestamp"`
	PoolName                 string               `json:"poolName"`
	CurrentReplicas          int                  `json:"currentReplicas"`
	RawDesiredReplicas       int                  `json:"rawDesiredReplicas"`
	DesiredReplicas          int                  `json:"desiredReplicas"`
	Action                   string               `json:"action"`
	LimitingSignal           string               `json:"limitingSignal"`
	SaturationScore          float64              `json:"saturationScore"`
	SaturationRatio          float64              `json:"saturationRatio"`
	PreemptionPanic          bool                 `json:"preemptionPanic"`
	PreemptionDelta          float64              `json:"preemptionDelta"`
	ScaleToZeroEligible      bool                 `json:"scaleToZeroEligible"`
	IdleDurationSeconds      float64              `json:"idleDurationSeconds"`
	CooldownActive           bool                 `json:"cooldownActive"`
	CooldownRemainingSeconds float64              `json:"cooldownRemainingSeconds"`
	Aggregate                AggregateMetrics     `json:"aggregate"`
	Cost                     CostEstimate         `json:"cost"`
	Reasons                  []string             `json:"reasons"`
	Pods                     []scraper.PodMetrics `json:"pods"`
}

// Engine maintains cooldown stabilization, idle timers, and preemption counter deltas.
type Engine struct {
	mu              sync.Mutex
	cfg             Config
	lastScaleUp     time.Time
	lastScaleDown   time.Time
	idleSince       time.Time
	prevPreemptions map[string]float64
}

// NewEngine creates a thread-safe scaling decision engine for the provided policy Config.
func NewEngine(cfg Config) *Engine {
	return &Engine{
		cfg:             cfg,
		prevPreemptions: make(map[string]float64),
	}
}

// Config returns a copy of the engine's policy configuration.
func (e *Engine) Config() Config {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cfg
}

// Evaluate computes the next scaling Decision from current replica count and scraped pod metrics.
func (e *Engine) Evaluate(now time.Time, currentReplicas int, pods []scraper.PodMetrics) Decision {
	e.mu.Lock()
	defer e.mu.Unlock()

	if now.IsZero() {
		now = time.Now().UTC()
	}
	if currentReplicas < 0 {
		currentReplicas = 0
	}

	podsCopy := make([]scraper.PodMetrics, len(pods))
	copy(podsCopy, pods)

	agg := AggregateMetrics{
		TotalPods: len(podsCopy),
	}

	var kvSum float64
	var preemptionDelta float64
	reasons := make([]string, 0, 6)

	for _, p := range podsCopy {
		if !p.Healthy {
			reasons = append(reasons, fmt.Sprintf("pod %s unhealthy: %s", p.Target, p.Error))
			continue
		}
		agg.HealthyPods++
		kvSum += p.KVCacheUsagePct
		if p.KVCacheUsagePct > agg.MaxKVCachePct {
			agg.MaxKVCachePct = p.KVCacheUsagePct
		}
		agg.TotalWaitingQueue += p.RequestsWaiting
		agg.TotalRunning += p.RequestsRunning
		if p.TTFTP95Ms > agg.MaxTTFTP95Ms {
			agg.MaxTTFTP95Ms = p.TTFTP95Ms
		}
		agg.TotalPreemptions += p.PreemptionsTotal

		key := p.Target
		if prev, seen := e.prevPreemptions[key]; seen {
			if p.PreemptionsTotal > prev {
				preemptionDelta += p.PreemptionsTotal - prev
			} else if p.PreemptionsTotal < prev && p.PreemptionsTotal > 0 {
				// Counter reset after pod restart with new preemptions already observed.
				preemptionDelta += p.PreemptionsTotal
			}
		}
		e.prevPreemptions[key] = p.PreemptionsTotal
	}

	if agg.HealthyPods > 0 {
		agg.AvgKVCachePct = round4(kvSum / float64(agg.HealthyPods))
	}
	agg.MaxKVCachePct = round4(agg.MaxKVCachePct)
	agg.MaxTTFTP95Ms = round1(agg.MaxTTFTP95Ms)

	effectiveReplicas := currentReplicas
	if effectiveReplicas < 1 {
		effectiveReplicas = 1
	}
	agg.QueuePerReplica = round2(agg.TotalWaitingQueue / float64(effectiveReplicas))

	decision := Decision{
		Timestamp:       now.UTC(),
		PoolName:        e.cfg.PoolName,
		CurrentReplicas: currentReplicas,
		Action:          ActionHold,
		LimitingSignal:  SignalSteady,
		PreemptionDelta: preemptionDelta,
		Aggregate:       agg,
		Pods:            podsCopy,
	}

	// Guard: if we have running replicas but zero healthy telemetry, hold steady to prevent blind scale-down.
	if agg.HealthyPods == 0 {
		desired := clampInt(currentReplicas, e.cfg.MinReplicas, e.cfg.MaxReplicas)
		decision.RawDesiredReplicas = desired
		decision.DesiredReplicas = desired
		if currentReplicas == 0 && e.cfg.MinReplicas == 0 {
			reasons = append(reasons, "pool currently scaled to zero; no active pods scraped")
		} else {
			reasons = append(reasons, "no healthy pod telemetry available; holding replica count to prevent blind scale-down")
		}
		decision.Reasons = reasons
		decision.Cost = e.estimateCost(currentReplicas, desired)
		return decision
	}

	// Compute normalized demand ratios against configured targets.
	kvRatio := agg.MaxKVCachePct / e.cfg.TargetKVCachePct
	queueRatio := agg.QueuePerReplica / e.cfg.TargetQueuePerReplica
	ttftRatio := agg.MaxTTFTP95Ms / e.cfg.TargetTTFTP95Ms

	maxRatio := kvRatio
	dominantSignal := SignalKVCache
	if queueRatio > maxRatio {
		maxRatio = queueRatio
		dominantSignal = SignalWaitingQueue
	}
	if ttftRatio > maxRatio {
		maxRatio = ttftRatio
		dominantSignal = SignalTTFTP95
	}

	preemptionPanic := preemptionDelta > 0
	saturationScore := round1(maxRatio * 100.0)
	if preemptionPanic {
		panicScore := round1(e.cfg.PreemptionBurstFactor * 100.0)
		if panicScore > saturationScore {
			saturationScore = panicScore
		}
	}
	decision.SaturationScore = saturationScore
	decision.SaturationRatio = round4(saturationScore / 100.0)
	decision.PreemptionPanic = preemptionPanic

	// Track idle state for scale-to-zero eligibility.
	isIdle := agg.TotalWaitingQueue == 0 && agg.TotalRunning == 0 && agg.MaxKVCachePct <= 0.02 && !preemptionPanic
	if isIdle {
		if e.idleSince.IsZero() {
			e.idleSince = now
		}
		decision.IdleDurationSeconds = round1(now.Sub(e.idleSince).Seconds())
		if e.cfg.ScaleToZeroIdleMinutes > 0 && now.Sub(e.idleSince) >= time.Duration(e.cfg.ScaleToZeroIdleMinutes)*time.Minute {
			decision.ScaleToZeroEligible = true
		}
	} else {
		e.idleSince = time.Time{}
	}

	// Cold-start headroom multiplier proactively pads scale-up so new GPU pods boot before KV cache hits 100%.
	headroom := 1.0
	if e.cfg.ColdStartHeadroomSeconds > 0 {
		headroom = 1.0 + math.Min(0.25, float64(e.cfg.ColdStartHeadroomSeconds)/600.0)
	}

	scaleUpFactor := func(r float64) float64 {
		if r > 1.0 {
			return headroom
		}
		return 1.0
	}

	desiredKV := int(math.Ceil(float64(effectiveReplicas) * kvRatio * scaleUpFactor(kvRatio)))
	desiredQueue := int(math.Ceil(float64(effectiveReplicas) * queueRatio * scaleUpFactor(queueRatio)))
	desiredTTFT := int(math.Ceil(float64(effectiveReplicas) * ttftRatio * scaleUpFactor(ttftRatio)))

	rawDesired := maxInt(desiredKV, maxInt(desiredQueue, desiredTTFT))

	// Wake-up from zero on any observed work.
	if currentReplicas == 0 && !isIdle && rawDesired < 1 {
		rawDesired = 1
	}

	// Anti-flapping hysteresis when scaling down: only scale down if remaining replicas stay <= 85% of target.
	if !isIdle && rawDesired < currentReplicas && currentReplicas > 1 {
		projectedLoadPerRemaining := float64(currentReplicas) * maxRatio / float64(rawDesired)
		if projectedLoadPerRemaining > 0.85 {
			safeDesired := int(math.Ceil(float64(currentReplicas) * maxRatio / 0.85))
			if safeDesired > currentReplicas {
				safeDesired = currentReplicas
			}
			if safeDesired > rawDesired {
				rawDesired = safeDesired
			}
		}
	}

	// Preemption Panic Mode forces immediate burst scale-up on active KV-cache evictions.
	if preemptionPanic {
		panicTarget := int(math.Ceil(float64(effectiveReplicas) * e.cfg.PreemptionBurstFactor))
		if panicTarget <= currentReplicas {
			panicTarget = currentReplicas + 1
		}
		if panicTarget > rawDesired {
			rawDesired = panicTarget
		}
		reasons = append(reasons, fmt.Sprintf(
			"PREEMPTION PANIC: detected %.0f new KV-cache preemptions; forcing burst scale-up (factor %.2fx)",
			preemptionDelta, e.cfg.PreemptionBurstFactor,
		))
	}

	// Determine effective floor (respecting scale-to-zero idle window when minReplicas == 0).
	effectiveMin := e.cfg.MinReplicas
	if e.cfg.MinReplicas == 0 {
		if decision.ScaleToZeroEligible {
			effectiveMin = 0
			rawDesired = 0
			reasons = append(reasons, fmt.Sprintf(
				"pool idle for %.0fs (>= %dm threshold); eligible for scale-to-zero",
				decision.IdleDurationSeconds, e.cfg.ScaleToZeroIdleMinutes,
			))
		} else if currentReplicas > 0 {
			effectiveMin = 1
			if isIdle && e.cfg.ScaleToZeroIdleMinutes > 0 {
				reasons = append(reasons, fmt.Sprintf(
					"pool idle for %.0fs of %dm scale-to-zero window; holding 1 warm replica",
					decision.IdleDurationSeconds, e.cfg.ScaleToZeroIdleMinutes,
				))
			}
		}
	} else if decision.ScaleToZeroEligible {
		reasons = append(reasons, fmt.Sprintf(
			"pool idle for %.0fs (>= %dm threshold) but floored at minReplicas=%d",
			decision.IdleDurationSeconds, e.cfg.ScaleToZeroIdleMinutes, e.cfg.MinReplicas,
		))
	}

	clamped := clampInt(rawDesired, effectiveMin, e.cfg.MaxReplicas)
	decision.RawDesiredReplicas = clamped

	desired := clamped
	if clamped > currentReplicas {
		// Scale-up path: fast cooldown, bypassed during Preemption Panic or wake-from-zero.
		upCooldown := time.Duration(e.cfg.ScaleUpCooldownSeconds) * time.Second
		if !preemptionPanic && currentReplicas > 0 && !e.lastScaleUp.IsZero() && now.Sub(e.lastScaleUp) < upCooldown {
			rem := upCooldown - now.Sub(e.lastScaleUp)
			decision.CooldownActive = true
			decision.CooldownRemainingSeconds = round1(rem.Seconds())
			desired = currentReplicas
			reasons = append(reasons, fmt.Sprintf(
				"scale-up cooldown active (%.0fs remaining); holding %d replicas (raw desired %d)",
				decision.CooldownRemainingSeconds, currentReplicas, clamped,
			))
		} else {
			if e.cfg.MaxScaleUpStep > 0 && desired-currentReplicas > e.cfg.MaxScaleUpStep {
				desired = currentReplicas + e.cfg.MaxScaleUpStep
				reasons = append(reasons, fmt.Sprintf("capped scale-up step to +%d replicas", e.cfg.MaxScaleUpStep))
			}
			e.lastScaleUp = now
			if preemptionPanic {
				decision.Action = ActionPreemptionPanic
				decision.LimitingSignal = SignalPreemptions
			} else {
				decision.Action = ActionScaleUp
				decision.LimitingSignal = dominantSignal
			}
			reasons = append(reasons, fmt.Sprintf(
				"scaling up %d -> %d (signal=%s, kv=%.1f%%, queue=%.1f/rep, ttft_p95=%.0fms, headroom=%.2fx)",
				currentReplicas, desired, decision.LimitingSignal,
				agg.MaxKVCachePct*100, agg.QueuePerReplica, agg.MaxTTFTP95Ms, headroom,
			))
		}
	} else if clamped < currentReplicas {
		// Scale-down path: conservative cooldown after either scale-up or scale-down to prevent GPU thrashing.
		downCooldown := time.Duration(e.cfg.ScaleDownCooldownSeconds) * time.Second
		var lastEvent time.Time
		if e.lastScaleUp.After(e.lastScaleDown) {
			lastEvent = e.lastScaleUp
		} else {
			lastEvent = e.lastScaleDown
		}
		if !lastEvent.IsZero() && now.Sub(lastEvent) < downCooldown {
			rem := downCooldown - now.Sub(lastEvent)
			decision.CooldownActive = true
			decision.CooldownRemainingSeconds = round1(rem.Seconds())
			desired = currentReplicas
			reasons = append(reasons, fmt.Sprintf(
				"scale-down stabilization active (%.0fs remaining); holding %d replicas to avoid GPU cold-start thrashing",
				decision.CooldownRemainingSeconds, currentReplicas,
			))
		} else {
			if e.cfg.MaxScaleDownStep > 0 && currentReplicas-desired > e.cfg.MaxScaleDownStep {
				desired = currentReplicas - e.cfg.MaxScaleDownStep
				reasons = append(reasons, fmt.Sprintf("capped scale-down step to -%d replica(s)", e.cfg.MaxScaleDownStep))
			}
			e.lastScaleDown = now
			if desired == 0 {
				decision.Action = ActionScaleToZero
				decision.LimitingSignal = SignalIdleScaleToZero
				reasons = append(reasons, fmt.Sprintf("scaling down %d -> 0 (idle scale-to-zero)", currentReplicas))
			} else {
				decision.Action = ActionScaleDown
				decision.LimitingSignal = dominantSignal
				reasons = append(reasons, fmt.Sprintf(
					"scaling down %d -> %d (saturation=%.1f%%, kv=%.1f%%, queue=%.1f/rep)",
					currentReplicas, desired, saturationScore, agg.MaxKVCachePct*100, agg.QueuePerReplica,
				))
			}
		}
	} else {
		// Holding steady.
		if preemptionPanic {
			decision.LimitingSignal = SignalPreemptions
			reasons = append(reasons, fmt.Sprintf("at maxReplicas=%d during preemption panic; consider raising ceiling", e.cfg.MaxReplicas))
		} else if maxRatio >= 1.0 && currentReplicas == e.cfg.MaxReplicas {
			decision.LimitingSignal = dominantSignal
			reasons = append(reasons, fmt.Sprintf("saturated (%.1f%%) on %s but capped at maxReplicas=%d", saturationScore, dominantSignal, e.cfg.MaxReplicas))
		} else {
			decision.LimitingSignal = SignalSteady
			reasons = append(reasons, fmt.Sprintf(
				"steady at %d replicas (saturation=%.1f%%, kv=%.1f%%, queue=%.1f/rep, ttft_p95=%.0fms)",
				currentReplicas, saturationScore, agg.MaxKVCachePct*100, agg.QueuePerReplica, agg.MaxTTFTP95Ms,
			))
		}
	}

	decision.DesiredReplicas = desired
	decision.Reasons = reasons
	decision.Cost = e.estimateCost(currentReplicas, desired)
	return decision
}

func (e *Engine) estimateCost(currentReplicas, desiredReplicas int) CostEstimate {
	unitHourly := e.cfg.EffectiveGPUHourlyUSD()
	curHourly := round2(float64(currentReplicas*e.cfg.GPUsPerReplica) * unitHourly)
	desHourly := round2(float64(desiredReplicas*e.cfg.GPUsPerReplica) * unitHourly)
	return CostEstimate{
		GPUProfile:        e.cfg.GPUProfile,
		GPUsPerReplica:    e.cfg.GPUsPerReplica,
		GPUHourlyUSD:      unitHourly,
		CurrentHourlyUSD:  curHourly,
		DesiredHourlyUSD:  desHourly,
		CurrentMonthlyUSD: round2(curHourly * HoursPerMonth),
		DesiredMonthlyUSD: round2(desHourly * HoursPerMonth),
	}
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func round1(v float64) float64 { return math.Round(v*10) / 10 }
func round2(v float64) float64 { return math.Round(v*100) / 100 }
func round4(v float64) float64 { return math.Round(v*10000) / 10000 }
