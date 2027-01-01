package report

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/clearspan-engineering/vllm-queue-scaler/internal/policy"
	"github.com/clearspan-engineering/vllm-queue-scaler/internal/sim"
)

const (
	FormatTerminal = "terminal"
	FormatMarkdown = "markdown"
	FormatJSON     = "json"
)

// Options controls output rendering format and color styling.
type Options struct {
	Format string
	Color  bool
}

// ShouldUseColor returns true only when w is an interactive TTY and NO_COLOR/TERM=dumb are not set.
func ShouldUseColor(w io.Writer) bool {
	if _, noColor := os.LookupEnv("NO_COLOR"); noColor {
		return false
	}
	if strings.EqualFold(os.Getenv("TERM"), "dumb") {
		return false
	}
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	return fi.Mode()&os.ModeCharDevice != 0
}

// ValidateFormat checks whether format is one of terminal, markdown, or json.
func ValidateFormat(format string) error {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case FormatTerminal, FormatMarkdown, FormatJSON:
		return nil
	default:
		return fmt.Errorf("unsupported format %q (expected: terminal, markdown, json)", format)
	}
}

// RenderSimulation writes a 30-step simulation report in terminal, markdown, or json format.
func RenderSimulation(w io.Writer, res sim.SimulationResult, opts Options) error {
	switch strings.ToLower(strings.TrimSpace(opts.Format)) {
	case "", FormatTerminal:
		return renderSimTerminal(w, res, opts.Color)
	case FormatMarkdown:
		return renderSimMarkdown(w, res)
	case FormatJSON:
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(res)
	default:
		return fmt.Errorf("unsupported format %q", opts.Format)
	}
}

// RenderDecision writes a single live scaling Decision (--once) in terminal, markdown, or json format.
func RenderDecision(w io.Writer, dec policy.Decision, opts Options) error {
	switch strings.ToLower(strings.TrimSpace(opts.Format)) {
	case "", FormatTerminal:
		return renderDecisionTerminal(w, dec, opts.Color)
	case FormatMarkdown:
		return renderDecisionMarkdown(w, dec)
	case FormatJSON:
		payload := struct {
			SchemaVersion string          `json:"schemaVersion"`
			Decision      policy.Decision `json:"decision"`
		}{
			SchemaVersion: "1.0",
			Decision:      dec,
		}
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(payload)
	default:
		return fmt.Errorf("unsupported format %q", opts.Format)
	}
}

type palette struct {
	reset  string
	bold   string
	dim    string
	cyan   string
	green  string
	yellow string
	red    string
}

func makePalette(color bool) palette {
	if !color {
		return palette{}
	}
	return palette{
		reset:  "\033[0m",
		bold:   "\033[1m",
		dim:    "\033[2m",
		cyan:   "\033[36m",
		green:  "\033[32m",
		yellow: "\033[33m",
		red:    "\033[31m",
	}
}

func renderSimTerminal(w io.Writer, res sim.SimulationResult, color bool) error {
	p := makePalette(color)

	fmt.Fprintf(w, "%s%svllm-queue-scaler — Enterprise Traffic Burst & KV-Cache Cliff Simulation%s\n", p.bold, p.cyan, p.reset)
	fmt.Fprintf(w, "%sPool: %s | GPU Profile: %s | Target KV Cache: %.0f%% | Target TTFT P95: %.0fms%s\n\n",
		p.dim, res.PoolName, res.GPUProfile, res.TargetKVPct*100, res.TargetTTFTMs, p.reset)

	fmt.Fprintf(w, "%-4s %-13s %5s %5s | %-4s %5s %6s %7s %4s | %-4s %5s %6s %7s %4s %-16s\n",
		"Step", "Phase", "RPS", "Ctx",
		"HPA", "GPU%", "KV%", "TTFTms", "Prm",
		"QSc", "KV%", "Queue", "TTFTms", "Prm", "Action/Signal")
	fmt.Fprintln(w, strings.Repeat("-", 104))

	for _, st := range res.Steps {
		n := st.NaiveHPA
		q := st.QueueScaler

		actionLabel := q.Action
		if q.LimitingSignal != "" && q.LimitingSignal != policy.SignalSteady {
			actionLabel = fmt.Sprintf("%s(%s)", shortAction(q.Action), shortSignal(q.LimitingSignal))
		} else {
			actionLabel = shortAction(q.Action)
		}

		actionColor := p.dim
		switch q.Action {
		case policy.ActionPreemptionPanic:
			actionColor = p.red + p.bold
		case policy.ActionScaleUp:
			actionColor = p.yellow
		case policy.ActionScaleDown, policy.ActionScaleToZero:
			actionColor = p.green
		}

		naiveTTFTColor := ""
		if n.TTFTP95Ms > res.TargetTTFTMs {
			naiveTTFTColor = p.red
		}
		scalerTTFTColor := p.green
		if q.TTFTP95Ms > res.TargetTTFTMs {
			scalerTTFTColor = p.yellow
		}

		fmt.Fprintf(w, "%-4d %-13s %5.0f %4dk | %2d->%-2d %4.0f%% %5.0f%% %s%6.0f%s %4d | %2d->%-2d %4.0f%% %6.1f %s%6.0f%s %4d %s%-16s%s\n",
			st.Step, st.Phase, st.RequestsPerSec, st.AvgPromptTokens/1000,
			n.ReadyReplicas, n.DesiredReplicas, n.GPUUtilPct*100, n.KVCachePct*100, naiveTTFTColor, n.TTFTP95Ms, p.reset, n.Preemptions,
			q.ReadyReplicas, q.DesiredReplicas, q.KVCachePct*100, q.WaitingQueue, scalerTTFTColor, q.TTFTP95Ms, p.reset, q.Preemptions,
			actionColor, actionLabel, p.reset)
	}

	fmt.Fprintln(w, strings.Repeat("=", 104))
	fmt.Fprintf(w, "%sSide-by-Side Comparison (30-Minute Wave)%s\n", p.bold, p.reset)
	fmt.Fprintf(w, "  %-28s %-18s %-18s %s\n", "Metric", "Naive GPU% HPA", "vllm-queue-scaler", "Impact")
	fmt.Fprintf(w, "  %-28s %-18s %-18s %s%.1f%% lower peak TTFT%s\n",
		"Peak P95 TTFT",
		fmt.Sprintf("%.0f ms", res.NaiveSummary.PeakTTFTP95Ms),
		fmt.Sprintf("%.0f ms", res.ScalerSummary.PeakTTFTP95Ms),
		p.green, res.Comparison.PeakTTFTReductionPct, p.reset)
	fmt.Fprintf(w, "  %-28s %-18s %-18s %s%d SLA breaches prevented%s\n",
		"TTFT SLA Violations",
		fmt.Sprintf("%d / %d steps", res.NaiveSummary.SLAViolations, len(res.Steps)),
		fmt.Sprintf("%d / %d steps", res.ScalerSummary.SLAViolations, len(res.Steps)),
		p.green, res.Comparison.SLAViolationsPrevented, p.reset)
	fmt.Fprintf(w, "  %-28s %-18s %-18s %s%d preemptions prevented%s\n",
		"KV-Cache Preemptions",
		fmt.Sprintf("%d", res.NaiveSummary.TotalPreemption),
		fmt.Sprintf("%d", res.ScalerSummary.TotalPreemption),
		p.green, res.Comparison.PreemptionsPrevented, p.reset)
	fmt.Fprintf(w, "  %-28s %-18s %-18s %s%.2f GPU-hrs saved vs static peak (est. $%.0f/mo)%s\n",
		"Wave GPU-Hours (Avg Rep)",
		fmt.Sprintf("%.2f (%.1f rep)", res.NaiveSummary.GPUHours, res.NaiveSummary.AvgReplicas),
		fmt.Sprintf("%.2f (%.1f rep)", res.ScalerSummary.GPUHours, res.ScalerSummary.AvgReplicas),
		p.cyan, res.Comparison.GPUHoursSavedVsStatic, res.Comparison.MonthlyUSDSavedVsStatic, p.reset)

	return nil
}

func renderSimMarkdown(w io.Writer, res sim.SimulationResult) error {
	fmt.Fprintf(w, "# vllm-queue-scaler Simulation Report (%s)\n\n", res.PoolName)
	fmt.Fprintf(w, "- **GPU Profile:** `%s`\n", res.GPUProfile)
	fmt.Fprintf(w, "- **Target KV Cache:** `%.0f%%` | **Target P95 TTFT:** `%.0f ms`\n\n", res.TargetKVPct*100, res.TargetTTFTMs)

	fmt.Fprintln(w, "## Summary Comparison")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "| Metric | Naive GPU% HPA | `vllm-queue-scaler` | Impact |")
	fmt.Fprintln(w, "|---|---:|---:|---|")
	fmt.Fprintf(w, "| Peak P95 TTFT | %.0f ms | %.0f ms | **%.1f%% reduction** |\n",
		res.NaiveSummary.PeakTTFTP95Ms, res.ScalerSummary.PeakTTFTP95Ms, res.Comparison.PeakTTFTReductionPct)
	fmt.Fprintf(w, "| Mean P95 TTFT | %.0f ms | %.0f ms | Lower tail latency |\n",
		res.NaiveSummary.AvgTTFTP95Ms, res.ScalerSummary.AvgTTFTP95Ms)
	fmt.Fprintf(w, "| SLA Violations (>%.0fms) | %d | %d | **%d prevented** |\n",
		res.TargetTTFTMs, res.NaiveSummary.SLAViolations, res.ScalerSummary.SLAViolations, res.Comparison.SLAViolationsPrevented)
	fmt.Fprintf(w, "| KV-Cache Preemptions | %d | %d | **%d prevented** |\n",
		res.NaiveSummary.TotalPreemption, res.ScalerSummary.TotalPreemption, res.Comparison.PreemptionsPrevented)
	fmt.Fprintf(w, "| Wave GPU-Hours | %.2f | %.2f | **%.2f GPU-hrs saved vs static peak** (est. $%.0f/mo) |\n\n",
		res.NaiveSummary.GPUHours, res.ScalerSummary.GPUHours, res.Comparison.GPUHoursSavedVsStatic, res.Comparison.MonthlyUSDSavedVsStatic)

	fmt.Fprintln(w, "## Step-by-Step Trace")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "| Step | Phase | RPS | Ctx | HPA Rep | HPA TTFT (ms) | HPA Preempt | Scaler Rep | Scaler KV% | Scaler Queue | Scaler TTFT (ms) | Scaler Preempt | Action |")
	fmt.Fprintln(w, "|---:|---|---:|---:|---|---:|---:|---|---:|---:|---:|---:|---|")
	for _, st := range res.Steps {
		n := st.NaiveHPA
		q := st.QueueScaler
		fmt.Fprintf(w, "| %d | %s | %.0f | %dk | %d→%d | %.0f | %d | %d→%d | %.0f%% | %.1f | %.0f | %d | `%s` (%s) |\n",
			st.Step, st.Phase, st.RequestsPerSec, st.AvgPromptTokens/1000,
			n.ReadyReplicas, n.DesiredReplicas, n.TTFTP95Ms, n.Preemptions,
			q.ReadyReplicas, q.DesiredReplicas, q.KVCachePct*100, q.WaitingQueue, q.TTFTP95Ms, q.Preemptions,
			q.Action, q.LimitingSignal)
	}
	return nil
}

func renderDecisionTerminal(w io.Writer, d policy.Decision, color bool) error {
	p := makePalette(color)

	actionColor := p.green
	switch d.Action {
	case policy.ActionPreemptionPanic:
		actionColor = p.red + p.bold
	case policy.ActionScaleUp:
		actionColor = p.yellow + p.bold
	case policy.ActionScaleDown, policy.ActionScaleToZero:
		actionColor = p.cyan + p.bold
	}

	fmt.Fprintf(w, "%s%svllm-queue-scaler — Scaling Decision%s (%s)\n", p.bold, p.cyan, p.reset, d.PoolName)
	fmt.Fprintf(w, "  Action:           %s%s%s (%d -> %d replicas, raw=%d)\n",
		actionColor, strings.ToUpper(d.Action), p.reset, d.CurrentReplicas, d.DesiredReplicas, d.RawDesiredReplicas)
	fmt.Fprintf(w, "  Limiting Signal:  %s (Saturation Score: %.1f)\n", d.LimitingSignal, d.SaturationScore)
	fmt.Fprintf(w, "  Telemetry:        KV Max=%.1f%% (Avg=%.1f%%) | Queue=%.0f (%.1f/rep) | Running=%.0f | TTFT P95=%.0fms | Preempt Δ=%.0f\n",
		d.Aggregate.MaxKVCachePct*100, d.Aggregate.AvgKVCachePct*100,
		d.Aggregate.TotalWaitingQueue, d.Aggregate.QueuePerReplica,
		d.Aggregate.TotalRunning, d.Aggregate.MaxTTFTP95Ms, d.PreemptionDelta)
	fmt.Fprintf(w, "  GPU Cost (%s):   Current $%.2f/hr ($%.0f/mo) -> Desired $%.2f/hr ($%.0f/mo)\n",
		d.Cost.GPUProfile, d.Cost.CurrentHourlyUSD, d.Cost.CurrentMonthlyUSD, d.Cost.DesiredHourlyUSD, d.Cost.DesiredMonthlyUSD)

	if len(d.Reasons) > 0 {
		fmt.Fprintf(w, "\n%sReasons:%s\n", p.bold, p.reset)
		for _, r := range d.Reasons {
			fmt.Fprintf(w, "  - %s\n", r)
		}
	}

	if len(d.Pods) > 0 {
		fmt.Fprintf(w, "\n%sPer-Pod Telemetry (%d/%d healthy):%s\n", p.bold, d.Aggregate.HealthyPods, d.Aggregate.TotalPods, p.reset)
		for _, pod := range d.Pods {
			if !pod.Healthy {
				fmt.Fprintf(w, "  - %s: %sUNHEALTHY%s (%s)\n", pod.Target, p.red, p.reset, pod.Error)
				continue
			}
			fmt.Fprintf(w, "  - %s [%s]: KV=%.1f%% Queue=%.0f Run=%.0f TTFT_P95=%.0fms Preempt=%.0f\n",
				pod.Target, pod.Backend, pod.KVCacheUsagePct*100, pod.RequestsWaiting, pod.RequestsRunning, pod.TTFTP95Ms, pod.PreemptionsTotal)
		}
	}
	return nil
}

func renderDecisionMarkdown(w io.Writer, d policy.Decision) error {
	fmt.Fprintf(w, "# vllm-queue-scaler Decision: `%s`\n\n", d.PoolName)
	fmt.Fprintln(w, "| Field | Value |")
	fmt.Fprintln(w, "|---|---|")
	fmt.Fprintf(w, "| Action | `%s` (`%d → %d` replicas) |\n", d.Action, d.CurrentReplicas, d.DesiredReplicas)
	fmt.Fprintf(w, "| Limiting Signal | `%s` |\n", d.LimitingSignal)
	fmt.Fprintf(w, "| Saturation Score | `%.1f` |\n", d.SaturationScore)
	fmt.Fprintf(w, "| Max KV Cache | `%.1f%%` |\n", d.Aggregate.MaxKVCachePct*100)
	fmt.Fprintf(w, "| Waiting Queue | `%.0f` (`%.1f`/replica) |\n", d.Aggregate.TotalWaitingQueue, d.Aggregate.QueuePerReplica)
	fmt.Fprintf(w, "| Worst P95 TTFT | `%.0f ms` |\n", d.Aggregate.MaxTTFTP95Ms)
	fmt.Fprintf(w, "| Desired GPU Spend | `$%.2f/hr` (`$%.0f/mo`, %s) |\n\n", d.Cost.DesiredHourlyUSD, d.Cost.DesiredMonthlyUSD, d.Cost.GPUProfile)

	if len(d.Reasons) > 0 {
		fmt.Fprintln(w, "## Reasons")
		for _, r := range d.Reasons {
			fmt.Fprintf(w, "- %s\n", r)
		}
	}
	return nil
}

func shortAction(a string) string {
	switch a {
	case policy.ActionPreemptionPanic:
		return "PANIC"
	case policy.ActionScaleUp:
		return "UP"
	case policy.ActionScaleDown:
		return "DOWN"
	case policy.ActionScaleToZero:
		return "ZERO"
	default:
		return "HOLD"
	}
}

func shortSignal(s string) string {
	switch s {
	case policy.SignalKVCache:
		return "kv"
	case policy.SignalWaitingQueue:
		return "queue"
	case policy.SignalTTFTP95:
		return "ttft"
	case policy.SignalPreemptions:
		return "preempt"
	case policy.SignalIdleScaleToZero:
		return "idle0"
	default:
		return s
	}
}
