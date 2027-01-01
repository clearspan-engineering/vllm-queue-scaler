# Architecture — `vllm-queue-scaler`

`vllm-queue-scaler` is a zero-dependency Go 1.24 KV-cache and queue-aware autoscaling adapter and offline traffic simulator for vLLM and SGLang GPU inference pools.

## Why GPU% HPA Fails for LLM Inference

Standard Kubernetes HorizontalPodAutoscalers driven by NVIDIA DCGM GPU utilization fail on continuous-batching LLM servers for two structural reasons:
1. **Static VRAM Pre-Allocation:** vLLM and SGLang pre-allocate 85–95% of GPU memory at startup for the PagedAttention KV-cache block table, so GPU memory utilization looks flat regardless of live traffic.
2. **Memory-Bandwidth Bottlenecking:** During long-context RAG bursts (16k–32k tokens), decode is memory-bandwidth bound. GPU SM compute utilization frequently hovers at 55–70% even while KV-cache blocks hit 95%, waiting queues build, and vLLM begins evicting/recomputing active sequences (preemptions), pushing P95 TTFT over 3–5 seconds.

`vllm-queue-scaler` scrapes native vLLM and SGLang Prometheus metrics directly, computes a composite saturation score, enforces asymmetric cooldown stabilization and Preemption Panic Mode, and exports KEDA-ready metrics without requiring Kubernetes API write permissions.

---

## C4 Level 1 — System Context

```mermaid
flowchart LR
    Operator["Platform / SRE Engineer"]
    Clients["Enterprise AI / RAG Clients"]
    Pool["vLLM / SGLang GPU Pool"]
    Scaler["vllm-queue-scaler (Read-Only Adapter & CLI)"]
    KEDA["KEDA / Prometheus / HPA"]
    K8s["Kubernetes Control Plane"]

    Clients -->|"Inference Requests"| Pool
    Operator -->|"Policy JSON & Offline Simulation"| Scaler
    Scaler -->|"HTTP GET /metrics (No Redirects, 4 MiB Cap)"| Pool
    KEDA -->|"Scrape /metrics or POST /api/v1/keda/scale"| Scaler
    KEDA -->|"Scale Deployment Replicas"| K8s
    K8s -->|"Provision / Drain GPU Pods"| Pool
```

---

## C4 Level 2 — Container Diagram

```mermaid
flowchart TD
    subgraph Cluster["Kubernetes Inference Namespace"]
        VLLM["vLLM / SGLang Pods (:8000/metrics)"]
        CM["ConfigMap (policy.json)"]
        Secret["Secret (SCALER_AUTH_TOKEN)"]

        subgraph AdapterPod["vllm-queue-scaler Pod (distroless nonroot)"]
            Poller["Background Scraper Poller"]
            Engine["Stateful Policy Decision Engine"]
            HTTP["Hardened HTTP Adapter (:8080)"]
        end

        Prom["Prometheus / KEDA ScaledObject"]
    end

    CM -.->|"Read-Only Mount"| Engine
    Secret -.->|"Env Var (Constant-Time Auth)"| HTTP
    Poller -->|"Concurrent Scrape"| VLLM
    Poller -->|"PodMetrics"| Engine
    Engine -->|"Cached Decision"| HTTP
    Prom -->|"GET /metrics & POST /api/v1/keda/scale"| HTTP
```

---

## C4 Level 3 — Component Diagram

```mermaid
flowchart LR
    CLI["cmd/vllm-queue-scaler (CLI & Signal Lifecycle)"]
    Scraper["internal/scraper (Pure Stdlib Prometheus Parser & P95 Histogram Math)"]
    Policy["internal/policy (Strict JSON Config & Scaling Decision Engine)"]
    Server["internal/server (HTTP Adapter, Prometheus Exporter, KEDA Endpoint)"]
    Sim["internal/sim (30-Step Naive HPA vs Queue Scaler Simulator)"]
    Report["internal/report (Terminal, Markdown, JSON Renderers)"]

    CLI --> Scraper
    CLI --> Policy
    CLI --> Server
    CLI --> Sim
    CLI --> Report
    Server --> Scraper
    Server --> Policy
    Sim --> Policy
    Sim --> Scraper
    Report --> Sim
    Report --> Policy
```

---

## Composite Saturation Formula & Replica Math

For a pool with $R$ current replicas ($R_{\text{eff}} = \max(R, 1)$) and healthy pod telemetry:

1. **Per-Signal Demand Ratios**
   - KV-cache ratio: $r_{\text{kv}} = \dfrac{\max_i(\text{kv\_cache}_i)}{T_{\text{kv}}}$ (default $T_{\text{kv}} = 0.75$)
   - Queue ratio: $r_{\text{queue}} = \dfrac{\sum_i \text{waiting}_i / R_{\text{eff}}}{T_{\text{queue}}}$ (default $T_{\text{queue}} = 4$)
   - P95 TTFT ratio: $r_{\text{ttft}} = \dfrac{\max_i(\text{ttft\_p95\_ms}_i)}{T_{\text{ttft}}}$ (default $T_{\text{ttft}} = 800\text{ ms}$)

2. **Composite Saturation Score**
   - $r_{\max} = \max(r_{\text{kv}}, r_{\text{queue}}, r_{\text{ttft}})$
   - $\text{SaturationScore} = 100 \times r_{\max}$ (elevated to at least $100 \times F_{\text{burst}}$ during Preemption Panic Mode)

3. **Cold-Start Headroom Padding**
   - When scaling up ($r > 1.0$), desired replicas are padded by:
     $$H = 1 + \min\!\left(0.25,\ \frac{\text{coldStartHeadroomSeconds}}{600}\right)$$
   - Raw desired replicas:
     $$R_{\text{raw}} = \max\!\left(\lceil R_{\text{eff}} \cdot r_{\text{kv}} \cdot H_{\text{kv}} \rceil,\ \lceil R_{\text{eff}} \cdot r_{\text{queue}} \cdot H_{\text{queue}} \rceil,\ \lceil R_{\text{eff}} \cdot r_{\text{ttft}} \cdot H_{\text{ttft}} \rceil\right)$$

4. **Preemption Panic Mode**
   - Per-pod preemption counters (`vllm:num_preemptions_total`) are diffed across scrapes (handling pod restart counter resets).
   - If $\Delta\text{preemptions} > 0$, `PreemptionPanic` activates, sets `limitingSignal = preemptions`, forces $R_{\text{raw}} \ge \max(R + 1, \lceil R_{\text{eff}} \cdot F_{\text{burst}} \rceil)$, and **bypasses the scale-up cooldown**.

5. **Anti-Flapping Hysteresis & Asymmetric Cooldowns**
   - Scale-down is allowed only when projected post-scale-down utilization remains $\le 85\%$ of target thresholds AND `scaleDownCooldownSeconds` (default 300s) has elapsed since the last scale-up or scale-down.
   - Scale-up uses a fast cooldown (`scaleUpCooldownSeconds`, default 30s) to stay ahead of the KV-cache cliff.

---

## Scaling State Machine

```mermaid
stateDiagram-v2
    [*] --> Steady
    Steady --> ScaleUp : "maxRatio > 1.0 & upCooldown clear"
    Steady --> PreemptionPanic : "preemptionDelta > 0 (bypasses cooldown)"
    Steady --> ScaleDown : "projectedLoad <= 0.85 & downCooldown clear"
    Steady --> IdleTimer : "waiting=0, running=0, kv<=2%"

    ScaleUp --> CooldownHold : "within scaleUpCooldownSeconds"
    PreemptionPanic --> Steady : "preemptions cease & KV stabilizes"
    CooldownHold --> Steady : "load normalizes"
    CooldownHold --> PreemptionPanic : "preemptionDelta > 0"

    ScaleDown --> Steady : "load stabilizes"
    IdleTimer --> Steady : "traffic arrives"
    IdleTimer --> ScaleToZero : "idle >= scaleToZeroIdleMinutes & minReplicas == 0"
    ScaleToZero --> ScaleUp : "waiting > 0 (instant wake-up)"
```
