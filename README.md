# vllm-queue-scaler

[![CI](https://github.com/clearspan-engineering/vllm-queue-scaler/actions/workflows/ci.yml/badge.svg)](https://github.com/clearspan-engineering/vllm-queue-scaler/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Go](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)](https://go.dev/)

> **Zero-dependency Go 1.24 KV-cache & queue-aware Kubernetes autoscaler adapter and offline traffic simulator for vLLM and SGLang GPU inference pools.**

Built by [Clearspan Engineering](https://clearspanengineering.com) to eliminate TTFT latency cliffs, KV-cache preemption storms, and GPU cold-start thrashing on production LLM clusters.

## Why Naive GPU% HPA Fails on vLLM & SGLang

Kubernetes HPAs scaling on GPU utilization consistently fail in production LLM deployments:
- **VRAM is pre-allocated at boot:** vLLM reserves 85–95% of GPU memory upfront for PagedAttention KV blocks, making GPU memory% a flat line.
- **Long-context RAG is memory-bandwidth bound:** During 16k–32k token bursts, GPU SM utilization hovers around 55–70% while KV-cache utilization crosses 90%, waiting queues spike, and vLLM begins evicting active sequences (preemptions) — driving P95 Time-To-First-Token (TTFT) past 3–5 seconds before a GPU% HPA ever reacts.

`vllm-queue-scaler` compiles to a single static binary with **zero third-party runtime dependencies**, scrapes native vLLM and SGLang `/metrics` endpoints directly, computes composite saturation and P95 TTFT from Prometheus histograms, and feeds clean scaling signals to KEDA or Kubernetes External Metrics.

```mermaid
flowchart LR
    Pool["vLLM / SGLang GPU Pool"]
    Scaler["vllm-queue-scaler (Read-Only Adapter)"]
    KEDA["KEDA / Prometheus / HPA"]
    K8s["Kubernetes Control Plane"]

    Scaler -->|"Scrape /metrics (KV Cache, Queue, TTFT, Preemptions)"| Pool
    KEDA -->|"GET /metrics or POST /api/v1/keda/scale"| Scaler
    KEDA -->|"Scale Replicas"| K8s
    K8s -->|"Provision / Drain GPU Pods"| Pool
```

## Key Capabilities

- **Pure-Stdlib Prometheus Scraper (`internal/scraper`):** Parses vLLM (`vllm:kv_cache_usage_perc`, legacy `vllm:gpu_cache_usage_perc`, `vllm:num_requests_waiting`, `vllm:num_requests_running`, `vllm:num_preemptions_total`, `vllm:time_to_first_token_seconds_bucket` P95 interpolation) and SGLang (`sglang:token_usage`, `sglang:num_queue_reqs`, `sglang:num_running_reqs`) with 4 MiB body caps and disabled HTTP redirects.
- **KV-Cache & Queue Decision Engine (`internal/policy`):** Strict JSON config validation (`DisallowUnknownFields`), composite Saturation Score, asymmetric cooldown windows (fast scale-up, conservative scale-down), **Preemption Panic Mode** (bypasses scale-up cooldown on active KV evictions), cold-start headroom padding, idle scale-to-zero eligibility, and GPU cost estimation (`L4`, `L40S`, `A100`, `H100`).
- **KEDA & Prometheus HTTP Adapter (`internal/server`):** Exposes `/healthz`, `/readyz`, `/metrics`, `/api/v1/decision`, and `POST /api/v1/keda/scale` with optional constant-time Bearer token auth (`SCALER_AUTH_TOKEN`).
- **30-Step Offline Burst Simulator (`internal/sim`):** Replays an enterprise traffic wave (idle → morning ramp → RAG long-context burst → KV-cache preemption spike → cooldown → evening drain) comparing **Naive GPU% HPA** vs **`vllm-queue-scaler`** side-by-side.

## Quickstart

```bash
make build

# 1. Run built-in 30-step Naive GPU% HPA vs vllm-queue-scaler comparison (zero network calls)
./bin/vllm-queue-scaler --demo

# 2. Strictly validate a policy JSON file in CI
./bin/vllm-queue-scaler --validate-config --config examples/vllm-l4-policy.json

# 3. Export a Markdown or JSON capacity simulation report (written with 0600 permissions)
./bin/vllm-queue-scaler --simulate \
  --config examples/vllm-l4-policy.json \
  --format markdown \
  --output capacity-report.md

# 4. One-shot live scrape & scaling decision against vLLM / SGLang pods
./bin/vllm-queue-scaler --once \
  --config examples/vllm-l4-policy.json \
  --targets http://127.0.0.1:8000/metrics

# 5. Run as a hardened HTTP metrics adapter & KEDA scaler
export SCALER_AUTH_TOKEN="replace-with-strong-secret"
./bin/vllm-queue-scaler --serve \
  --config examples/vllm-l4-policy.json \
  --listen :8080 \
  --poll-interval 10s
```

## CLI Flags

| Flag | Default | Description |
|---|---|---|
| `--demo` | `false` | Run built-in 30-step enterprise traffic burst & KV-cache cliff simulation |
| `--simulate` | `false` | Run 30-step offline simulation using `--config` policy (or defaults) |
| `--once` | `false` | One-shot live scrape of `--targets` and print scaling decision |
| `--serve` | `false` | Start HTTP metrics adapter (`/metrics`, `/api/v1/decision`, `/api/v1/keda/scale`) |
| `--validate-config` | `false` | Strictly validate `--config` JSON and exit `0` (valid) or `1` (invalid) |
| `--config` | `""` | Path to JSON policy file (see [examples/vllm-l4-policy.json](examples/vllm-l4-policy.json)) |
| `--targets` | `""` | Comma-separated list of vLLM/SGLang `/metrics` URLs |
| `--format` | `terminal` | Output format: `terminal`, `markdown`, or `json` (`NO_COLOR` & TTY aware) |
| `--output` | `""` | Write output to file with `0600` permissions |
| `--listen` | `:8080` | Bind address for `--serve` mode |
| `--poll-interval` | `10s` | Background scrape interval in `--serve` mode |
| `--scrape-timeout` | `3s` | Per-target HTTP scrape timeout |
| `--current-replicas` | `0` | Current replica count override (defaults to target count or `minReplicas`) |
| `--version` | `false` | Print binary version and exit |

## Kubernetes & KEDA Deployment

Hardened, non-root, read-only-filesystem manifests are included in `deploy/k8s/`:
- [deploy/k8s/deployment.yaml](deploy/k8s/deployment.yaml) — Distroless non-root Deployment, Service, and policy ConfigMap (`automountServiceAccountToken: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`, `seccompProfile: RuntimeDefault`).
- [deploy/k8s/keda-scaledobject.yaml](deploy/k8s/keda-scaledobject.yaml) — KEDA `ScaledObject` consuming `vllm_scaler_desired_replicas` from `/metrics`.

Exported Prometheus metrics on `GET /metrics`:
- `vllm_scaler_desired_replicas`
- `vllm_scaler_current_replicas`
- `vllm_scaler_saturation_ratio`
- `vllm_scaler_kv_cache_max`
- `vllm_scaler_queue_total`
- `vllm_scaler_ttft_p95_ms`
- `vllm_scaler_gpu_monthly_usd`
- `vllm_scaler_preemption_panic`
- `vllm_scaler_healthy_pods`

## Architecture & Security

- See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for C4 Level 1/2/3 diagrams, saturation formulas, and the scaling state machine.
- See [SECURITY.md](SECURITY.md) for SSRF/redirect defense, constant-time bearer auth, bounded body/timeout guarantees, and vulnerability disclosure.

## License

Apache License 2.0 — see [LICENSE](LICENSE).

---

### Maintained by [Clearspan Engineering](https://clearspanengineering.com)

Free to self-host under Apache License 2.0 with zero vendor lock-in. Need GPU inference autoscaling, vLLM/SGLang capacity engineering, or Kubernetes AI platform stewardship? Contact James Greene at [james.greene@clearspanengineering.com](mailto:james.greene@clearspanengineering.com).
