# Security Policy

## Supported Versions
Only the latest release on `main` receives security updates.

## Reporting a Vulnerability
Please report security issues privately to **james.greene@clearspanengineering.com** with reproduction details. Do not open public GitHub issues for suspected vulnerabilities.

## Security Design Notes
- **Zero Third-Party Dependencies:** Built exclusively with the Go 1.24 standard library to minimize supply-chain surface area.
- **SSRF & Redirect Defense:** The Prometheus `/metrics` scraper restricts target URLs to `http` and `https` schemes, disables all HTTP `3xx` redirects (`CheckRedirect` always rejects), enforces strict per-request timeouts, and caps scraped response bodies at `4 MiB`.
- **Constant-Time API Authentication:** When `SCALER_AUTH_TOKEN` is configured, `/api/v1/decision` and `/api/v1/keda/scale` require a matching `Authorization: Bearer <token>` header validated via `crypto/subtle.ConstantTimeCompare`. Tokens are never logged or serialized into API or report outputs.
- **Read-Only Control Plane:** `vllm-queue-scaler` is a read-only telemetry observer and scaling recommender. It never mutates Kubernetes workloads directly and requires no Kubernetes API write RBAC; KEDA or an HPA consumes its exported metrics.
- **Bounded HTTP Server & File Permissions:** The HTTP adapter configures explicit `ReadHeaderTimeout`, `ReadTimeout`, `WriteTimeout`, `IdleTimeout`, and request body limits. CLI `--output` files are written with `0600` permissions.
- **Hardened Container & Kubernetes Manifests:** Ships with a multi-stage static binary on `gcr.io/distroless/static-debian12:nonroot` (`USER nonroot:nonroot`), `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, and `seccompProfile: RuntimeDefault`.
