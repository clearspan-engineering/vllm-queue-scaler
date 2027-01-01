package server

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/clearspan-engineering/vllm-queue-scaler/internal/policy"
	"github.com/clearspan-engineering/vllm-queue-scaler/internal/scraper"
)

const (
	maxKEDARequestBodyBytes int64 = 64 << 10 // 64 KiB
)

// Options configures the HTTP metrics adapter and KEDA scaler server.
type Options struct {
	ListenAddr      string
	Targets         []string
	CurrentReplicas int
	PollInterval    time.Duration
	AuthToken       string
}

// KEDAScaleResponse matches KEDA external/HTTP scaler JSON conventions.
type KEDAScaleResponse struct {
	MetricName      string  `json:"metricName"`
	Value           int     `json:"value"`
	IsActive        bool    `json:"isActive"`
	LimitingSignal  string  `json:"limitingSignal"`
	SaturationScore float64 `json:"saturationScore"`
}

// Server exposes Prometheus /metrics, /api/v1/decision, /api/v1/keda/scale, and health probes.
type Server struct {
	scraper         *scraper.Client
	engine          *policy.Engine
	targets         []string
	currentReplicas int
	pollInterval    time.Duration
	authTokenHash   [32]byte
	authEnabled     bool

	mu          sync.RWMutex
	hasDecision bool
	latest      policy.Decision
}

// New constructs a Server with the given scraper client, policy engine, and options.
func New(sc *scraper.Client, eng *policy.Engine, opts Options) *Server {
	targets := make([]string, len(opts.Targets))
	copy(targets, opts.Targets)

	pollInterval := opts.PollInterval
	if pollInterval <= 0 {
		pollInterval = 10 * time.Second
	}

	cur := opts.CurrentReplicas
	if cur <= 0 {
		if len(targets) > 0 {
			cur = len(targets)
		} else {
			cur = eng.Config().MinReplicas
		}
	}

	s := &Server{
		scraper:         sc,
		engine:          eng,
		targets:         targets,
		currentReplicas: cur,
		pollInterval:    pollInterval,
	}
	if opts.AuthToken != "" {
		s.authEnabled = true
		s.authTokenHash = sha256.Sum256([]byte(opts.AuthToken))
	}
	return s
}

// PollOnce scrapes all targets and updates the cached scaling Decision.
func (s *Server) PollOnce(ctx context.Context) policy.Decision {
	pods := s.scraper.ScrapeAll(ctx, s.targets)
	s.mu.RLock()
	cur := s.currentReplicas
	s.mu.RUnlock()

	decision := s.engine.Evaluate(time.Now().UTC(), cur, pods)

	s.mu.Lock()
	s.latest = decision
	s.hasDecision = true
	s.mu.Unlock()
	return decision
}

// SetDecision injects a pre-computed Decision (useful for testing or offline inspection).
func (s *Server) SetDecision(d policy.Decision) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.latest = d
	s.hasDecision = true
}

// LatestDecision returns the most recently computed Decision and whether one exists.
func (s *Server) LatestDecision() (policy.Decision, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.latest, s.hasDecision
}

// StartPoller periodically scrapes targets until ctx is canceled.
func (s *Server) StartPoller(ctx context.Context) {
	// Immediate initial scrape so /readyz becomes healthy quickly.
	s.PollOnce(ctx)

	ticker := time.NewTicker(s.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.PollOnce(ctx)
		}
	}
}

// Handler returns the HTTP router with all endpoints registered.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/readyz", s.handleReadyz)
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/api/v1/decision", s.handleDecision)
	mux.HandleFunc("/api/v1/keda/scale", s.handleKEDAScale)
	return withSecurityHeaders(mux)
}

// NewHTTPServer builds a hardened *http.Server with explicit read/write/header timeouts.
func (s *Server) NewHTTPServer(addr string) *http.Server {
	if strings.TrimSpace(addr) == "" {
		addr = ":8080"
	}
	return &http.Server{
		Addr:              addr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
}

func withSecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

func (s *Server) authorize(r *http.Request) bool {
	if !s.authEnabled {
		return true
	}
	authHeader := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if !strings.HasPrefix(authHeader, prefix) {
		return false
	}
	provided := strings.TrimPrefix(authHeader, prefix)
	providedHash := sha256.Sum256([]byte(provided))
	return subtle.ConstantTimeCompare(providedHash[:], s.authTokenHash[:]) == 1
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	d, ok := s.LatestDecision()
	if !ok {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":        "ready",
		"pool":          d.PoolName,
		"lastEvaluated": d.Timestamp.Format(time.RFC3339),
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	d, ok := s.LatestDecision()
	if !ok {
		d = s.PollOnce(r.Context())
	}

	poolLabel := escapePromLabel(d.PoolName)
	panicVal := 0
	if d.PreemptionPanic {
		panicVal = 1
	}

	var b strings.Builder
	b.WriteString("# HELP vllm_scaler_desired_replicas Recommended replica count computed by vllm-queue-scaler.\n")
	b.WriteString("# TYPE vllm_scaler_desired_replicas gauge\n")
	fmt.Fprintf(&b, "vllm_scaler_desired_replicas{pool=\"%s\"} %d\n", poolLabel, d.DesiredReplicas)

	b.WriteString("# HELP vllm_scaler_current_replicas Observed replica count of the inference pool.\n")
	b.WriteString("# TYPE vllm_scaler_current_replicas gauge\n")
	fmt.Fprintf(&b, "vllm_scaler_current_replicas{pool=\"%s\"} %d\n", poolLabel, d.CurrentReplicas)

	b.WriteString("# HELP vllm_scaler_saturation_ratio Composite saturation ratio (1.0 equals configured target threshold).\n")
	b.WriteString("# TYPE vllm_scaler_saturation_ratio gauge\n")
	fmt.Fprintf(&b, "vllm_scaler_saturation_ratio{pool=\"%s\"} %.4f\n", poolLabel, d.SaturationRatio)

	b.WriteString("# HELP vllm_scaler_kv_cache_max Maximum KV-cache utilization fraction (0-1) across healthy pods.\n")
	b.WriteString("# TYPE vllm_scaler_kv_cache_max gauge\n")
	fmt.Fprintf(&b, "vllm_scaler_kv_cache_max{pool=\"%s\"} %.4f\n", poolLabel, d.Aggregate.MaxKVCachePct)

	b.WriteString("# HELP vllm_scaler_queue_total Total waiting inference requests across the pool.\n")
	b.WriteString("# TYPE vllm_scaler_queue_total gauge\n")
	fmt.Fprintf(&b, "vllm_scaler_queue_total{pool=\"%s\"} %.0f\n", poolLabel, d.Aggregate.TotalWaitingQueue)

	b.WriteString("# HELP vllm_scaler_ttft_p95_ms Worst-pod P95 time-to-first-token latency in milliseconds.\n")
	b.WriteString("# TYPE vllm_scaler_ttft_p95_ms gauge\n")
	fmt.Fprintf(&b, "vllm_scaler_ttft_p95_ms{pool=\"%s\"} %.1f\n", poolLabel, d.Aggregate.MaxTTFTP95Ms)

	b.WriteString("# HELP vllm_scaler_gpu_monthly_usd Projected monthly GPU spend in USD at desired replica count.\n")
	b.WriteString("# TYPE vllm_scaler_gpu_monthly_usd gauge\n")
	fmt.Fprintf(&b, "vllm_scaler_gpu_monthly_usd{pool=\"%s\"} %.2f\n", poolLabel, d.Cost.DesiredMonthlyUSD)

	b.WriteString("# HELP vllm_scaler_preemption_panic Indicates whether KV-cache preemption panic mode is active (1) or inactive (0).\n")
	b.WriteString("# TYPE vllm_scaler_preemption_panic gauge\n")
	fmt.Fprintf(&b, "vllm_scaler_preemption_panic{pool=\"%s\"} %d\n", poolLabel, panicVal)

	b.WriteString("# HELP vllm_scaler_healthy_pods Number of inference pods scraped successfully.\n")
	b.WriteString("# TYPE vllm_scaler_healthy_pods gauge\n")
	fmt.Fprintf(&b, "vllm_scaler_healthy_pods{pool=\"%s\"} %d\n", poolLabel, d.Aggregate.HealthyPods)

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, b.String())
}

func (s *Server) handleDecision(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if !s.authorize(r) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="vllm-queue-scaler"`)
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	d, ok := s.LatestDecision()
	if !ok {
		d = s.PollOnce(r.Context())
	}
	writeJSON(w, http.StatusOK, d)
}

func (s *Server) handleKEDAScale(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed; use POST")
		return
	}
	if !s.authorize(r) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="vllm-queue-scaler"`)
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	// Drain bounded optional request body so persistent HTTP connections remain healthy.
	limited := io.LimitReader(r.Body, maxKEDARequestBodyBytes+1)
	body, err := io.ReadAll(limited)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "failed to read request body")
		return
	}
	if int64(len(body)) > maxKEDARequestBodyBytes {
		writeJSONError(w, http.StatusRequestEntityTooLarge, "request body exceeds 64 KiB limit")
		return
	}

	d, ok := s.LatestDecision()
	if !ok {
		d = s.PollOnce(r.Context())
	}

	resp := KEDAScaleResponse{
		MetricName:      "vllm_desired_replicas",
		Value:           d.DesiredReplicas,
		IsActive:        d.DesiredReplicas > 0,
		LimitingSignal:  d.LimitingSignal,
		SaturationScore: d.SaturationScore,
	}
	writeJSON(w, http.StatusOK, resp)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func escapePromLabel(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, `"`, `\"`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	return v
}
