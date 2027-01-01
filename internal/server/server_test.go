package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/clearspan-engineering/vllm-queue-scaler/internal/policy"
	"github.com/clearspan-engineering/vllm-queue-scaler/internal/scraper"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestServer_EndpointsAndPrometheusMetrics(t *testing.T) {
	mockMetrics := `
vllm:kv_cache_usage_perc{model_name="llama"} 0.86
vllm:num_requests_waiting{model_name="llama"} 12
vllm:num_requests_running{model_name="llama"} 24
vllm:num_preemptions_total{model_name="llama"} 0
vllm:time_to_first_token_seconds_bucket{le="0.5"} 50
vllm:time_to_first_token_seconds_bucket{le="1.0"} 95
vllm:time_to_first_token_seconds_bucket{le="+Inf"} 100
`
	rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(mockMetrics)),
		}, nil
	})

	cfg := policy.DefaultConfig()
	cfg.PoolName = "vllm-test-pool"
	eng := policy.NewEngine(cfg)
	sc := scraper.NewClientWithTransport(2*time.Second, rt)
	srv := New(sc, eng, Options{
		Targets:         []string{"http://vllm-0:8000/metrics"},
		CurrentReplicas: 2,
		PollInterval:    5 * time.Second,
	})

	handler := srv.Handler()

	// /healthz always 200
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", rec.Code)
	}

	// /readyz returns 503 before first scrape
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on /readyz before poll, got %d", rec.Code)
	}

	// Poll once -> /readyz becomes 200
	srv.PollOnce(context.Background())
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /readyz after poll, got %d", rec.Code)
	}

	// /metrics exports all required gauges
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /metrics, got %d", rec.Code)
	}
	body := rec.Body.String()
	for _, metric := range []string{
		"vllm_scaler_desired_replicas",
		"vllm_scaler_saturation_ratio",
		"vllm_scaler_kv_cache_max",
		"vllm_scaler_queue_total",
		"vllm_scaler_ttft_p95_ms",
		"vllm_scaler_gpu_monthly_usd",
	} {
		if !strings.Contains(body, metric) {
			t.Fatalf("expected metric %q in /metrics output:\n%s", metric, body)
		}
	}

	// POST /api/v1/keda/scale returns KEDA JSON
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/keda/scale", strings.NewReader(`{}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /api/v1/keda/scale, got %d", rec.Code)
	}
	var kedaResp KEDAScaleResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &kedaResp); err != nil {
		t.Fatalf("failed to decode KEDA response: %v", err)
	}
	if kedaResp.MetricName != "vllm_desired_replicas" || kedaResp.Value <= 2 || !kedaResp.IsActive {
		t.Fatalf("unexpected KEDA response: %+v", kedaResp)
	}

	// GET on /api/v1/keda/scale rejected with 405
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/keda/scale", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 on GET /api/v1/keda/scale, got %d", rec.Code)
	}
}

func TestServer_ConstantTimeAuthAndConcurrency(t *testing.T) {
	cfg := policy.DefaultConfig()
	eng := policy.NewEngine(cfg)
	sc := scraper.NewClient(2 * time.Second)
	srv := New(sc, eng, Options{
		AuthToken:       "super-secret-scaler-token",
		CurrentReplicas: 2,
	})
	srv.SetDecision(policy.Decision{
		Timestamp:       time.Now().UTC(),
		PoolName:        cfg.PoolName,
		CurrentReplicas: 2,
		DesiredReplicas: 4,
		LimitingSignal:  policy.SignalKVCache,
		SaturationScore: 118.0,
	})

	h := srv.Handler()

	// Missing auth -> 401
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/decision", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec.Code)
	}

	// Wrong token -> 401
	req := httptest.NewRequest(http.MethodGet, "/api/v1/decision", nil)
	req.Header.Set("Authorization", "Bearer wrong-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong token, got %d", rec.Code)
	}

	// Correct token -> 200 (also verify concurrent requests under -race)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := httptest.NewRequest(http.MethodGet, "/api/v1/decision", nil)
			r.Header.Set("Authorization", "Bearer super-secret-scaler-token")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != http.StatusOK {
				t.Errorf("expected 200 with valid token, got %d", w.Code)
			}
		}()
	}
	wg.Wait()
}
