package scraper

import (
	"context"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func makeResponse(status int, body string, headers map[string]string) *http.Response {
	h := make(http.Header)
	for k, v := range headers {
		h.Set(k, v)
	}
	return &http.Response{
		StatusCode: status,
		Header:     h,
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func TestParseMetricsText_VLLM(t *testing.T) {
	sample := `
# HELP vllm:kv_cache_usage_perc KV-cache usage. 1 means 100 percent usage.
# TYPE vllm:kv_cache_usage_perc gauge
vllm:kv_cache_usage_perc{engine="0",model_name="meta-llama/Llama-3.1-8B, \"chat\""} 0.81 1700000000000
vllm:num_requests_waiting{engine="0",model_name="meta-llama/Llama-3.1-8B"} 11
vllm:num_requests_running{engine="0",model_name="meta-llama/Llama-3.1-8B"} 24
vllm:num_preemptions_total{engine="0"} 3
# TYPE vllm:time_to_first_token_seconds histogram
vllm:time_to_first_token_seconds_bucket{model_name="llama",le="0.1"} 20
vllm:time_to_first_token_seconds_bucket{model_name="llama",le="0.5"} 70
vllm:time_to_first_token_seconds_bucket{model_name="llama",le="1.0"} 90
vllm:time_to_first_token_seconds_bucket{model_name="llama",le="2.0"} 100
vllm:time_to_first_token_seconds_bucket{model_name="llama",le="+Inf"} 100
`

	pm, err := ParseMetricsText("http://vllm-0:8000/metrics", strings.NewReader(sample))
	if err != nil {
		t.Fatalf("ParseMetricsText failed: %v", err)
	}
	if !pm.Healthy {
		t.Fatalf("expected healthy pod")
	}
	if pm.Backend != "vllm" {
		t.Fatalf("expected backend vllm, got %q", pm.Backend)
	}
	if math.Abs(pm.KVCacheUsagePct-0.81) > 1e-9 {
		t.Fatalf("expected KVCacheUsagePct=0.81, got %v", pm.KVCacheUsagePct)
	}
	if pm.RequestsWaiting != 11 {
		t.Fatalf("expected RequestsWaiting=11, got %v", pm.RequestsWaiting)
	}
	if pm.RequestsRunning != 24 {
		t.Fatalf("expected RequestsRunning=24, got %v", pm.RequestsRunning)
	}
	if pm.PreemptionsTotal != 3 {
		t.Fatalf("expected PreemptionsTotal=3, got %v", pm.PreemptionsTotal)
	}
	// Rank = 0.95 * 100 = 95. Bucket [1.0, 2.0] has counts 90 -> 100, so 1.0 + 0.5*(2.0-1.0) = 1.5s = 1500ms.
	if math.Abs(pm.TTFTP95Ms-1500.0) > 0.2 {
		t.Fatalf("expected TTFTP95Ms=1500, got %v", pm.TTFTP95Ms)
	}
}

func TestParseMetricsText_LegacyVLLMAndSGLang(t *testing.T) {
	legacy := `
vllm:gpu_cache_usage_perc{model="qwen"} 0.64
vllm:num_preemptions{model="qwen"} 2
vllm:num_requests_waiting 5
`
	pm, err := ParseMetricsText("http://legacy:8000/metrics", strings.NewReader(legacy))
	if err != nil {
		t.Fatalf("legacy parse failed: %v", err)
	}
	if pm.Backend != "vllm" || math.Abs(pm.KVCacheUsagePct-0.64) > 1e-9 || pm.PreemptionsTotal != 2 || pm.RequestsWaiting != 5 {
		t.Fatalf("unexpected legacy metrics: %+v", pm)
	}

	sglang := `
# TYPE sglang:token_usage gauge
sglang:token_usage{model_name="deepseek-r1"} 0.78
sglang:num_queue_reqs{model_name="deepseek-r1"} 9
sglang:num_running_reqs{model_name="deepseek-r1"} 18
`
	sg, err := ParseMetricsText("http://sglang-0:30000/metrics", strings.NewReader(sglang))
	if err != nil {
		t.Fatalf("sglang parse failed: %v", err)
	}
	if sg.Backend != "sglang" {
		t.Fatalf("expected backend sglang, got %q", sg.Backend)
	}
	if math.Abs(sg.KVCacheUsagePct-0.78) > 1e-9 || sg.RequestsWaiting != 9 || sg.RequestsRunning != 18 {
		t.Fatalf("unexpected sglang metrics: %+v", sg)
	}
}

func TestComputeHistogramQuantile_EdgeCases(t *testing.T) {
	// Empty buckets
	if got := ComputeHistogramQuantile(nil, 0.95); got != 0 {
		t.Fatalf("expected 0 for empty buckets, got %v", got)
	}

	// All observations in +Inf overflow bucket -> return last finite upper bound
	overflow := []HistogramBucket{
		{UpperBound: 0.5, Count: 10},
		{UpperBound: 1.0, Count: 50},
		{UpperBound: math.Inf(1), Count: 100},
	}
	if got := ComputeHistogramQuantile(overflow, 0.95); math.Abs(got-1.0) > 1e-9 {
		t.Fatalf("expected 1.0 for +Inf bucket, got %v", got)
	}

	// Delta quantile with counter reset falls back to curr
	prev := []HistogramBucket{
		{UpperBound: 0.5, Count: 80},
		{UpperBound: 1.0, Count: 100},
		{UpperBound: math.Inf(1), Count: 100},
	}
	currReset := []HistogramBucket{
		{UpperBound: 0.5, Count: 10},
		{UpperBound: 1.0, Count: 20},
		{UpperBound: math.Inf(1), Count: 20},
	}
	got := ComputeHistogramQuantileDelta(prev, currReset, 0.95)
	// Rank = 19 in [0.5, 1.0] (10..20) => 0.5 + 0.9*0.5 = 0.95
	if math.Abs(got-0.95) > 1e-9 {
		t.Fatalf("expected 0.95 after reset fallback, got %v", got)
	}
}

func TestClientScrape_SSRFRedirectBlocked(t *testing.T) {
	rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "redirect.local:8000" {
			return makeResponse(http.StatusFound, "", map[string]string{
				"Location": "http://169.254.169.254/latest/meta-data/",
			}), nil
		}
		return makeResponse(http.StatusOK, "vllm:kv_cache_usage_perc 0.5\n", nil), nil
	})

	client := NewClientWithTransport(2*time.Second, rt)
	pm := client.Scrape(context.Background(), "http://redirect.local:8000/metrics")
	if pm.Healthy {
		t.Fatalf("expected redirect to fail scrape")
	}
	if !strings.Contains(pm.Error, "redirects are disabled") {
		t.Fatalf("expected redirect error, got %q", pm.Error)
	}
}

func TestClientScrape_BoundedBodyAndInvalidScheme(t *testing.T) {
	rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return makeResponse(http.StatusOK, strings.Repeat("# comment line\n", 200), nil), nil
	})
	client := NewClientWithTransport(2*time.Second, rt)
	client.maxBodyBytes = 1024 // tight bound for test

	pm := client.Scrape(context.Background(), "http://huge.local:8000/metrics")
	if pm.Healthy || !strings.Contains(pm.Error, "exceeds maximum allowed size") {
		t.Fatalf("expected body size cap error, got %+v", pm)
	}

	badScheme := client.Scrape(context.Background(), "file:///etc/passwd")
	if badScheme.Healthy || !strings.Contains(badScheme.Error, "not allowed") {
		t.Fatalf("expected scheme rejection, got %+v", badScheme)
	}
}

func TestClientScrapeAll_ConcurrentPreservesOrder(t *testing.T) {
	rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Host {
		case "vllm-0:8000":
			return makeResponse(http.StatusOK, "vllm:kv_cache_usage_perc 0.42\nvllm:num_requests_waiting 2\n", nil), nil
		case "sglang-0:30000":
			return makeResponse(http.StatusOK, "sglang:token_usage 0.88\nsglang:num_queue_reqs 14\n", nil), nil
		default:
			return makeResponse(http.StatusNotFound, "not found", nil), nil
		}
	})

	client := NewClientWithTransport(2*time.Second, rt)
	res := client.ScrapeAll(context.Background(), []string{
		"http://vllm-0:8000/metrics",
		"http://sglang-0:30000/metrics",
	})
	if len(res) != 2 {
		t.Fatalf("expected 2 results, got %d", len(res))
	}
	if !res[0].Healthy || res[0].Backend != "vllm" || res[0].RequestsWaiting != 2 {
		t.Fatalf("unexpected pod 0: %+v", res[0])
	}
	if !res[1].Healthy || res[1].Backend != "sglang" || res[1].RequestsWaiting != 14 {
		t.Fatalf("unexpected pod 1: %+v", res[1])
	}
}
