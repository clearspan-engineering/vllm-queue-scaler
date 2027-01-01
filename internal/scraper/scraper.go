package scraper

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultMaxBodyBytes caps Prometheus scrape responses to 4 MiB.
	DefaultMaxBodyBytes int64 = 4 << 20
	// DefaultTimeout is used if a non-positive timeout is supplied.
	DefaultTimeout = 5 * time.Second
)

var (
	// ErrRedirectBlocked is returned when a target attempts any HTTP 3xx redirect.
	ErrRedirectBlocked = errors.New("http redirects are disabled for SSRF protection")
	// ErrBodyTooLarge is returned when a scraped response exceeds the configured byte cap.
	ErrBodyTooLarge = errors.New("scrape response exceeds maximum allowed size")
	// ErrInvalidTarget is returned when a target URL is malformed or uses an unsupported scheme.
	ErrInvalidTarget = errors.New("invalid scrape target URL")
)

// HistogramBucket represents a cumulative Prometheus histogram bucket.
type HistogramBucket struct {
	UpperBound float64 `json:"upperBound"`
	Count      float64 `json:"count"`
}

// PodMetrics holds the inference telemetry extracted from a single vLLM or SGLang pod.
type PodMetrics struct {
	Target           string            `json:"target"`
	Backend          string            `json:"backend"`
	ScrapedAt        time.Time         `json:"scrapedAt"`
	KVCacheUsagePct  float64           `json:"kvCacheUsagePct"`
	RequestsWaiting  float64           `json:"requestsWaiting"`
	RequestsRunning  float64           `json:"requestsRunning"`
	PreemptionsTotal float64           `json:"preemptionsTotal"`
	TTFTP95Ms        float64           `json:"ttftP95Ms"`
	TTFTBuckets      []HistogramBucket `json:"ttftBuckets,omitempty"`
	Healthy          bool              `json:"healthy"`
	Error            string            `json:"error,omitempty"`
}

// Client scrapes Prometheus text exposition metrics from vLLM/SGLang endpoints.
type Client struct {
	httpClient   *http.Client
	maxBodyBytes int64
}

// NewClient constructs a hardened Prometheus metrics scraper client.
func NewClient(timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	transport := &http.Transport{
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       30 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: timeout,
	}
	return NewClientWithTransport(timeout, transport)
}

// NewClientWithTransport constructs a scraper client using the supplied RoundTripper
// while preserving SSRF redirect blocking, timeout enforcement, and the 4 MiB body cap.
func NewClientWithTransport(timeout time.Duration, transport http.RoundTripper) *Client {
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	return &Client{
		httpClient: &http.Client{
			Timeout:   timeout,
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return ErrRedirectBlocked
			},
		},
		maxBodyBytes: DefaultMaxBodyBytes,
	}
}

// ValidateTargetURL checks that a scrape target uses http or https with a non-empty host.
func ValidateTargetURL(rawURL string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidTarget, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("%w: scheme %q not allowed (must be http or https)", ErrInvalidTarget, u.Scheme)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("%w: missing host", ErrInvalidTarget)
	}
	return u, nil
}

// Scrape fetches and parses metrics from a single target endpoint.
func (c *Client) Scrape(ctx context.Context, targetURL string) PodMetrics {
	now := time.Now().UTC()
	out := PodMetrics{
		Target:    targetURL,
		Backend:   "unknown",
		ScrapedAt: now,
	}

	parsedURL, err := ValidateTargetURL(targetURL)
	if err != nil {
		out.Error = err.Error()
		return out
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, parsedURL.String(), nil)
	if err != nil {
		out.Error = fmt.Sprintf("build request: %v", err)
		return out
	}
	req.Header.Set("Accept", "text/plain; version=0.0.4, text/plain; charset=utf-8, */*;q=0.1")
	req.Header.Set("User-Agent", "vllm-queue-scaler/1.0")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		out.Error = err.Error()
		return out
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		out.Error = fmt.Sprintf("unexpected HTTP status %d", resp.StatusCode)
		return out
	}

	limit := c.maxBodyBytes
	if limit <= 0 {
		limit = DefaultMaxBodyBytes
	}
	limited := io.LimitReader(resp.Body, limit+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		out.Error = fmt.Sprintf("read response: %v", err)
		return out
	}
	if int64(len(data)) > limit {
		out.Error = fmt.Sprintf("%v (%d bytes limit)", ErrBodyTooLarge, limit)
		return out
	}

	parsed, err := ParseMetricsText(targetURL, strings.NewReader(string(data)))
	if err != nil {
		out.Error = err.Error()
		return out
	}
	parsed.ScrapedAt = now
	return parsed
}

// ScrapeAll concurrently scrapes all targets and returns results in target order.
func (c *Client) ScrapeAll(ctx context.Context, targets []string) []PodMetrics {
	results := make([]PodMetrics, len(targets))
	var wg sync.WaitGroup
	for i, target := range targets {
		wg.Add(1)
		go func(idx int, tgt string) {
			defer wg.Done()
			results[idx] = c.Scrape(ctx, tgt)
		}(i, target)
	}
	wg.Wait()
	return results
}

// ParseMetricsText parses Prometheus text exposition format into PodMetrics.
func ParseMetricsText(target string, r io.Reader) (PodMetrics, error) {
	pm := PodMetrics{
		Target:    target,
		Backend:   "unknown",
		ScrapedAt: time.Now().UTC(),
		Healthy:   true,
	}

	bucketCounts := make(map[float64]float64)
	sawVLLM := false
	sawSGLang := false
	sawAnyRelevant := false

	scanner := bufio.NewScanner(r)
	// Allow long label lines up to 512 KiB.
	scanner.Buffer(make([]byte, 64*1024), 512*1024)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		name, labels, val, ok := parseSampleLine(line)
		if !ok || math.IsNaN(val) || math.IsInf(val, 0) {
			continue
		}

		switch name {
		case "vllm:kv_cache_usage_perc", "vllm:gpu_cache_usage_perc":
			sawVLLM = true
			sawAnyRelevant = true
			if val > pm.KVCacheUsagePct {
				pm.KVCacheUsagePct = val
			}
		case "sglang:token_usage":
			sawSGLang = true
			sawAnyRelevant = true
			if val > pm.KVCacheUsagePct {
				pm.KVCacheUsagePct = val
			}
		case "vllm:num_requests_waiting":
			sawVLLM = true
			sawAnyRelevant = true
			pm.RequestsWaiting += val
		case "sglang:num_queue_reqs":
			sawSGLang = true
			sawAnyRelevant = true
			pm.RequestsWaiting += val
		case "vllm:num_requests_running":
			sawVLLM = true
			sawAnyRelevant = true
			pm.RequestsRunning += val
		case "sglang:num_running_reqs":
			sawSGLang = true
			sawAnyRelevant = true
			pm.RequestsRunning += val
		case "vllm:num_preemptions_total", "vllm:num_preemptions":
			sawVLLM = true
			sawAnyRelevant = true
			pm.PreemptionsTotal += val
		case "sglang:num_preemptions_total", "sglang:num_preemptions":
			sawSGLang = true
			sawAnyRelevant = true
			pm.PreemptionsTotal += val
		case "vllm:time_to_first_token_seconds_bucket":
			sawVLLM = true
			sawAnyRelevant = true
			if leRaw, exists := labels["le"]; exists {
				if bound, err := parseUpperBound(leRaw); err == nil {
					bucketCounts[bound] += val
				}
			}
		case "sglang:time_to_first_token_seconds_bucket":
			sawSGLang = true
			sawAnyRelevant = true
			if leRaw, exists := labels["le"]; exists {
				if bound, err := parseUpperBound(leRaw); err == nil {
					bucketCounts[bound] += val
				}
			}
		}
	}

	if err := scanner.Err(); err != nil {
		pm.Healthy = false
		pm.Error = fmt.Sprintf("scan metrics: %v", err)
		return pm, err
	}

	if sawVLLM {
		pm.Backend = "vllm"
	} else if sawSGLang {
		pm.Backend = "sglang"
	}

	if len(bucketCounts) > 0 {
		buckets := make([]HistogramBucket, 0, len(bucketCounts))
		for upper, count := range bucketCounts {
			buckets = append(buckets, HistogramBucket{UpperBound: upper, Count: count})
		}
		sort.Slice(buckets, func(i, j int) bool {
			return buckets[i].UpperBound < buckets[j].UpperBound
		})
		pm.TTFTBuckets = buckets
		p95Sec := ComputeHistogramQuantile(buckets, 0.95)
		pm.TTFTP95Ms = math.Round(p95Sec*10000) / 10 // 0.1ms precision
	}

	if !sawAnyRelevant {
		pm.Backend = "unknown"
	}

	return pm, nil
}

// ComputeHistogramQuantile computes a Prometheus-compatible quantile (0 < q <= 1)
// via linear interpolation over cumulative histogram buckets.
func ComputeHistogramQuantile(buckets []HistogramBucket, q float64) float64 {
	if len(buckets) == 0 || q < 0 || q > 1 {
		return 0
	}

	sorted := make([]HistogramBucket, len(buckets))
	copy(sorted, buckets)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].UpperBound < sorted[j].UpperBound
	})

	// Enforce monotonic cumulative counts (defensive against slight scrape skew).
	for i := 1; i < len(sorted); i++ {
		if sorted[i].Count < sorted[i-1].Count {
			sorted[i].Count = sorted[i-1].Count
		}
	}

	total := sorted[len(sorted)-1].Count
	if total <= 0 {
		return 0
	}

	rank := q * total
	for i, b := range sorted {
		if b.Count < rank {
			continue
		}
		if math.IsInf(b.UpperBound, 1) {
			if i == 0 {
				return 0
			}
			return sorted[i-1].UpperBound
		}
		lowerBound := 0.0
		lowerCount := 0.0
		if i > 0 {
			lowerBound = sorted[i-1].UpperBound
			lowerCount = sorted[i-1].Count
		}
		bucketSpan := b.Count - lowerCount
		if bucketSpan <= 0 {
			return b.UpperBound
		}
		fraction := (rank - lowerCount) / bucketSpan
		return lowerBound + (b.UpperBound-lowerBound)*fraction
	}

	// Fallback to highest finite upper bound.
	for i := len(sorted) - 1; i >= 0; i-- {
		if !math.IsInf(sorted[i].UpperBound, 1) {
			return sorted[i].UpperBound
		}
	}
	return 0
}

// ComputeHistogramQuantileDelta computes a windowed quantile between two cumulative
// bucket snapshots. If a counter reset is detected, it falls back to curr.
func ComputeHistogramQuantileDelta(prev, curr []HistogramBucket, q float64) float64 {
	if len(curr) == 0 {
		return 0
	}
	if len(prev) == 0 {
		return ComputeHistogramQuantile(curr, q)
	}

	prevMap := make(map[float64]float64, len(prev))
	for _, b := range prev {
		prevMap[b.UpperBound] = b.Count
	}

	delta := make([]HistogramBucket, 0, len(curr))
	reset := false
	for _, b := range curr {
		d := b.Count - prevMap[b.UpperBound]
		if d < 0 {
			reset = true
			break
		}
		delta = append(delta, HistogramBucket{UpperBound: b.UpperBound, Count: d})
	}
	if reset {
		return ComputeHistogramQuantile(curr, q)
	}
	return ComputeHistogramQuantile(delta, q)
}

func parseUpperBound(s string) (float64, error) {
	if s == "+Inf" || s == "Inf" {
		return math.Inf(1), nil
	}
	return strconv.ParseFloat(s, 64)
}

// parseSampleLine parses one Prometheus exposition sample line:
// metric_name{k="v",...} value [timestamp]
// or: metric_name value [timestamp]
func parseSampleLine(line string) (string, map[string]string, float64, bool) {
	var name string
	var labels map[string]string
	var rest string

	braceStart := strings.IndexByte(line, '{')
	spaceIdx := strings.IndexAny(line, " \t")

	if braceStart != -1 && (spaceIdx == -1 || braceStart < spaceIdx) {
		name = strings.TrimSpace(line[:braceStart])
		braceEnd, parsedLabels, ok := parseLabels(line[braceStart+1:])
		if !ok {
			return "", nil, 0, false
		}
		labels = parsedLabels
		rest = strings.TrimSpace(line[braceStart+1+braceEnd+1:])
	} else {
		if spaceIdx == -1 {
			return "", nil, 0, false
		}
		name = strings.TrimSpace(line[:spaceIdx])
		rest = strings.TrimSpace(line[spaceIdx+1:])
	}

	if name == "" || rest == "" {
		return "", nil, 0, false
	}

	// Extract the sample value token (ignore optional trailing timestamp).
	fields := strings.Fields(rest)
	if len(fields) == 0 {
		return "", nil, 0, false
	}
	val, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return "", nil, 0, false
	}
	return name, labels, val, true
}

// parseLabels parses inside `{...}` handling escaped characters in quoted values.
// Returns the index of the closing '}' relative to s.
func parseLabels(s string) (int, map[string]string, bool) {
	labels := make(map[string]string)
	i := 0
	n := len(s)

	for i < n {
		// Skip whitespace and commas.
		for i < n && (s[i] == ' ' || s[i] == '\t' || s[i] == ',') {
			i++
		}
		if i < n && s[i] == '}' {
			return i, labels, true
		}

		// Parse key.
		keyStart := i
		for i < n && s[i] != '=' && s[i] != '}' {
			i++
		}
		if i >= n || s[i] != '=' {
			return 0, nil, false
		}
		key := strings.TrimSpace(s[keyStart:i])
		i++ // skip '='

		// Skip optional whitespace before opening quote.
		for i < n && (s[i] == ' ' || s[i] == '\t') {
			i++
		}
		if i >= n || s[i] != '"' {
			return 0, nil, false
		}
		i++ // skip opening '"'

		var valBuilder strings.Builder
		closed := false
		for i < n {
			ch := s[i]
			if ch == '\\' && i+1 < n {
				next := s[i+1]
				switch next {
				case '"':
					valBuilder.WriteByte('"')
				case '\\':
					valBuilder.WriteByte('\\')
				case 'n':
					valBuilder.WriteByte('\n')
				default:
					valBuilder.WriteByte(next)
				}
				i += 2
				continue
			}
			if ch == '"' {
				closed = true
				i++
				break
			}
			valBuilder.WriteByte(ch)
			i++
		}
		if !closed {
			return 0, nil, false
		}
		if key != "" {
			labels[key] = valBuilder.String()
		}
	}

	return 0, nil, false
}
