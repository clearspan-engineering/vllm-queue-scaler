package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/clearspan-engineering/vllm-queue-scaler/internal/scraper"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestCLI_ValidateConfigAndDemoOutputPermissions(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "policy.json")
	cfgContent := `{"poolName":"ci-test","gpuProfile":"L4","minReplicas":1,"maxReplicas":6}`
	if err := os.WriteFile(cfgPath, []byte(cfgContent), 0o600); err != nil {
		t.Fatal(err)
	}

	var out, errBuf bytes.Buffer
	code := run([]string{"--validate-config", "--config", cfgPath}, &out, &errBuf)
	if code != 0 || !strings.Contains(out.String(), "config valid") {
		t.Fatalf("expected valid config exit 0, got code=%d out=%q err=%q", code, out.String(), errBuf.String())
	}

	// Unknown field fails validation
	badCfgPath := filepath.Join(tmpDir, "bad.json")
	_ = os.WriteFile(badCfgPath, []byte(`{"poolName":"ci","bogus":true}`), 0o600)
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"--validate-config", "--config", badCfgPath}, &out, &errBuf); code != 1 {
		t.Fatalf("expected exit 1 on invalid config, got %d", code)
	}

	// --demo with --output writes 0600 file
	outFile := filepath.Join(tmpDir, "demo.json")
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"--demo", "--format", "json", "--output", outFile}, &out, &errBuf); code != 0 {
		t.Fatalf("expected exit 0 on --demo, got %d err=%q", code, errBuf.String())
	}
	fi, err := os.Stat(outFile)
	if err != nil {
		t.Fatalf("stat output file: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 permissions, got %o", fi.Mode().Perm())
	}
	raw, _ := os.ReadFile(outFile)
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("expected valid JSON output: %v", err)
	}
}

func TestCLI_OnceLiveScrape(t *testing.T) {
	orig := newScraperClient
	t.Cleanup(func() { newScraperClient = orig })

	newScraperClient = func(timeout time.Duration) *scraper.Client {
		return scraper.NewClientWithTransport(timeout, roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader("vllm:kv_cache_usage_perc 0.88\nvllm:num_requests_waiting 9\nvllm:num_requests_running 16\n")),
			}, nil
		}))
	}

	var out, errBuf bytes.Buffer
	code := run([]string{"--once", "--targets", "http://vllm-0:8000/metrics", "--format", "json"}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("expected exit 0 on --once, got %d err=%q", code, errBuf.String())
	}
	if !strings.Contains(out.String(), `"action": "scale_up"`) {
		t.Fatalf("expected scale_up in --once JSON output, got:\n%s", out.String())
	}
}
