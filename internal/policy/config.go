package policy

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

// GPUProfileSpec describes hourly cost defaults for supported GPU SKUs.
type GPUProfileSpec struct {
	Name      string
	HourlyUSD float64
}

var defaultGPUProfiles = map[string]GPUProfileSpec{
	"L4":        {Name: "L4", HourlyUSD: 0.75},
	"L40S":      {Name: "L40S", HourlyUSD: 1.45},
	"A100":      {Name: "A100", HourlyUSD: 3.20},
	"A100-80GB": {Name: "A100-80GB", HourlyUSD: 3.60},
	"H100":      {Name: "H100", HourlyUSD: 4.50},
	"H100-80GB": {Name: "H100-80GB", HourlyUSD: 4.50},
	"CUSTOM":    {Name: "CUSTOM", HourlyUSD: 0},
}

// Config defines strict scaling policy thresholds, cooldowns, and GPU cost parameters.
type Config struct {
	PoolName                 string   `json:"poolName"`
	GPUProfile               string   `json:"gpuProfile"`
	GPUsPerReplica           int      `json:"gpusPerReplica"`
	GPUHourlyUSD             float64  `json:"gpuHourlyUSD"`
	TargetKVCachePct         float64  `json:"targetKVCachePct"`
	TargetQueuePerReplica    float64  `json:"targetQueuePerReplica"`
	TargetTTFTP95Ms          float64  `json:"targetTTFTP95Ms"`
	MinReplicas              int      `json:"minReplicas"`
	MaxReplicas              int      `json:"maxReplicas"`
	ScaleUpCooldownSeconds   int      `json:"scaleUpCooldownSeconds"`
	ScaleDownCooldownSeconds int      `json:"scaleDownCooldownSeconds"`
	ColdStartHeadroomSeconds int      `json:"coldStartHeadroomSeconds"`
	ScaleToZeroIdleMinutes   int      `json:"scaleToZeroIdleMinutes"`
	PreemptionBurstFactor    float64  `json:"preemptionBurstFactor"`
	MaxScaleUpStep           int      `json:"maxScaleUpStep"`
	MaxScaleDownStep         int      `json:"maxScaleDownStep"`
	Targets                  []string `json:"targets,omitempty"`
}

// DefaultConfig returns production-ready defaults tuned for vLLM/SGLang inference pools.
func DefaultConfig() Config {
	return Config{
		PoolName:                 "vllm-default-pool",
		GPUProfile:               "L4",
		GPUsPerReplica:           1,
		GPUHourlyUSD:             0.75,
		TargetKVCachePct:         0.75,
		TargetQueuePerReplica:    4,
		TargetTTFTP95Ms:          800,
		MinReplicas:              1,
		MaxReplicas:              10,
		ScaleUpCooldownSeconds:   30,
		ScaleDownCooldownSeconds: 300,
		ColdStartHeadroomSeconds: 90,
		ScaleToZeroIdleMinutes:   15,
		PreemptionBurstFactor:    1.5,
		MaxScaleUpStep:           4,
		MaxScaleDownStep:         1,
	}
}

// LoadConfig reads and strictly validates a JSON policy file from disk.
func LoadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config %q: %w", path, err)
	}
	return ParseConfig(bytes.NewReader(data))
}

// ParseConfig decodes JSON with DisallowUnknownFields, applies defaults, and validates bounds.
func ParseConfig(r io.Reader) (Config, error) {
	cfg := DefaultConfig()
	// Reset GPUHourlyUSD before unmarshal so we can detect whether caller explicitly supplied it.
	cfg.GPUHourlyUSD = 0

	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("decode config JSON: %w", err)
	}
	// Reject trailing garbage after the root JSON object.
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return Config{}, errors.New("decode config JSON: unexpected trailing data after JSON object")
	}

	cfg.GPUProfile = strings.ToUpper(strings.TrimSpace(cfg.GPUProfile))
	if cfg.GPUProfile == "" {
		cfg.GPUProfile = "L4"
	}
	if cfg.GPUHourlyUSD == 0 {
		if spec, ok := defaultGPUProfiles[cfg.GPUProfile]; ok {
			cfg.GPUHourlyUSD = spec.HourlyUSD
		}
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks all policy invariants and returns an error describing any violation.
func (c Config) Validate() error {
	if strings.TrimSpace(c.PoolName) == "" {
		return errors.New("poolName must not be empty")
	}
	profileKey := strings.ToUpper(strings.TrimSpace(c.GPUProfile))
	if _, ok := defaultGPUProfiles[profileKey]; !ok {
		return fmt.Errorf("unsupported gpuProfile %q (supported: L4, L40S, A100, A100-80GB, H100, H100-80GB, CUSTOM)", c.GPUProfile)
	}
	if c.GPUsPerReplica < 1 {
		return fmt.Errorf("gpusPerReplica must be >= 1, got %d", c.GPUsPerReplica)
	}
	if c.GPUHourlyUSD <= 0 {
		return fmt.Errorf("gpuHourlyUSD must be > 0 (required for CUSTOM profile), got %v", c.GPUHourlyUSD)
	}
	if c.TargetKVCachePct <= 0 || c.TargetKVCachePct > 1.0 {
		return fmt.Errorf("targetKVCachePct must be in (0, 1.0], got %v", c.TargetKVCachePct)
	}
	if c.TargetQueuePerReplica <= 0 {
		return fmt.Errorf("targetQueuePerReplica must be > 0, got %v", c.TargetQueuePerReplica)
	}
	if c.TargetTTFTP95Ms <= 0 {
		return fmt.Errorf("targetTTFTP95Ms must be > 0, got %v", c.TargetTTFTP95Ms)
	}
	if c.MinReplicas < 0 {
		return fmt.Errorf("minReplicas must be >= 0, got %d", c.MinReplicas)
	}
	if c.MaxReplicas < 1 {
		return fmt.Errorf("maxReplicas must be >= 1, got %d", c.MaxReplicas)
	}
	if c.MinReplicas > c.MaxReplicas {
		return fmt.Errorf("minReplicas (%d) cannot exceed maxReplicas (%d)", c.MinReplicas, c.MaxReplicas)
	}
	if c.ScaleUpCooldownSeconds < 0 {
		return fmt.Errorf("scaleUpCooldownSeconds must be >= 0, got %d", c.ScaleUpCooldownSeconds)
	}
	if c.ScaleDownCooldownSeconds < 0 {
		return fmt.Errorf("scaleDownCooldownSeconds must be >= 0, got %d", c.ScaleDownCooldownSeconds)
	}
	if c.ColdStartHeadroomSeconds < 0 {
		return fmt.Errorf("coldStartHeadroomSeconds must be >= 0, got %d", c.ColdStartHeadroomSeconds)
	}
	if c.ScaleToZeroIdleMinutes < 0 {
		return fmt.Errorf("scaleToZeroIdleMinutes must be >= 0, got %d", c.ScaleToZeroIdleMinutes)
	}
	if c.PreemptionBurstFactor < 1.0 {
		return fmt.Errorf("preemptionBurstFactor must be >= 1.0, got %v", c.PreemptionBurstFactor)
	}
	if c.MaxScaleUpStep < 0 {
		return fmt.Errorf("maxScaleUpStep must be >= 0, got %d", c.MaxScaleUpStep)
	}
	if c.MaxScaleDownStep < 0 {
		return fmt.Errorf("maxScaleDownStep must be >= 0, got %d", c.MaxScaleDownStep)
	}
	return nil
}

// EffectiveGPUHourlyUSD returns the configured or profile-default hourly GPU price.
func (c Config) EffectiveGPUHourlyUSD() float64 {
	if c.GPUHourlyUSD > 0 {
		return c.GPUHourlyUSD
	}
	if spec, ok := defaultGPUProfiles[strings.ToUpper(strings.TrimSpace(c.GPUProfile))]; ok {
		return spec.HourlyUSD
	}
	return 0.75
}
