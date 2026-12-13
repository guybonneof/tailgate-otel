package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"
)

// Policy is one keep rule. Policies that match are OR-ed: the first match
// keeps the trace. Probabilistic policies always run last, at flush time.
type Policy struct {
	Name        string  `json:"name"`
	Type        string  `json:"type"`
	ThresholdMS int64   `json:"threshold_ms,omitempty"`
	Key         string  `json:"key,omitempty"`
	Value       string  `json:"value,omitempty"`
	Percentage  float64 `json:"percentage,omitempty"`
}

// Config is the on-disk configuration of the proxy.
type Config struct {
	Listen         string   `json:"listen"`
	Downstream     string   `json:"downstream"`
	DecisionWait   Duration `json:"decision_wait"`
	MaxTraces      int      `json:"max_traces"`
	MaxSpansPerSec int      `json:"max_spans_per_sec"`
	Policies       []Policy `json:"policies"`
}

// Duration decodes Go duration strings ("2s", "750ms") from JSON.
type Duration time.Duration

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string like \"2s\": %w", err)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

func (d Duration) Std() time.Duration { return time.Duration(d) }

const (
	defaultListen       = ":4318"
	defaultDecisionWait = 2 * time.Second
	defaultMaxTraces    = 5000
)

// LoadConfig reads and validates a config file, filling defaults.
func LoadConfig(path string) (Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var cfg Config
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, err
	}
	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c *Config) applyDefaults() {
	if c.Listen == "" {
		c.Listen = defaultListen
	}
	if c.DecisionWait <= 0 {
		c.DecisionWait = Duration(defaultDecisionWait)
	}
	if c.MaxTraces <= 0 {
		c.MaxTraces = defaultMaxTraces
	}
}

func (c *Config) validate() error {
	if c.Downstream == "" {
		return errors.New("downstream is required")
	}
	if c.MaxSpansPerSec < 0 {
		return errors.New("max_spans_per_sec must be >= 0")
	}
	if len(c.Policies) == 0 {
		return errors.New("at least one policy is required")
	}
	for i, p := range c.Policies {
		if p.Name == "" {
			return fmt.Errorf("policy %d: name is required", i)
		}
		switch p.Type {
		case "status", "latency", "attribute", "probabilistic":
		case "":
			return fmt.Errorf("policy %q: type is required", p.Name)
		default:
			return fmt.Errorf("policy %q: unknown type %q", p.Name, p.Type)
		}
		switch p.Type {
		case "latency":
			if p.ThresholdMS <= 0 {
				return fmt.Errorf("policy %q: threshold_ms must be > 0", p.Name)
			}
		case "attribute":
			if p.Key == "" {
				return fmt.Errorf("policy %q: key is required", p.Name)
			}
		case "probabilistic":
			if p.Percentage < 0 || p.Percentage > 100 {
				return fmt.Errorf("policy %q: percentage must be within 0..100", p.Name)
			}
		}
	}
	return nil
}

// samplePct is the summed probability of all probabilistic policies, capped
// at 100. It is the fallback keep rate for traces no other policy matched.
func (c Config) samplePct() float64 {
	var pct float64
	for _, p := range c.Policies {
		if p.Type == "probabilistic" {
			pct += p.Percentage
		}
	}
	if pct > 100 {
		return 100
	}
	return pct
}
