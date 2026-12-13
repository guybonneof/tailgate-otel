package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func testSpan(traceID, name string, dur time.Duration, err bool, attrs ...otlpKeyValue) otlpSpan {
	start := time.Unix(0, 1_700_000_000_000_000_000).UnixNano()
	sp := otlpSpan{
		TraceID:           traceID,
		SpanID:            traceID + "-" + name,
		Name:              name,
		StartTimeUnixNano: itoa64(start),
		EndTimeUnixNano:   itoa64(start + int64(dur)),
		Attributes:        attrs,
	}
	if err {
		sp.Status = &otlpStatus{Code: statusError}
	}
	return sp
}

func itoa64(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func payload(spans ...otlpSpan) []byte {
	p := otlpPayload{ResourceSpans: []otlpResourceSpans{{
		Resource:   &otlpResource{Attributes: []otlpKeyValue{{Key: "service.name", Value: &otlpValue{StringValue: strptr("checkout")}}}},
		ScopeSpans: []otlpScopeSpans{{Scope: &otlpScope{Name: "test"}, Spans: spans}},
	}}}
	b, err := json.Marshal(p)
	if err != nil {
		panic(err)
	}
	return b
}

func strptr(s string) *string { return &s }

func newTestSampler(clock *time.Time, policies ...Policy) *Sampler {
	s := NewSampler(Config{
		Downstream:   "http://localhost:0/unused",
		DecisionWait: Duration(time.Second),
		MaxTraces:    10,
		Policies:     policies,
	})
	s.now = func() time.Time { return *clock }
	return s
}

func TestErrorSpanKeepsWholeTrace(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	s := newTestSampler(&now, Policy{Name: "errors", Type: "status"})

	if _, err := s.Add(payload(testSpan("t1", "fast", 5*time.Millisecond, false))); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Add(payload(testSpan("t1", "boom", 5*time.Millisecond, true))); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Second)

	out := s.Flush()
	if len(out) != 1 {
		t.Fatalf("got %d payloads, want 1", len(out))
	}
	if got := out[0].SpanCount(); got != 2 {
		t.Fatalf("kept %d spans, want both spans of the trace", got)
	}
}

func TestLatencyThreshold(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	s := newTestSampler(&now, Policy{Name: "slow", Type: "latency", ThresholdMS: 800})

	if _, err := s.Add(payload(testSpan("t1", "quick", 100*time.Millisecond, false))); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Add(payload(testSpan("t2", "slow", 900*time.Millisecond, false))); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Second)

	out := s.Flush()
	if len(out) != 1 {
		t.Fatalf("got %d payloads, want only the slow trace", len(out))
	}
	if name := out[0].ResourceSpans[0].ScopeSpans[0].Spans[0].Name; name != "slow" {
		t.Fatalf("kept %q, want slow", name)
	}
}

func TestResourceAttributeMatches(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	s := newTestSampler(&now, Policy{Name: "checkout", Type: "attribute", Key: "service.name", Value: "checkout"})

	if _, err := s.Add(payload(testSpan("t1", "root", time.Millisecond, false))); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Second)
	if out := s.Flush(); len(out) != 1 {
		t.Fatalf("resource attribute did not keep the trace")
	}
}

func TestFallbackRateDropsUnmatched(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	s := newTestSampler(&now, Policy{Name: "errors", Type: "status"}, Policy{Name: "baseline", Type: "probabilistic", Percentage: 0})

	if _, err := s.Add(payload(testSpan("t1", "fast", time.Millisecond, false))); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Second)
	if out := s.Flush(); len(out) != 0 {
		t.Fatalf("got %d payloads at 0%% fallback, want 0", len(out))
	}
	if st := s.Stats(); st.Dropped != 1 || st.Sampled != 0 {
		t.Fatalf("stats %+v, want one drop", st)
	}
}

func TestDecisionWindowHoldsTrace(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	s := newTestSampler(&now, Policy{Name: "always", Type: "probabilistic", Percentage: 100})

	if _, err := s.Add(payload(testSpan("t1", "root", time.Millisecond, false))); err != nil {
		t.Fatal(err)
	}
	now = now.Add(500 * time.Millisecond)
	if out := s.Flush(); len(out) != 0 {
		t.Fatalf("trace flushed before decision_wait elapsed")
	}
	now = now.Add(600 * time.Millisecond)
	if out := s.Flush(); len(out) != 1 {
		t.Fatalf("trace not flushed after decision_wait elapsed")
	}
}

func TestMaxTracesOverflow(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	s := newTestSampler(&now, Policy{Name: "always", Type: "probabilistic", Percentage: 100})
	s.cfg.MaxTraces = 1

	if _, err := s.Add(payload(testSpan("t1", "a", time.Millisecond, false))); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Add(payload(testSpan("t2", "b", time.Millisecond, false))); err != nil {
		t.Fatal(err)
	}
	if st := s.Stats(); st.Buffered != 1 || st.Overflow != 1 {
		t.Fatalf("stats %+v, want one buffered and one overflow drop", st)
	}
}

func TestLoadConfigDefaultsAndValidation(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	cfg, err := LoadConfig(write("ok.json", `{"downstream":"http://localhost:1/v1/traces","policies":[{"name":"p","type":"status"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Listen != defaultListen || cfg.MaxTraces != defaultMaxTraces || cfg.DecisionWait.Std() != defaultDecisionWait {
		t.Fatalf("defaults not applied: %+v", cfg)
	}

	cases := map[string]string{
		"no downstream":  `{"policies":[{"name":"p","type":"status"}]}`,
		"no policies":    `{"downstream":"http://x"}`,
		"unknown type":   `{"downstream":"http://x","policies":[{"name":"p","type":"regex"}]}`,
		"latency bound":  `{"downstream":"http://x","policies":[{"name":"p","type":"latency"}]}`,
		"attr needs key": `{"downstream":"http://x","policies":[{"name":"p","type":"attribute"}]}`,
		"pct range":      `{"downstream":"http://x","policies":[{"name":"p","type":"probabilistic","percentage":150}]}`,
		"unknown field":  `{"downstream":"http://x","policies":[{"name":"p","type":"status"}],"typo":1}`,
	}
	for name, body := range cases {
		if _, err := LoadConfig(write(name+".json", body)); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}
