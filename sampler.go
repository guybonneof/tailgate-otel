package main

import (
	"encoding/json"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"
)

// Minimal OTLP/HTTP JSON model. Only fields the sampler evaluates are typed;
// everything else on the resource/scope envelope round-trips as raw pointers
// taken from the decoded payload.
type otlpValue struct {
	StringValue *string  `json:"stringValue,omitempty"`
	IntValue    *string  `json:"intValue,omitempty"`
	BoolValue   *bool    `json:"boolValue,omitempty"`
	DoubleValue *float64 `json:"doubleValue,omitempty"`
}

type otlpKeyValue struct {
	Key   string     `json:"key"`
	Value *otlpValue `json:"value,omitempty"`
}

type otlpStatus struct {
	Code int `json:"code"`
}

type otlpSpan struct {
	TraceID           string         `json:"traceId"`
	SpanID            string         `json:"spanId"`
	Name              string         `json:"name"`
	StartTimeUnixNano string         `json:"startTimeUnixNano,omitempty"`
	EndTimeUnixNano   string         `json:"endTimeUnixNano,omitempty"`
	Attributes        []otlpKeyValue `json:"attributes,omitempty"`
	Status            *otlpStatus    `json:"status,omitempty"`
}

type otlpResource struct {
	Attributes []otlpKeyValue `json:"attributes,omitempty"`
}

type otlpScope struct {
	Name string `json:"name,omitempty"`
}

type otlpScopeSpans struct {
	Scope *otlpScope `json:"scope,omitempty"`
	Spans []otlpSpan `json:"spans"`
}

type otlpResourceSpans struct {
	Resource   *otlpResource    `json:"resource,omitempty"`
	ScopeSpans []otlpScopeSpans `json:"scopeSpans"`
}

type otlpPayload struct {
	ResourceSpans []otlpResourceSpans `json:"resourceSpans"`
}

const statusError = 2

// SpanCount reports how many spans the payload carries.
func (p otlpPayload) SpanCount() int {
	n := 0
	for _, rs := range p.ResourceSpans {
		for _, ss := range rs.ScopeSpans {
			n += len(ss.Spans)
		}
	}
	return n
}

type trace struct {
	first time.Time
	keep  bool
	batch []otlpResourceSpans
}

// Sampler buffers spans per trace ID until the decision window closes.
type Sampler struct {
	cfg  Config
	now  func() time.Time
	rand *rand.Rand

	mu       sync.Mutex
	traces   map[string]*trace
	sampled  int
	dropped  int
	overflow int
}

func NewSampler(cfg Config) *Sampler {
	return &Sampler{
		cfg:    cfg,
		now:    time.Now,
		rand:   rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 0x9e3779b97f4a7c15)),
		traces: make(map[string]*trace),
	}
}

// Add decodes an OTLP JSON body and buffers its spans. It returns the number
// of spans accepted; whole traces beyond max_traces are counted as overflow.
func (s *Sampler) Add(body []byte) (int, error) {
	var p otlpPayload
	if err := json.Unmarshal(body, &p); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	accepted := 0
	for _, rs := range p.ResourceSpans {
		for _, ss := range rs.ScopeSpans {
			for _, sp := range ss.Spans {
				if sp.TraceID == "" {
					continue
				}
				tr, ok := s.traces[sp.TraceID]
				if !ok {
					if len(s.traces) >= s.cfg.MaxTraces {
						s.overflow++
						continue
					}
					tr = &trace{first: now}
					s.traces[sp.TraceID] = tr
				}
				if !tr.keep && s.matches(rs.Resource, sp) {
					tr.keep = true
				}
				tr.batch = append(tr.batch, otlpResourceSpans{
					Resource:   rs.Resource,
					ScopeSpans: []otlpScopeSpans{{Scope: ss.Scope, Spans: []otlpSpan{sp}}},
				})
				accepted++
			}
		}
	}
	return accepted, nil
}

// Flush closes every window that elapsed and returns the kept traces. Traces
// that no policy matched are kept with the configured fallback probability.
func (s *Sampler) Flush() []otlpPayload {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	var out []otlpPayload
	for id, tr := range s.traces {
		if now.Sub(tr.first) < s.cfg.DecisionWait.Std() {
			continue
		}
		delete(s.traces, id)
		keep := tr.keep
		if !keep && s.rand.Float64()*100 < s.cfg.samplePct() {
			keep = true
		}
		if !keep {
			s.dropped++
			continue
		}
		s.sampled++
		out = append(out, otlpPayload{ResourceSpans: tr.batch})
	}
	return out
}

// Stats is a point-in-time snapshot for the /stats endpoint.
type Stats struct {
	Buffered int `json:"buffered_traces"`
	Sampled  int `json:"sampled_traces"`
	Dropped  int `json:"dropped_traces"`
	Overflow int `json:"overflow_drops"`
}

func (s *Sampler) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Stats{Buffered: len(s.traces), Sampled: s.sampled, Dropped: s.dropped, Overflow: s.overflow}
}

// matches reports whether a policy keeps the span. Attribute policies look at
// span attributes first, then at resource attributes (service.name & friends).
func (s *Sampler) matches(res *otlpResource, sp otlpSpan) bool {
	for _, p := range s.cfg.Policies {
		switch p.Type {
		case "status":
			if sp.Status != nil && sp.Status.Code == statusError {
				return true
			}
		case "latency":
			if spanDuration(sp) >= time.Duration(p.ThresholdMS)*time.Millisecond {
				return true
			}
		case "attribute":
			if hasAttr(sp.Attributes, p.Key, p.Value) {
				return true
			}
			if res != nil && hasAttr(res.Attributes, p.Key, p.Value) {
				return true
			}
		}
	}
	return false
}

func hasAttr(kvs []otlpKeyValue, key, want string) bool {
	for _, kv := range kvs {
		if kv.Key != key {
			continue
		}
		if want == "" || want == "*" {
			return true
		}
		if kv.Value == nil {
			continue
		}
		switch {
		case kv.Value.StringValue != nil && *kv.Value.StringValue == want:
			return true
		case kv.Value.IntValue != nil && *kv.Value.IntValue == want:
			return true
		case kv.Value.BoolValue != nil && strconv.FormatBool(*kv.Value.BoolValue) == want:
			return true
		}
	}
	return false
}

func spanDuration(sp otlpSpan) time.Duration {
	start, err1 := strconv.ParseUint(sp.StartTimeUnixNano, 10, 64)
	end, err2 := strconv.ParseUint(sp.EndTimeUnixNano, 10, 64)
	if err1 != nil || err2 != nil || end < start {
		return 0
	}
	return time.Duration(end - start)
}
