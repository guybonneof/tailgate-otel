# tailgate-otel

A small OTLP/HTTP tail-sampling proxy. It buffers spans per trace ID for a short
decision window, then forwards only the traces that match a policy.

Head sampling decides before the trace exists, so it cannot know whether a slow
checkout or a failed payment is inside. Tail sampling can. The trade-off is
memory and latency: every trace is held (briefly) before a decision. This proxy
keeps the buffered state bounded, the decision window short, and the rule set
boring enough to reason about at 3am.

## Install

Go 1.22 or newer, no third-party dependencies.

```sh
go build -o tailgate-otel .
cp config.example.json config.json   # then edit
./tailgate-otel -config config.json
```

Or run it straight from source:

```sh
go run . -config config.json -listen :4318
```

Point your collector's OTLP/HTTP exporter (JSON encoding) at
`http://<host>:4318/v1/traces`.

## Usage

```sh
curl -s localhost:4318/healthz
curl -s localhost:4318/stats
# {"buffered_traces":0,"sampled_traces":12,"dropped_traces":418,"overflow_drops":0}
```

`/v1/traces` accepts OTLP/HTTP **JSON**. Protobuf is not decoded yet; a
collector with `encoding: json` in front covers the usual deployments.

### Configuration

```json
{
  "listen": ":4318",
  "downstream": "http://localhost:4319/v1/traces",
  "decision_wait": "2s",
  "max_traces": 20000,
  "max_spans_per_sec": 5000,
  "policies": [
    { "name": "errors", "type": "status" },
    { "name": "slow", "type": "latency", "threshold_ms": 800 },
    { "name": "checkout", "type": "attribute", "key": "service.name", "value": "checkout" },
    { "name": "baseline", "type": "probabilistic", "percentage": 2 }
  ]
}
```

| Key | Meaning |
| --- | --- |
| `listen` | listen address, default `:4318` |
| `downstream` | required OTLP/HTTP JSON endpoint for kept traces |
| `decision_wait` | how long a trace is held before the decision, default `2s` |
| `max_traces` | hard cap on buffered traces, default `5000` |
| `max_spans_per_sec` | optional forward budget in spans/s, `0` (default) means unlimited |
| `policies` | at least one; `status` keeps traces with an error span |

Policy types are `status` (span status `ERROR`), `latency` (any span at or above
`threshold_ms`), `attribute` (`key`/`value` match on span or resource
attributes, empty `value` means "key present") and `probabilistic` (fallback
keep rate in percent, applied only to traces nothing else matched). Policies are
OR-ed: the first match keeps the trace. Probabilities from several
`probabilistic` policies are summed and capped at 100.

## Cost notes

- Sampling is the point: a 2% baseline plus error and latency rules typically
  cuts trace volume by more than an order of magnitude while keeping the traces
  you would page on. Measure against your own traffic before trusting that.
- Buffered spans are proportional to `max_traces` × trace size. At 20k traces
  and ~30 spans of 600 bytes, budget roughly 350 MB. Lower `max_traces` first
  when memory gets tight; overflow is dropped, never queued.
- `max_spans_per_sec` is the last line of defence: a kept trace that does not
  fit the one-second token bucket is dropped instead of queued, so a sudden
  traffic spike cannot push the downstream past what it can store. Traces are
  sent all-or-nothing and dropped whole, never truncated.
- Request bodies are capped at 32 MiB. A slow downstream only delays the
  forwarder, not ingestion; failed forwards are logged and dropped.
- `decision_wait` is the added latency before trace storage. Four seconds is
  usually plenty for a root span from a mobile client; `2s` is the default.

## Layout

```
main.go                    flags, HTTP handler, flush loop, forwarding
config.go                  config decoding, defaults, validation
sampler.go                 OTLP JSON model, per-trace buffer, policy matching
sampler_test.go            policy, window, overflow and config tests
internal/budget/           span-per-second forward budget (token bucket)
internal/budget/budget_test.go  refill, rejection and cap tests
config.example.json        runnable example
```

## Status

Tested against OTLP JSON from `otel-cli`-style payloads, not yet against a live
collector. No persistence: restarting loses buffered traces.

MIT licensed.
