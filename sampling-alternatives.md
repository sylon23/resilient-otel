# Sampling alternatives — resilient-otel gateway

Sampling *design* alternatives considered but not adopted, kept out of the config
files per the comment rule. Written 2026-09-09 against contrib 0.141.0.

Tuning, open defects, drop diagnostics, the load-testing method, and config
validation live in `collector-operations.md`.

## Current state

`otelcol-gateway.yaml` fans a sampled subset of traces to Datadog alongside the
untouched 100% LGTM path:

- `tail_sampling/datadog` — `(product-service AND error)` OR `(product-service AND 30%)`
- `decision_cache` at 100k/100k so late spans inherit the original verdict
- `datadog` exporter reusing the `file_storage` sending queue
- `traces/datadog` pipeline off the same `kafka` receiver (one receiver instance, fanned out)
- `datadog/connector` off the **unsampled** traces pipeline → `metrics/datadog_apm`,
  so APM stats cover 100% while only the sampled spans reach Datadog (§4)
- `filter/no_runtime` / `filter/runtime_only` splitting metrics by instrumentation
  scope: product-service runtime metrics → Datadog, everything else → Prometheus
- `resource/collector_tag` stamping `collector.name=otelcol-gateway` on every
  egress pipeline, so telemetry from a different collector is distinguishable

Gateway runs contrib **0.153.0**, agent **0.141.0**. The original `traces`
pipeline still carries 100% to Tempo and `spanmetrics`. `otelcol-agent.yaml` no
longer has `filter/health` — probe suppression moved into the apps'
`instrument.js` via `ignoreIncomingRequestHook`.

**Verified end to end on 2026-09-10** with 330 normal + 33 failing + 100
checkout-only requests:

| | actual | predicted |
|---|---|---|
| traces seen | 463 | 463 |
| errors policy passed | **33** | 33 exact |
| 30pct policy passed | 108 | ~109 |
| global sampled | 131 (28.3%) | ~132 |
| `dropped_too_early` | 0 | 0 |
| agent spans accepted / sent / failed | 10,708 / 10,708 / **0** | 0 failed |

The 100 checkout-only traces contributed nothing to the sampled set — the
eligibility gate's negative control. Per-policy passes sum to 141 against a
global of 131: the 10 difference is error traces that also hashed into the 30%,
sampled once.

**That population was noise.** Suppressing kubelet probes on 2026-09-09 dropped
trace arrival from a rock-steady 72.0/min to 0.00/min — exactly 4 services ×
(12 readiness + 6 liveness) per minute, meaning essentially every trace in the
lab was a health probe. product-service's share of probes is 18/72 = 25%, which
is the "~26% eligible" figure above. So the sampler was measured working
correctly on a stream that was ~100% probe traffic, and Datadog had been
receiving 30% of product-service health checks and little else.

Treat every latency and volume figure taken before that rollout as describing
probe traffic, not application behaviour.

---

## 1. Spans only, instead of whole traces

Cheaper than tail sampling — no 10s buffer, no trace memory — but Datadog
receives product-service spans with no parent, rendering as orphans with no root.

```yaml
processors:
  filter/product-service:
    error_mode: ignore
    traces:
      span:
        - resource.attributes["service.name"] != "product-service"
  probabilistic_sampler/30:
    sampling_percentage: 30
```

Trade-off: loses end-to-end latency, the service-entry edge from api-gateway, and
any trace-level attributes that live on the root span. Useful mainly as a way to
*observe* the orphan rendering deliberately.

## 2. Representative sample, instead of an eligibility gate

The current policy gates on a product-service span being present, so Datadog
holds only product-browsing journeys — checkout traces are absent entirely, and
frontend/api-gateway throughput reads as a fraction of reality.

For "30% of traffic, whole traces" instead:

```yaml
policies:
  - name: errors
    type: status_code
    status_code: { status_codes: [ERROR] }
  - name: baseline-30pct
    type: probabilistic
    probabilistic: { sampling_percentage: 30 }
```

Simpler, and the right shape if the goal is cost control rather than making
Datadog a product-service investigation tool.

## 3. Error policy scoped to the same span

Also left as a comment block in `otelcol-gateway.yaml`. The active `and` policy
evaluates its two sub-policies independently across the trace, so it matches
"a trace touching product-service that errored *anywhere*". To require that the
error originate in product-service, both conditions must hold on one span:

```yaml
- name: product-service-errors
  type: ottl_condition
  ottl_condition:
    error_mode: ignore
    span:
      - 'resource.attributes["service.name"] == "product-service" and status.code == STATUS_CODE_ERROR'
```

Verified to compile and start on 0.141.0. A malformed OTTL condition fails at
processor start, so a typo is fail-fast rather than silent — unlike a
semantically-wrong `status_code` policy, which just matches nothing.

Currently equivalent in practice: api-gateway proxies to product-service *or*
checkout-service, never both, so no trace carries a product-service span
alongside an unrelated service's error. It diverges the moment a request fans
out to both.

## 4. Datadog APM stats — IMPLEMENTED 2026-09-10

An earlier version of this section said the exporter derives hits/errors/latency
from the sampled 30% and therefore under-reports. **That was wrong.** The
exporter computes **no** APM stats at all:

```
Trace metrics are now disabled in the Datadog Exporter by default. To continue
receiving Trace Metrics, configure the Datadog Connector or disable the feature
gate.            feature gate ID: exporter.datadogexporter.DisableAPMStats
```

That gate is on by default and — verified with an on/off control — was **already
on in 0.141.0**, so this is not a version regression. Consequence: no `trace.*`
aggregates, so the APM service page, service-map edge rates and any monitor on
`trace.*` are empty. Span-derived metrics in Trace Explorer keep working, since
Datadog computes those from indexed spans at query time. That gap is exactly the
"I can see metrics for spans but the APM page is blank" symptom.

The `datadog` connector is the only fix. Now in the gateway, hung off the
**unsampled** traces pipeline so stats cover 100% of requests while Datadog
still receives only the sampled slice of spans:

```yaml
connectors:
  datadog/connector: {}          # the {} is load-bearing — see below

service:
  pipelines:
    traces:                      # 100%, unsampled
      exporters: [otlphttp, spanmetrics, datadog/connector]
    metrics/datadog_apm:         # stats out
      receivers: [datadog/connector]
      processors: [batch]
      exporters: [datadog]
```

Two things that cost time:

- **The operator strips null-valued config keys.** Declaring `datadog/connector:`
  bare (as the Helm-chart-based release-18 collector does) renders a config with
  the key absent, and the collector refuses to start with
  `references exporter "datadog/connector" which is not configured`. Use `{}`.
  Extracting `spec.config` and validating locally does **not** catch this —
  only the operator-rendered ConfigMap does.
- **Keep it out of `metrics/datadog`.** That pipeline's `filter/runtime_only`
  would drop APM stats for not being runtime metrics. Hence its own pipeline.

Verified: `stats_writer_payloads`/`stats_entries` climbing with zero errors, and
32 stats entries from a 463-request run whose spans reached Datadog at ~28%.

For the real environments: release **18-opentelemetry-contrib** (production) has
this connector already; release **35-otel-observability** (staging + prod
gateway) does not, so the two Datadog paths differ in whether APM stats exist.

## 5. Thinning the Tempo path

Parked request: send only 20% of one service's traces to Tempo, plus all errors.
Blocked on a structural issue worth recording.

Every tail-sampling policy is existential ("does any span match?"), and top-level
policies OR. There is no way to express "this trace does *not* involve service
X" — `service.name != "X"` matches the frontend span of every trace. The only
universal quantifier is `invert_match`, which returns `InvertNotSampled`, a
**veto** evaluated before everything else. Putting it in the same sampler as the
error and percentage policies would drop every targeted trace regardless.

Two samplers turn that into the mechanism — one vetoes exactly what the other
owns, both feeding the same exporter:

```yaml
tail_sampling/exclude_product:      # everything else, 100%
  policies:
    - name: not-product-service
      type: string_attribute
      string_attribute:
        key: service.name
        values: [product-service]
        invert_match: true

tail_sampling/product:              # product-service traces, errors + 20%
  policies:
    - name: product-errors
      type: and
      and:
        and_sub_policy:
          - { name: is-product, type: string_attribute, string_attribute: { key: service.name, values: [product-service] } }
          - { name: has-error, type: status_code, status_code: { status_codes: [ERROR] } }
    - name: product-20pct
      type: and
      and:
        and_sub_policy:
          - { name: is-product, type: string_attribute, string_attribute: { key: service.name, values: [product-service] } }
          - { name: twenty, type: probabilistic, probabilistic: { sampling_percentage: 20 } }
```

Blocking prerequisite: `spanmetrics` currently shares the `traces` pipeline with
the Tempo exporter, so any sampler added there silently scales the RED metrics
down with it. It needs its own unsampled pipeline first.

Also note that in this topology nearly every trace touches product-service, so
the per-service split thins most of the Tempo stream anyway for two samplers'
worth of memory. The single-sampler version in §2 is usually the better trade.

## 6. Head sampling, if ever wanted

Belongs at the **frontend**, as `parentbased_traceidratio`, because that is the
only service that creates root spans — everything downstream inherits via the
`traceparent` sampled flag and traces stay coherent.

Anywhere else it fragments traces. A bare `traceidratio` on product-service would
suppress 70% of its spans *before* the gateway's fork, so Tempo grows holes,
`spanmetrics` under-counts product-service by 70%, Datadog's eligibility gate
starts failing (the two rates multiply to ~9%), and "all error traces" becomes
"~30% of error traces" — head sampling decides at span start, before the request
has failed, so it cannot preferentially keep errors.

Use it for volume reduction across the board, never for per-backend fidelity.

## 7. The canonical triple — errors + slow + baseline

`status_code` + `latency` + `probabilistic`: keep every failure, keep every slow
request, sample the rest. The current config has the first and third. The missing
`latency` arm is the one that catches slow-but-successful requests, which a
percentage sampler discards by construction — they're indistinguishable from
healthy traffic to a trace-ID hash.

**There is no usable latency baseline yet.** `SPAN_KIND_SERVER` durations
measured over 24h on 2026-09-09 read frontend p50/p95/p99 = 91/249/446ms,
api-gateway 70/230/402ms, product-service 30/48/50ms — but the probe-suppression
rollout later that day showed trace arrival dropping from a rock-steady
72.0/min to 0.00/min. 72/min is exactly 4 services × (12 readiness + 6 liveness)
per minute, so that population was ~100% kubelet probes.

Those numbers therefore describe how long each service takes to answer its own
health probe, not user-journey latency. A frontend `/config` probe never touches
api-gateway or product-service, so "end-to-end p99 446ms" was never end-to-end.

Pick a threshold only after real traffic exists, and take it from the **frontend
SERVER span**, since `latency` measures the whole trace (earliest span start to
latest span end) and frontend is the entry point. A threshold drawn from
product-service's distribution would be wrong by roughly the depth of the call
chain.

Precision caveat when re-measuring: spanmetrics buckets are
`[10, 50, 100, 250, 500, 1000, 2000, 5000]` ms, so quantiles are interpolated
within buckets. Anything landing inside the 10–50ms bucket means "under 50ms",
not the specific interpolated figure.

### Ungated

```yaml
policies:
  - name: errors
    type: status_code
    status_code:
      status_codes: [ERROR]
  - name: slow
    type: latency
    latency:
      threshold_ms: 500
  - name: baseline-30pct
    type: probabilistic
    probabilistic:
      sampling_percentage: 30
```

### Gated to product-service

Keeping the current eligibility gate means repeating it in each arm. `and`
sub-policies can't be factored out, and the top-level OR is what unions the three
together. Verified to build and start on 0.141.0.

```yaml
policies:
  - name: product-service-errors
    type: and
    and:
      and_sub_policy:
        - name: is-product-service
          type: string_attribute
          string_attribute:
            key: service.name
            values: [product-service]
        - name: has-error
          type: status_code
          status_code:
            status_codes: [ERROR]
  - name: product-service-slow
    type: and
    and:
      and_sub_policy:
        - name: is-product-service
          type: string_attribute
          string_attribute:
            key: service.name
            values: [product-service]
        - name: is-slow
          type: latency
          latency:
            threshold_ms: 500
  - name: product-service-30pct
    type: and
    and:
      and_sub_policy:
        - name: is-product-service
          type: string_attribute
          string_attribute:
            key: service.name
            values: [product-service]
        - name: thirty-percent
          type: probabilistic
          probabilistic:
            sampling_percentage: 30
```

Note the three arms are not mutually exclusive — a slow error inside the 30%
matches all three. That costs nothing: it's one trace, one decision, sampled
once. Per-policy counters will each increment, so
`count_traces_sampled_total` summed across policies exceeds
`global_count_traces_sampled_total`. Read the global counter for volume, the
per-policy ones for which rule is earning its keep.

Also worth knowing `latency` shares `decision_wait`'s constraint: a trace still
open when the timer expires is judged on the spans that arrived, so its measured
duration is truncated. `dropped_too_early` at 0 confirms that isn't happening
today.

---

## Appendix: tail_sampling policy types

All 14 confirmed to build and start on contrib 0.141.0 (single config, collector
reached "Everything is ready"). An unknown type errors at processor start without
enumerating valid ones, so this list is verified-present rather than provably
exhaustive.

| Type | Selects on | Key options |
|---|---|---|
| `always_sample` | everything | — |
| `probabilistic` | trace ID hash | `sampling_percentage`, `hash_salt` |
| `latency` | trace duration | `threshold_ms`, `upper_threshold_ms` |
| `status_code` | span status field | `status_codes: [OK\|ERROR\|UNSET]` |
| `string_attribute` | string attr, resource or span | `key`, `values`, `enabled_regex_matching`, `invert_match` |
| `numeric_attribute` | numeric attr range | `key`, `min_value`, `max_value`, `invert_match` |
| `boolean_attribute` | boolean attr | `key`, `value`, `invert_match` |
| `trace_state` | W3C `tracestate` entry | `key`, `values` |
| `span_count` | spans in the trace | `min_spans`, `max_spans` |
| `rate_limiting` | throughput cap | `spans_per_second` |
| `ottl_condition` | arbitrary OTTL, per span | `error_mode`, `span`, `spanevent` |
| `and` | all sub-policies pass | `and_sub_policy` |
| `composite` | ordered, with rate allocation | `max_total_spans_per_second`, `policy_order`, `composite_sub_policy` |
| `drop` | unconditionally discards matches | `drop_sub_policy` |

Semantics worth remembering:

- Top-level `policies` **OR** together — any vote to sample wins.
- `and` is the only way to intersect conditions, but its sub-policies are each
  evaluated across the whole trace independently. Same-span conditions need
  `ottl_condition`.
- `invert_match` returns `InvertNotSampled`, a **veto** that outranks every
  `Sampled` vote and is evaluated first. It is not simply "NOT".
- `drop` is likewise absolute — matching traces are discarded regardless of what
  any other policy decided.
- `ottl_condition` is the general escape hatch: it reaches resource attributes,
  span attributes, the status field, span kind, and span events in one
  expression, which none of the typed policies can do together.



The policy types
You said "permissions" — I'll assume policies. There are 14 in contrib 0.141.0, all of which I confirmed build and start. They group by what they actually look at:

Content of the trace

status_code — the span status field (OK/ERROR/UNSET)
string_attribute — string attrs, resource and span; supports enabled_regex_matching
numeric_attribute — a numeric range, min_value/max_value
boolean_attribute — a bool attr
trace_state — a key in the W3C tracestate header
ottl_condition — arbitrary OTTL over spans and span events
Shape of the trace

latency — trace duration, with threshold_ms and an optional upper_threshold_ms so you can select a band rather than a floor
span_count — min_spans/max_spans, handy for catching pathological fan-out
Blind to content

probabilistic — trace ID hash
rate_limiting — a spans_per_second cap
always_sample
Combinators

and — intersect sub-policies
composite — ordered policies with rate allocation under a total budget
drop — unconditionally discard matches
Four semantics traps
Top-level policies OR. Any policy voting sample wins. That's what makes "all errors + 30%" work as two independent entries.

and sub-policies are trace-scoped, not span-scoped — the thing from your last question. Each is evaluated across the whole trace independently. Same-span conditions need ottl_condition.

invert_match is a veto, not a NOT. It returns InvertNotSampled, which is evaluated first and outranks every Sampled vote. That's why the parked Tempo request needed two samplers rather than one — documented in §5 of the doc.

drop is likewise absolute, regardless of what other policies decided.
