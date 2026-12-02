# Collector operations — resilient-otel

Tuning notes, open defects, diagnostics, and the load-testing method for the
agent and gateway collectors. Split out of `sampling-alternatives.md` on
2026-09-09; that file now covers sampling *design* choices only.

Everything here was measured against contrib 0.141.0 in the local lab
(Rancher Desktop, `--context rancher-desktop`).

---

## Tuning notes

- `num_traces: 50000` on `tail_sampling/datadog` is ~3 orders of magnitude above
  observed usage (peak 12). Safe to cut to 5000 to reclaim the reservation.
- `initial_offset: latest` on the gateway's Kafka receiver skips everything
  produced while the gateway is down. That sits oddly against the rest of the
  design — persistent queues, file storage, a PVC — which exists to survive that
  outage. `earliest` would replay the backlog.
- Tail sampling needs every span of a trace in one collector instance. The
  gateway is single-replica `mode: deployment`, so that holds today. Scaling it
  requires `partition_traces_by_id: true` on the agent's Kafka traces exporter.
- The two `PRODUCTION:` comment blocks in `otelcol-gateway.yaml` tell you to
  uncomment the PVC and replace an `emptyDir`. There is no `emptyDir` in that
  file — the PVC is already active and mounted. Stale.
- Header comment specifies 20Gi for three queues plus the WAL; the PVC requests
  10Gi. `prometheusremotewrite.wal` is commented out, so 10Gi is probably fine,
  but the two disagree.

---

## FIXED — agent lost traces under load (`MESSAGE_TOO_LARGE`)

Found 2026-09-09, **fixed and verified 2026-09-10**. Kept here because the
failure mode is subtle and the fix is not the obvious one-liner.

The agent's traces batch had no upper bound:

```yaml
batch:                        # traces + metrics
  send_batch_size: 10000      # no send_batch_max_size
batch/logs:
  send_batch_max_size: 1500   # logs are capped, traces are not
```

The Kafka exporter marshals a whole batch into a *single* record
(`records: 1` in the error log), so a large batch exceeds Kafka's 1MB
`max.message.bytes` and the export fails:

```
kafka records export failed  topic=otlp-spans  records=1
  MESSAGE_TOO_LARGE: The request included a message larger than the max
  message size the server will accept.
```

Latent until there was real traffic. At 72 probe traces/min × ~6 spans, each 5s
window held ~36 spans. An `ab` run of 463 requests produced ~12,000 spans in
~10s, hit `send_batch_size: 10000` as one record, and **only 83 of 463 traces
reached the gateway**.

`send_failed_spans_total` reads 0 while this happens because the spans are still
in `retry_on_failure` (27s/23s/30s backoffs). They are booked as failed only
after `max_elapsed_time: 10m`, so the loss is in flight rather than visible in
the failure counter — do not read 0 there as "no loss".

The fix, agent traces batch — **both keys**, not just the cap:

```yaml
      batch:
        timeout: 5s
        send_batch_size: 500
        send_batch_max_size: 500
```

Adding `send_batch_max_size: 500` alone is **rejected**:

```
Error: processors::batch: send_batch_max_size must be greater or equal to
send_batch_size
```

So it is not "add a cap" — it is "lower the flush threshold and cap it there".
The result is more frequent, smaller Kafka records, which is the intent.

Verified 2026-09-10 by re-running the load test below: **463 of 463 traces
reached the gateway** (was 83), and the agent's accounting closed exactly —
10,708 spans accepted, 10,708 sent, **0 failed**.

Measured root cause. The broker uses the default `max.message.bytes` =
**1,048,588** — no override on the topic or the Kafka CR. Of 832 batches the
agent has produced, the byte histogram puts 696 at ≤20KB, 122 at ≤30KB, a handful
under 900KB, and **one in the 7–8MB bucket**. That batch carried the 8,375 spans
named in the drop log, so ~**900 bytes per span**: ~7.5MB against a 1MB ceiling,
roughly 7× over.

Why 8,375 and not 10,000: `send_batch_size` is a flush *trigger*, not a cap. The
batch never reached 10,000 so that never fired — the 5s `timeout` fired instead
and emitted everything accumulated in the window as one batch. With no
`send_batch_max_size`, nothing existed to split it.

Sizing note — the two settings are in **different units**. `send_batch_max_size`
counts spans, `max.message.bytes` counts bytes, bridged only by bytes-per-span:

    send_batch_max_size × bytes_per_span < max.message.bytes

At the measured ~900 B/span, 500 spans ≈ 450KB (~55% headroom) and 1000 ≈ 900KB
(~15%). Aim for headroom, not a tight fit: bytes-per-span grows with exception
events (a stack trace is kilobytes on its own), longer routes and query strings,
and especially the `k8sattributes` / `resourcedetection` processors currently
commented out in `otelcol-agent.yaml` — enabling those adds ~6 resource
attributes to every span.

Two other levers, both verified valid keys on the kafka exporter in 0.141.0:

- `producer.compression: snappy` — Kafka's limit applies to the *compressed*
  record, and OTLP protobuf compresses well given its repeated attribute keys.
  Real headroom, but `batch_send_size_bytes` measures *uncompressed* size, so you
  gain room and lose the ability to read headroom off that metric.
- `producer.max_message_bytes` — **not a fix.** It bounds what the client will
  attempt, so the producer rejects locally instead of the broker rejecting.
  Failure either way; it splits nothing. Splitting can only happen in `batch`.

Separately and *not* the cause of this loss: the broker has 56 restarts, the
Strimzi operator 3,195, and the broker logs
`Exceptionally slow controller event ... took 3164 ms`. Worth its own look.

---

## Diagnosing dropped spans

> **Read this before writing any query below.** Contrib **0.153.0 dropped the
> `_total` suffix** from the collector's own telemetry; 0.141.0 still has it. The
> lab currently runs a 0.153.0 gateway and a 0.141.0 agent, so the *same* metric
> has different names depending on which collector you are asking about. A
> mismatch returns an **empty result, not an error**, which reads as "the metric
> doesn't exist". Every query here matches both:
>
> ```promql
> {__name__=~"otelcol_receiver_accepted_spans(_total)?", collector_role="agent"}
> ```
>
> The bare names in the table below are written without the suffix; add
> `(_total)?` whenever the target version is not certain.

There is no generic "dropped spans" metric. Loss surfaces through three
unrelated mechanisms depending on where it happens:

| Stage | Metric |
|---|---|
| Ingest | `otelcol_receiver_refused_spans`, `otelcol_receiver_failed_spans` |
| Processor | `otelcol_processor_incoming_items` − `otelcol_processor_outgoing_items` |
| Export | `otelcol_exporter_send_failed_spans` |

Four caveats, each of which cost real time on 2026-09-09:

**`receiver_refused` stayed flat at 0 for the entire incident**, and structurally
must. With `sending_queue.enabled: true` the exporter returns success as soon as
an item is *enqueued*, and that success propagates back to the receiver before
Kafka is ever contacted. The real export then happens asynchronously on a
consumer goroutine, where a failure has nowhere to propagate to. **The sending
queue converts synchronous backpressure into silent asynchronous loss.**
`refused` only moves for ingest-side problems — `memory_limiter` engaging, or a
full queue — so `refused = 0` is not evidence of health.

**The generic processor metrics don't cover `batch` or `tail_sampling`.** Only
`memory_limiter` and `transform` emit `incoming_items`/`outgoing_items` here;
components that manage their own data flow ship bespoke metrics instead. For
tail_sampling use `count_traces_sampled{sampled="false"}` (intentional drops) and
`sampling_trace_dropped_too_early` (accidental). `batch` emits only size
histograms — no item accounting at all.

**A processor shared across pipelines counts each item once per pipeline.**
Gateway `memory_limiter` reads incoming = 509,490 = exactly 2 × 254,745, because
one component instance serves both `traces` and `traces/datadog`. Comparing a
shared processor's counts against a receiver's looks like a 2× discrepancy that
isn't real.

**Attribute per destination with the `exporter` label**, not
`otelcol_component_id`. Essential on the gateway's three exporters, where one
failing while the others succeed is the normal failure mode:

```promql
sum by (exporter) ({__name__=~"otelcol_exporter_send_failed_spans(_total)?", collector_role="gateway"})
```

### Leading vs lagging indicators

`send_failed` is authoritative but lags by exactly `max_elapsed_time`. During the
incident it read 0 from ~07:38 until 07:48:54, then jumped straight to 8,375.
Spans genuinely in flight:

```promql
  sum({__name__=~"otelcol_receiver_accepted_spans(_total)?",   collector_role="agent"})
- sum({__name__=~"otelcol_exporter_sent_spans(_total)?",       collector_role="agent"})
- sum({__name__=~"otelcol_exporter_send_failed_spans(_total)?",collector_role="agent"})
```

rose to 8,375 at 07:41 and returned to 0 at 07:49 once the loss was booked —
eight minutes earlier, and it self-clears. Do **not** use `accepted − sent`
alone: both are cumulative, so after any loss the gap stays permanently elevated
and the alert never resets.

Those eight minutes are the point — the spans were still in retry and still
recoverable. Raising the topic's `max.message.bytes` at 07:42 would have let the
next retry succeed with zero loss. `send_failed` is not a warning, it is a death
certificate.

Threshold-free alternative that needs no retuning as traffic grows — "data going
in, nothing coming out":

```promql
sum(rate({__name__=~"otelcol_receiver_accepted_spans(_total)?", collector_role="agent"}[2m])) > 0
  and
sum(rate({__name__=~"otelcol_exporter_sent_spans(_total)?",     collector_role="agent"}[2m])) == 0
```

Both forms need the `sum()` wrappers: receiver and exporter series carry
different labels, so a bare subtraction matches no pairs and silently returns
empty. Two silent-empty traps stacked — the label mismatch and the `_total`
suffix — which is why a query here failing looks identical to a healthy system.

Metrics localise, logs diagnose. No metric would ever have said
`MESSAGE_TOO_LARGE` — the counters narrowed it to the export step, the log named
the cause. Expired auth, a wrong endpoint, or a TLS failure would all produce an
identical counter pattern.

### Tracking batch size

```
otelcol_processor_batch_batch_send_size_bytes_bucket   bytes per batch
otelcol_processor_batch_batch_send_size_bucket         ITEMS per batch (no _bytes)
otelcol_exporter_queue_batch_send_size_bytes_bucket    different stage — inside the exporter queue
```

The doubled `batch_batch` is the component name plus the metric name, not a typo.

**`le` values are stored as Go float strings** — `900000.0`, `1e+06`, `10.0`.
Prometheus matches labels as exact strings, so `le="900000"` matches nothing and
returns an *empty result rather than an error*, which reads as "the metric
doesn't exist". This is what broke the first version of the query below.

Count of oversized batches, using `_count` so only one fragile string remains:

```promql
sum(increase(otelcol_processor_batch_batch_send_size_bytes_count{collector_role="agent"}[6h]))
  - sum(increase(otelcol_processor_batch_batch_send_size_bytes_bucket{collector_role="agent",le="900000.0"}[6h]))
```

For a dashboard panel, avoid `le` entirely and let `histogram_quantile` walk the
buckets:

```promql
histogram_quantile(0.99, sum by (le) (rate(otelcol_processor_batch_batch_send_size_bytes_bucket{collector_role="agent"}[10m])))
```

p99 currently reads ~48.6KB, comfortably under the ceiling. This is the panel
that would have caught the incident days early, and it needs no bytes-per-span
assumption — it observes the real distribution instead of trusting an estimate
that drifts. Mind the window: `increase(...[1h])` returns 0 once the event is
more than an hour old, which looks identical to "no problem".

---

## Load-testing method

`ab` is installed; there is no `timeout` binary. `ab` against `localhost` fails
with `apr_socket_connect(): Invalid argument (22)` because macOS resolves it to
`::1` — use `127.0.0.1`.

Three request classes, each with a falsifiable prediction:

| Class | Path | Expected sampled |
|---|---|---|
| Normal product | `/api/products` | ~30% |
| Failing product | `/api/products?fail=1` | 100% (errors bypass the hash) |
| Checkout only | `/api/cart` | 0% (no product-service span) |

The third is the negative control for the eligibility gate. Measure by
snapshotting `otelcol_processor_tail_sampling_*` before, generating load, then
diffing — counters are cumulative. Allow for Prometheus scrape lag before
reading, or a fresh read looks like trace loss when it is only staleness.

At 330 normal requests the 30% check carries a 95% CI of about ±5%, enough to
catch a gross misconfiguration but not to distinguish 30% from 33%. The error
and checkout predictions are exact at any sample size, so they are the stronger
assertions.

---

## Validating a config change

`validate` catches schema errors but **not** OTTL or sampling-policy errors —
those are only built at processor start. So do both:

```bash
awk '/^  config:$/{f=1;next} f' otelcol-gateway.yaml | sed 's/^    //' > /tmp/cfg.yaml
docker run --rm -e DD_API_KEY=dummy -v /tmp:/cfg:ro \
  otel/opentelemetry-collector-contrib:0.141.0 validate --config=/cfg/cfg.yaml

docker run -d --name t -v /tmp:/cfg:ro \
  otel/opentelemetry-collector-contrib:0.141.0 --config=/cfg/cfg.yaml
docker logs t   # "Everything is ready" means policies built
docker rm -f t
```

A successful collector run never exits, so use `docker run -d` plus `docker logs`
rather than a foreground pipe. `file_storage` needs its directory to exist —
mount one at `/var/lib/otelcol/storage` or validation fails for the wrong reason.

Always pair mutations with a negative control: mutate one key to a bogus value
and confirm the check *fails*. A silent pass otherwise proves nothing, which
caught me out once here.
