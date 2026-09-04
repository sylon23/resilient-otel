# End-to-End Pipeline Monitoring

## Pipeline Topology

```
App
 │  OTLP gRPC (:4317) / HTTP (:4318)
 ▼
otelcol-agent  (Deployment, otel-observability)
 │  Kafka exporter → topics: otlp-spans | otlp-metrics | otlp-logs
 │  Sending queue: file_storage (5000 msgs)  [emptyDir — not yet persistent]
 ▼
Kafka  (Strimzi, kafka ns)
 │  Consumer group: otelcol-gateway
 ▼
otelcol-gateway  (Deployment, otel-observability)
 │  ├── OTLPHTTP  → lgtm:4318         (traces + spanmetrics)
 │  ├── PrometheusRemoteWrite → lgtm:9090/api/v1/write  (metrics + spanmetrics)
 │  │     WAL: /var/lib/otelcol/storage/prom_wal  [PVC — persistent]
 │  └── OTLPHTTP/logs → lgtm:3100/otlp  (logs)
 │        Sending queues: file_storage (5000 msgs each)  [PVC — persistent]
 ▼
LGTM  (otel-observability)
 ├── Tempo    — traces
 ├── Prometheus — metrics
 ├── Loki     — logs
 └── Grafana  — dashboards & alerts  (:30500 NodePort)
```

---

## Hop 1 — App → Agent

### What to monitor

| Signal | Metric / Check | What it tells you |
|---|---|---|
| Ingest rate | `otelcol_receiver_accepted_spans{collector_role="agent"}` | Spans arriving per second |
| Ingest rate | `otelcol_receiver_accepted_metric_points{collector_role="agent"}` | Metrics arriving per second |
| Ingest rate | `otelcol_receiver_accepted_log_records{collector_role="agent"}` | Log records arriving per second |
| Backpressure | `otelcol_receiver_refused_spans{collector_role="agent"}` | App being told to back off — memory_limiter is firing or Kafka queue is full |
| Health check filtering | *(no documented metric)* | filter/health silently discards matching spans — not observable via collector telemetry |

### Key queries (Prometheus)
```promql
# Ingest rate — spans
rate(otelcol_receiver_accepted_spans{collector_role="agent"}[1m])

# Refused (backpressure) — non-zero means the app is being rejected
sum(rate(otelcol_receiver_refused_spans{collector_role="agent"}[5m]))
```

### What failure looks like
- `receiver_refused_*` > 0: agent's memory_limiter is firing or Kafka queue is full; apps will start dropping spans if they don't implement retry.
- Agent pod restarted + `emptyDir`: the Kafka sending queue is wiped — spans buffered locally are lost. (Mitigated once PVC is enabled.)

### Alerts

| Alert | Query | Severity | Notes |
|---|---|---|---|
| Agent refused spans > 0 | `sum(rate(otelcol_receiver_refused_spans{collector_role="agent"}[5m])) > 0` | Critical | Apps being backpressured — data loss risk if they don't retry |
| Agent refused metric points > 0 | `sum(rate(otelcol_receiver_refused_metric_points{collector_role="agent"}[5m])) > 0` | Critical | Same as above for metric points |
| Agent refused log records > 0 | `sum(rate(otelcol_receiver_refused_log_records{collector_role="agent"}[5m])) > 0` | Critical | Same as above for log records |
| Agent ingest rate == 0 for 5m | `sum(rate(otelcol_receiver_accepted_spans{collector_role="agent"}[5m])) == 0` | Warning | Agent may be down or apps stopped sending |

---

## Hop 2 — Agent → Kafka

### What to monitor

| Signal | Metric / Check | What it tells you |
|---|---|---|
| Export rate | `otelcol_exporter_sent_spans{exporter="kafka",collector_role="agent"}` | Spans successfully written to Kafka |
| Export failures | `otelcol_exporter_send_failed_spans{exporter="kafka",collector_role="agent"}` | Kafka unreachable or topic full |
| Queue utilisation | `otelcol_exporter_queue_size / otelcol_exporter_queue_capacity{exporter="kafka",collector_role="agent"}` | How full the local buffer is — alert at > 0.8 |

### Key queries (Prometheus)
```promql
# Queue utilisation — alert if > 80%
otelcol_exporter_queue_size{exporter="kafka",collector_role="agent"}
  /
otelcol_exporter_queue_capacity{exporter="kafka",collector_role="agent"} > 0.8

# Failed sends — alert if non-zero for > 2m
sum(rate(otelcol_exporter_send_failed_spans{exporter="kafka",collector_role="agent"}[5m])) > 0
```

### What failure looks like
- `send_failed_*` > 0: Kafka is down or TLS/auth error; data backs up in the local queue until `max_elapsed_time` (10m) expires, then is dropped.
- `queue_size / queue_capacity > 0.8`: queue nearing capacity; agent will start refusing inbound data soon.

---

## Hop 3 — Kafka (consumer lag)

This hop has **no collector-emitted metrics** — Kafka must expose its own metrics and Prometheus must be pointed at them.

### How to get Kafka metrics into Grafana

There are two common approaches depending on your Kafka setup:

**Option A — Managed Kafka / standalone kafka-exporter**
Deploy [kafka-exporter](https://github.com/danielqsj/kafka_exporter) as a separate pod pointing at your Kafka brokers. It exposes a `/metrics` endpoint on port `9308`. Add a Prometheus scrape job targeting that endpoint. Works with any Kafka flavour (MSK, Confluent, self-managed).

**Option B — Strimzi operator**
Add a `kafkaExporter` block to the `Kafka` CR. Strimzi deploys the exporter pod and service automatically — no separate manifest needed. Scope it to the relevant topics and consumer groups to keep cardinality low.

Either way, once Prometheus is scraping the exporter, the same metrics and queries apply. Use the [Grafana Kafka dashboard (ID 7589)](https://grafana.com/grafana/dashboards/7589) as a starting point.

### What to monitor

| Metric | What it tells you |
|---|---|
| `kafka_consumergroup_lag{consumergroup="otelcol-gateway"}` | Messages in Kafka not yet consumed by the gateway — per topic/partition |
| `kafka_consumergroup_lag_sum{consumergroup="otelcol-gateway"}` | Total lag across all partitions for the gateway consumer group |
| `kafka_topic_partition_current_offset` | Producer write position — useful to confirm messages are being produced |
| `kafka_topic_partition_oldest_offset` | Retention boundary — if this advances faster than lag drains, messages may expire unread |

### Key queries (Prometheus)
```promql
# Lag per signal topic — shows which pipeline is falling behind
sum by (topic) (kafka_consumergroup_lag{consumergroup="otelcol-gateway"})

# Total lag — alert if rising consistently
sum(kafka_consumergroup_lag{consumergroup="otelcol-gateway"}) > 1000
```

### Derived signal — retention safety margin

The gap between the gateway's current read position and the oldest available offset in Kafka. When this shrinks toward zero, unread messages are at risk of being deleted by Kafka's retention policy before the gateway consumes them.

```promql
# Safety margin per topic/partition — how many messages between gateway and retention boundary
(
  kafka_consumer_group_current_offset{consumergroup="otelcol-gateway"}
  - on(topic, partition)
  kafka_topic_partition_oldest_offset
)
```

Plot this alongside `kafka_consumergroup_lag` in the same Grafana panel. The two together tell the full story:
- **Lag rising + margin shrinking** → gateway is falling behind and messages are approaching expiry — act immediately
- **Lag rising + margin stable** → gateway is behind but retention headroom is healthy — monitor closely
- **Lag stable + margin shrinking** → retention window is tightening (e.g. disk pressure) even though gateway is keeping up — check Kafka broker storage

### Alerts

| Alert | Query | Severity | Notes |
|---|---|---|---|
| Kafka consumer lag > 1000 | `sum(kafka_consumergroup_lag{consumergroup="otelcol-gateway"}) > 1000` | Warning | Gateway falling behind — check gateway memory and LGTM backend health |
| Kafka consumer lag > 5000 | `sum(kafka_consumergroup_lag{consumergroup="otelcol-gateway"}) > 5000` | Critical | Risk of message expiry if Kafka retention window is short |
| Retention safety margin < 500 | `min(kafka_consumer_group_current_offset{consumergroup="otelcol-gateway"} - on(topic,partition) kafka_topic_partition_oldest_offset) < 500` | Critical | Gateway's unread messages are close to the retention boundary — data loss imminent |

### What failure looks like
- Rising lag on `otlp-spans`: gateway not keeping up — possible LGTM backend slowness or gateway OOM.
- Zero lag but low `otelcol_exporter_sent_spans` on gateway: gateway is consuming but failing to export — check `send_failed` on the gateway.
- Lag on `otlp-logs` but not `otlp-spans`: log pipeline bottleneck, likely Loki write pressure.

---

## Hop 4 — Gateway processing & export

### What to monitor

| Signal | Metric / Check | What it tells you |
|---|---|---|
| Kafka ingest | `otelcol_receiver_accepted_spans{collector_role="gateway"}` | Spans consumed from Kafka |
| Backpressure from memory limiter | `otelcol_receiver_refused_spans{collector_role="gateway"}` | memory_limiter is firing — gateway under memory pressure |
| Trace export | `otelcol_exporter_sent_spans{exporter="otlphttp",collector_role="gateway"}` | Spans sent to Tempo |
| Metric export | `otelcol_exporter_sent_metric_points{exporter="prometheusremotewrite",collector_role="gateway"}` | Metrics sent to Prometheus |
| Log export | `otelcol_exporter_sent_log_records{exporter="otlphttp/logs",collector_role="gateway"}` | Logs sent to Loki |
| Export failures | `otelcol_exporter_send_failed_*{collector_role="gateway"}` | LGTM backend unreachable |
| Queue utilisation | `otelcol_exporter_queue_size / otelcol_exporter_queue_capacity` | Buffer depth toward LGTM |
| WAL bytes | `otelcol_prometheusremotewrite_wal_bytes_written_total` | WAL growth during Prometheus outage |

### Key queries (Prometheus)
```promql
# Export failure rate — any signal
sum by (exporter) (
  rate(otelcol_exporter_send_failed_spans{collector_role="gateway"}[5m]) +
  rate(otelcol_exporter_send_failed_metric_points{collector_role="gateway"}[5m]) +
  rate(otelcol_exporter_send_failed_log_records{collector_role="gateway"}[5m])
)

# Queue saturation — alert if > 80%
otelcol_exporter_queue_size{collector_role="gateway"}
  /
otelcol_exporter_queue_capacity{collector_role="gateway"}

```

### What failure looks like
- `send_failed_*` on gateway: LGTM is down; data queues in file_storage (traces/logs) or WAL (metrics) until backends recover or `max_elapsed_time` (10m) expires.
- `receiver_refused_spans` on gateway: memory_limiter is firing — Kafka is being consumed faster than LGTM can accept; increase memory limit or scale.
- WAL growing but no `send_failed`: Prometheus remote write is slow (not failing), causing WAL to buffer — monitor `prom_wal` directory size via PVC usage metric.

---

## Hop 5 — LGTM backends

### What to monitor

| Signal | Check | What it tells you |
|---|---|---|
| Prometheus write | `prometheus_remote_storage_samples_in_total` | Samples received from remote write |
| Tempo write | `tempo_distributor_spans_received_total` | Spans received by Tempo |
| Loki write | `loki_distributor_lines_received_total` | Log lines received by Loki |
| Loki push errors | `loki_request_duration_seconds{route="loki_push"}` | Push latency / errors |
| Storage | PVC usage for tempo, loki, prometheus data dirs | Disk fill rate |

> **Note:** These metrics are emitted by the LGTM container itself. Prometheus scrapes them from `localhost` inside the pod — they are available in Grafana by default.

---

## End-to-End Transit Latency

The agent stamps `published_at` (ms since epoch) on every span at publish time ([otelcol-agent.yaml:137](otelcol-agent.yaml#L137)). The gateway stamps `consumed_at` at consume time ([otelcol-gateway.yaml:85](otelcol-gateway.yaml#L85)).

### Grafana / Tempo query
In a Tempo TraceQL query:
```
{ span.published_at != nil && span.consumed_at != nil }
```
Then compute `consumed_at - published_at` as a derived field in Grafana to get per-span pipeline transit time.

### What this tells you
- Baseline latency under normal load (batch timeout = 5s, so expect 5–15s)
- Latency spikes correlate with Kafka lag or gateway queue buildup
- Useful for SLO: e.g. "99th percentile of transit latency < 30s"

---

## Recommended Grafana Alerts

| Alert | Query | Severity |
|---|---|---|
| Agent refused spans > 0 | `sum(rate(otelcol_receiver_refused_spans{collector_role="agent"}[5m])) > 0` | Critical |
| Agent Kafka queue utilisation > 80% | `otelcol_exporter_queue_size{exporter="kafka",collector_role="agent"} / otelcol_exporter_queue_capacity{exporter="kafka",collector_role="agent"} > 0.8` | Warning |
| Gateway export failures > 0 | `sum(rate(otelcol_exporter_send_failed_spans{collector_role="gateway"}[5m])) > 0` | Critical |
| Gateway memory limiter backpressure > 0 | `sum(rate(otelcol_receiver_refused_spans{collector_role="gateway"}[5m])) > 0` | Critical |
| Kafka consumer lag > 1000 | `sum(kafka_consumergroup_lag{group="otelcol-gateway"}) > 1000` | Warning |
| Gateway queue utilisation > 80% | `otelcol_exporter_queue_size{collector_role="gateway"} / otelcol_exporter_queue_capacity{collector_role="gateway"} > 0.8` | Warning |

---

## Gaps & TODOs

- [ ] **Collector scraping not active** — static scrape jobs in `otel-lgtm-prometheus.yaml` are commented out; or add `prometheus.io/scrape: "true"` pod annotations to both collectors so the annotation-based job picks them up.
- [ ] **Kafka lag monitoring** — requires deploying `kafka-exporter` or enabling Strimzi JMX metrics. Without this, Hop 3 is a black box.
- [ ] **Agent PVC** — agent still uses `emptyDir`; Kafka sending queue is lost on restart. Uncomment the PVC in `otelcol-agent.yaml`.
- [ ] **Agent DaemonSet** — currently Deployment (single pod), so `filelog` only collects logs from one node. Switch to `daemonset` + `volumeClaimTemplates` for full cluster log coverage.
- [ ] **PVC disk alerts** — monitor `kubelet_volume_stats_used_bytes` for the gateway PVC to catch WAL runaway growth before disk pressure kills the pod.
- [ ] **Transit latency dashboard** — `published_at` / `consumed_at` span attributes are already in place; needs a Grafana panel to surface the derived latency.
