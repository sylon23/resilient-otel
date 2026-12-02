# Profiling alternatives — resilient-otel

Filtering and buffering options for the eBPF profiler, and the decision taken.
First written 2026-11-04; decision recorded 2026-12-02 against
`otelcol-ebpf-profiler` 0.164.0, contrib 0.164.0 (profiles collector), gateway
contrib 0.153.0, agent contrib 0.141.0, Pyroscope 2.4.4 (inside `grafana/otel-lgtm` 0.41.2).

The lab replicates the intended production setup, so choices are made for
production, not for lab convenience.

## Decision (2026-12-02)

Profiles get their own collector, `otelcol-profiles`, between the profiler and
Pyroscope. It filters (§3, option d) and buffers on disk (§4).

```
otelcol-profiler (DaemonSet, per node)
   │ OTLP gRPC
   ▼
otelcol-profiles (StatefulSet, 2 replicas, contrib)
   memory_limiter → filter/profiles → otlp_grpc + persistent sending_queue
   │ OTLP gRPC
   ▼
Pyroscope (lgtm:4040)
```

Why separate from traces, metrics and logs: profiling runs in its own collector
so it can't affect the trace, metric and log pipeline. Its components are still
at development stage, and its data behaves differently: batches are much
larger, and losing a few minutes is acceptable. Keeping it separate means a
profiling crash, a burst of profiles or an upgrade can only cost us profiles,
never traces.

## Transition

| Date | Setup | Why |
|---|---|---|
| 2026-11-04 | Profiler → Pyroscope directly; noise filtered in Grafana; no buffering | Simplest working path; profile loss judged tolerable |
| 2026-12-01 | Same | Exposed the costs: 2 batches dropped while Pyroscope started, 4 of 71 services were apps, Pyroscope history lost on pod replacement (`emptyDir`) |
| 2026-12-02 | Profiler → `otelcol-profiles` → Pyroscope | Lab now treated as the production design: isolate profiles from the trace pipeline, drop noise before storage, survive backend restarts |

The second hop was needed because the profiler's distribution can do neither
job: it has no processor that can drop data and no `file_storage` extension
for a disk queue. Both are in contrib, which doesn't ship the eBPF receiver.

## Verified 2026-12-02

- **Filter**: CPU recorded per minute before → after the switch (15:41):
  `containerd-shim-*` 1–2s → 0s, `k3s` 6–8s → 0s, `cpu-lab` steady at
  ~30s (0.5 cores). Replica 0 dropped 12,262 profiles in the first 4 minutes.
  Pyroscope's label-value lookup still listed shim names for a while: it
  returns names from storage blocks overlapping the window, so check CPU per
  minute, not the service list.
- **Buffer**: `lgtm` scaled to 0 at 15:46:08 and back at 15:47:14. The queue
  rose to 14 batches, drained to 0 by 15:47:50, with retries and no drops.
  `cpu-lab` per minute: 15:46 = 28.2s, 15:47 = 30.2s, no gap.
- **Pyroscope storage**: data from before the `lgtm` replacement survived on
  the PVC.
- All traffic goes to replica 0: one profiler pod holds one gRPC connection.
  Replica 1 is a standby.

## Current state

- `otelcol-profiler.yaml`: eBPF profiler DaemonSet. `profiling` receiver at
  19 Hz with the `offcpu` probe, `memory_limiter`, `k8s_attributes` on
  `container.id`, `otlp_grpc` → `otelcol-profiles-collector:4317`.
- `otelcol-profiles.yaml`: StatefulSet, 2 replicas, a 2Gi PVC each from
  `volumeClaimTemplates`. `otlp` receiver → `memory_limiter` →
  `filter/profiles` → `otlp_grpc` → Pyroscope with a `file_storage`-backed
  `sending_queue` (1000 requests) and 10 min of retries. Gate
  `+service.profilesSupport` on this collector only; the gateway is untouched.
- Validated with the contrib binary's `validate` and a local start before
  applying; applied and verified 2026-12-02 (above).

## 1. What the profiler gives, and what it doesn't

- CPU stacks (`process_cpu`) for every process on the node.
- Off-CPU time (`off_cpu`) from the `offcpu` probe: kernel frames only for
  Node, so it shows how a process waits, not where in the code.
- The `pyroscope` service with memory / goroutine / block / mutex profiles is
  Pyroscope profiling itself through its Go SDK (`pyroscope_spy="gospy"`).
- Memory profiles for the apps need in-process profiling (a Pyroscope SDK,
  Java agent, or Go `pprof` scraped by Alloy).

## 2. The noise

The profiler samples every process on the node. Of 71 `service_name`s in the
first hour, 4 were the apps (`api-gateway`, `checkout-service`, `frontend`,
`product-service`). The rest:

- 35 × `containerd-shim-<id>`: one runtime helper per pod sandbox, mostly idle.
- Host processes (`k3s`, `containerd`, `lima-guestagent`, `dockerd`, `sshd`)
  with no `k8s.namespace.name`.
- Pods outside the apps (lgtm components, cert-manager, operator).

**Pyroscope query trap:** `LabelNames` hides dotted attribute names. Query them
with a quoted name: `{"k8s.namespace.name"="obsv-ecommerce"}`.

## 3. Where to filter

The profiler's receiver has no process, namespace or cgroup selection; the
nearest settings (`filter_min_process_age`, `probabilistic_*`) don't target
noise. Its distribution has no processor that can drop data, and contrib
doesn't ship the eBPF receiver, so filtering needs a second hop or a custom build.

| Option | Hop count | Cost |
|---|---|---|
| a. Grafana query only | 0 | Noise still stored; hides rather than drops |
| b. Pyroscope `ingestion_relabeling_rules` | 0 | Filters only, no buffering; dotted label names untested |
| c. Gateway (`otlp` receiver + `filter/profiles`) | +1 | Profiles share the gateway's memory limit and failure domain with traces |
| **d. Dedicated profiles collector (chosen)** | +1 | One more collector to run |
| e. Custom OCB build (eBPF receiver + `filter`) | 0 | Image and registry to maintain |

Filter in `otelcol-profiles` (`profile_conditions`, OR'ed, match = drop):

- `k8s.namespace.name == nil`: host processes
- `kube-system`, `cert-manager`, `opentelemetry-operator-system`

`otel-observability` and `kafka` are kept: they are this pipeline's own
components and worth profiling.

## 4. How much buffering

Profiles tolerate loss better than the other signals: a flame graph aggregates
thousands of samples, so a gap reduces precision for that window rather than
changing the picture. The case for buffering is incidents, when the backend is
most likely to be under pressure. On 2026-12-01 the profiler dropped two
batches while Pyroscope was starting.

| Option | Survives | Cost |
|---|---|---|
| Direct, no queue (before 2026-12-02) | nothing | — |
| Direct + in-memory queue on the profiler | short outages, not a pod restart (distro has no `file_storage`) | negligible |
| **Profiles collector + persistent queue (chosen)** | Pyroscope restarts and outages up to the 10 min retry window; collector restarts | a PVC per replica |

Not covered: a profiler restart itself (e.g. a config change) leaves a gap of a
few seconds, as at 15:41 on 2026-12-02.
| Profiler → agent → Kafka → gateway | as the other signals | profile batches vs Kafka's ~1 MB message limit; development-stage Kafka profiles support; gate on three collectors |

## Production notes

- Pyroscope runs as its own service with object storage, not inside the
  all-in-one `lgtm` image.
- The profiler DaemonSet is privileged with `hostPID`; it needs a security review.
- Measure the `offcpu` probe's overhead (`threshold: 0.1`) on real workloads
  before enabling it everywhere.
- The namespace drop list comes from the platform team's list of system namespaces.
- gRPC connections are long-lived, so each profiler pod sticks to one
  `otelcol-profiles` replica. Fine at small node counts; revisit for large clusters.

## Open items

- Set `service.name` for pods that land as `unknown_service:<exe>`.
- Alert on `otelcol_exporter_queue_size` and `otelcol_exporter_send_failed_profiles`
  for `collector_role="profiles"`.
