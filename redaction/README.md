# Sensitive-data redaction for the OTel pipeline

Isolated rig: `otlp -> transforms -> redaction -> debug`, no Kafka and no
gateway, so iterating on a regex is apply + curl + logs rather than a trip
through Kafka and Tempo. Does not touch `otelcol-agent` or `otelcol-gateway`.

## Run

    kubectl --context rancher-desktop apply -f otelcol-redaction-lean.yaml
    ./check-redaction.sh

Current state: **79 passed, 0 failed, 1 known gap.** Covers traces, logs and
metrics on contrib 0.153.0 — the version pinned in helmfiles-infra, not the
0.141.0 the lab agent runs.

## Files

| file | what it is |
|---|---|
| `otelcol-redaction-lean.yaml` | the config to read and to port. Lean comments. |
| `otelcol-redaction-test.yaml` | byte-identical config, full rationale in comments. Consult when asking "why is this regex like that". |
| `check-redaction.sh` | sends the payloads, asserts on the debug output, exits non-zero on failure. |
| `redaction-payload-*.json` | crafted OTLP for traces / logs / metrics. Every secret contains `CANARY`; nothing meant to survive does. |
| `redaction-debug.log` | last run's raw collector output. Overwritten each run. Contains only `CANARY` placeholders, no real secrets. |

Both YAMLs declare `metadata.name: otelcol-redaction`, so whichever is applied
last wins.

## How the assertions work

The master check is that `CANARY` appears nowhere in the output — one grep
answers "did anything leak". The per-scenario checks exist to say *which* rule
broke. Five negative controls assert the rules do **not** over-redact
(`status_code`, `messaging.kafka.message.key`, `users_2024`, a 12-digit AWS
account id, `currency_code`).

Proof-of-arrival matters: nearly every check is "this secret is absent", which a
*dropped* record satisfies too. The script asserts the telemetry actually
arrived before running any absence check.

## Known gap

A checksum-valid card whose BIN is on no list, inside a log body. The generic
Luhn fallback that caught it was removed on review: it masked every long digit
run once any one validated, so a card plus a timestamp on the same line took the
timestamp too. OTTL cannot validate and mask each candidate independently.
Reported as a `GAP` line rather than deleted, so it is not mistaken for coverage.

## Possible future improvements

Borrowings from the logstash `secretMasking` / `cardMasking` filters, tried in
the rig and reverted. Each needs a question answered before it earns its place:

- **`key_` prefixed credentials.** A value like `key_abc123` under an innocuous
  key (`app.merchant_ref`) is caught by nothing here — no key pattern matches
  the key, no value pattern matches the value. Logstash masks `key_*`, so it is
  presumably a credential prefix. Needs confirming that `key_` is never a cache
  key, feature flag or config name, or this masks those too.
- **`bananas` auth scheme.** Logstash masks it alongside bearer. Mostly
  redundant here: a realistic `authorization` header is already masked by key,
  so this only covers an auth-scheme string under a non-sensitive key.
- **Partial masking**, e.g. `sk_live_xxxxx` keeping the first 10 and last 5, or
  first6/last4 for PANs. Matches the house style and reads better in Datadog,
  and first6/last4 is PCI-permitted. Requires moving card masking out of
  `blocked_values` into OTTL, since only OTTL can do capture-preserving
  replacement - which gives up the `redaction.masked.keys` signal for cards.

Rejected on measurement: a **truncated-PAN flag** (9-12 digits with a card
prefix). Fires on 8 of 11 realistic numeric ids including a 12-digit AWS account
id, so it carries no information and costs an attribute on most records.

## Not done yet

Nothing is ported to helmfiles-infra. On port: `error_mode: propagate` ->
`ignore`, and hoist the card regex into a gotmpl variable — it appears in two
places here and drifted once already, which shipped a UnionPay number in a span
name.

CPU under load is unmeasured. Five decisions are still open (query-param model,
opaque URL path segments, `db_sanitizer`, which collectors, canary routing) plus
a sixth from review: whether BVN/NIN/IBAN/expiry masking is policy or over-reach.
