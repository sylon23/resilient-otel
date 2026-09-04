#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# Drives redaction-payload-*.json through the otelcol-redaction rig and asserts
# on what the debug exporter printed.
#
#   kubectl --context rancher-desktop apply -f otelcol-redaction-test.yaml
#   ./check-redaction.sh
#
# The master assertion is that the string CANARY appears nowhere in the output.
# Every secret in the payloads contains it and nothing that is meant to survive
# does, so one grep answers "did anything leak". The per-scenario checks below
# exist to say *which* rule broke when it does.
#
# --context is passed explicitly on every call rather than switching contexts,
# so this cannot wander onto an EKS cluster.
# -----------------------------------------------------------------------------
set -uo pipefail

CTX="${CTX:-rancher-desktop}"
NS="${NS:-otel-observability}"
DEPLOY="deploy/otelcol-redaction-collector"
SVC="svc/otelcol-redaction-collector"
LPORT="${LPORT:-14318}"   # not 4318: lgtm is often already forwarded there
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Next to the script, not in $TMPDIR: on macOS that path gets purged, and this
# is the evidence for what the collector actually emitted. Override with OUT=.
OUT="${OUT:-$HERE/redaction-debug.log}"

PASS=0; FAIL=0; GAPS=0
green() { printf '\033[32m%s\033[0m' "$1"; }
red()   { printf '\033[31m%s\033[0m' "$1"; }
yellow(){ printf '\033[33m%s\033[0m' "$1"; }

# absent <label> <fixed-string>  -- must NOT appear in the output
absent() {
  if grep -qF -- "$2" "$OUT"; then
    printf '  %s %s\n' "$(red FAIL)" "$1"
    printf '        leaked: %s\n' "$2"
    grep -nF -- "$2" "$OUT" | head -2 | sed 's/^/          /'
    FAIL=$((FAIL+1))
  else
    printf '  %s %s\n' "$(green PASS)" "$1"; PASS=$((PASS+1))
  fi
}

# present <label> <fixed-string>  -- MUST appear (over-redaction / escaping check)
present() {
  if grep -qF -- "$2" "$OUT"; then
    printf '  %s %s\n' "$(green PASS)" "$1"; PASS=$((PASS+1))
  else
    printf '  %s %s\n' "$(red FAIL)" "$1"
    printf '        expected but missing: %s\n' "$2"
    FAIL=$((FAIL+1))
  fi
}

# gap <label> <fixed-string>  -- known limitation, reported not failed
gap() {
  if grep -qF -- "$2" "$OUT"; then
    printf '  %s %s\n' "$(yellow GAP )" "$1"; GAPS=$((GAPS+1))
  else
    printf '  %s %s (unexpectedly covered)\n' "$(green PASS)" "$1"; PASS=$((PASS+1))
  fi
}

cleanup() { [[ -n "${PF_PID:-}" ]] && kill "$PF_PID" 2>/dev/null; }
trap cleanup EXIT

# --- preflight ---------------------------------------------------------------
echo "==> context: $CTX   namespace: $NS"
if ! kubectl --context "$CTX" get "$DEPLOY" -n "$NS" >/dev/null 2>&1; then
  echo "$(red 'rig not found.') Apply it first:"
  echo "  kubectl --context $CTX apply -f $HERE/otelcol-redaction-test.yaml"
  exit 1
fi

if ! kubectl --context "$CTX" rollout status "$DEPLOY" -n "$NS" --timeout=90s; then
  echo
  echo "$(red 'rig is not ready.') A bad processor config shows up here as a"
  echo "crashloop. Collector output:"
  kubectl --context "$CTX" logs "$DEPLOY" -n "$NS" --tail=40 2>&1 | sed 's/^/  /'
  exit 1
fi

kubectl --context "$CTX" port-forward "$SVC" "$LPORT:4318" -n "$NS" >/dev/null 2>&1 &
PF_PID=$!
for _ in $(seq 1 40); do
  curl -sf -o /dev/null "http://localhost:$LPORT" 2>/dev/null && break
  # a 404/405 from the collector still means the tunnel is up
  curl -s -o /dev/null -w '' "http://localhost:$LPORT" 2>/dev/null && break
  sleep 0.25
done
if ! kill -0 "$PF_PID" 2>/dev/null; then
  echo "$(red 'port-forward died.') Fall back to the nodeport pattern you used"
  echo "for otelcol-agent-nodeport if this keeps happening."
  exit 1
fi

# --- send --------------------------------------------------------------------
START="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
sleep 1   # --since-time has second granularity; do not race it

post() {
  local path="$1" file="$2"
  local code
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST \
    -H 'Content-Type: application/json' \
    --data-binary "@$HERE/$file" \
    "http://localhost:$LPORT/$path")
  if [[ "$code" != "200" ]]; then
    echo "  $(red "POST /$path -> HTTP $code") ($file)"
    curl -s -X POST -H 'Content-Type: application/json' \
      --data-binary "@$HERE/$file" "http://localhost:$LPORT/$path" | head -3 | sed 's/^/    /'
    return 1
  fi
  echo "  sent $file -> /$path"
}

echo "==> sending payloads"
post v1/traces  redaction-payload-traces.json  || exit 1
post v1/logs    redaction-payload-logs.json    || exit 1
post v1/metrics redaction-payload-metrics.json || exit 1

sleep 4
kubectl --context "$CTX" logs "$DEPLOY" -n "$NS" --since-time="$START" > "$OUT" 2>&1
echo "==> captured $(wc -l < "$OUT" | tr -d ' ') lines of debug output to $OUT"

if ! grep -q 'redaction-rig' "$OUT"; then
  echo "$(red 'no test telemetry in the log.') Either the debug exporter is not"
  echo "wired into the pipelines, or the records were dropped. Recent output:"
  tail -30 "$OUT" | sed 's/^/  /'
  exit 1
fi

# --- the master assertion ----------------------------------------------------
echo
echo "== master: nothing containing CANARY may survive =="
absent "no secret of any kind reached the exporter" "CANARY"

# --- per-requirement diagnosis ----------------------------------------------
echo
echo "== 1. authorization / token removal =="
absent "Authorization header value gone"        "CANARYjwtSignature123"
absent "x-amz-security-token gone"              "CANARYamzSecurityToken"
absent "github.token gone"                      "CANARYgithubToken"
absent "resource-level app.secret_token gone"   "CANARY-resource-level-secret"
absent "span-event authorization gone"          "CANARYeventLeak"

echo
echo "== 2. api-key / secret removal =="
absent "x-api-key header gone"                  "CANARYapikey0123456789abcdef"
absent "app.client_secret gone"                 "CANARYclientSecret"
absent "aws.access_key gone"                    "AKIACANARY1234567890"
absent "vault.private_key gone"                 "CANARYprivateKeyBody"
absent "slack token masked by value, not key"   "CANARYslackToken"
absent "metric datapoint api_key gone"          "CANARYmetricApiKey"

echo
echo "== 3. password removal =="
absent "db.user.password gone"                  "CANARYdbPassword"
absent "DSN userinfo password gone"             "CANARYdsnPassword"
absent "DSN password= query param gone"         "CANARYdsnQueryPassword"
absent "password= in log body gone"             "CANARYlogPassword"

echo
echo "== 4. cookie removal =="
absent "request cookie gone"                    "CANARYcookieSid"
absent "response set-cookie gone"               "CANARYsetCookieValue"
absent "cookie attribute on log record gone"    "CANARYlogCookie"

echo
echo "== 5. PAN / CVV detection =="
absent "Visa in free-text attribute masked"     "4111111111111111"
absent "Visa with spaces masked"                "4111 1111 1111 1111"
absent "Verve 19-digit masked"                  "5060000000000000009"
absent "Amex masked"                            "3782 822463 10005"
absent "Mastercard 2-series masked"             "2223000048400011"
absent "Discover masked"                        "6011111111111117"
absent "PAN in SQL literal gone"                "5399000000000008"
# Needs redact_all_types: true. Without it these two leak while the identical
# string value is masked, because blocked_values only inspects strings.
absent "PAN as int masked"                      "Int(4111111111111111)"
absent "PAN as double masked"                   "Double(4111111111111111)"
absent "UnionPay masked"                        "6250000000000004"
absent "Diners Club masked"                     "36120000000004"
absent "JCB masked"                             "3528123456789012"
absent "Maestro masked"                         "5018000000000009"
present "12-digit AWS account id NOT masked"    "482694446005"
# Was a documented GAP. Context-aware detectors close it: the label and the
# digits are matched together, since 3-4 digits alone are indistinguishable.
absent "CVV in free text masked"                "cvv 123"
absent "PIN in free text masked"                "pin 4321"
# Dot-separated compound keys. card[-_]?number did not match payment.card.number
# even though dots are OTel's own separator convention; the class is [._-]? now.
# This value matches no value pattern, so only the key rule can catch it.
absent "dot-separated compound key masked"      "CANARYdottedKeyValue"
# IsValidLuhn distinguishes a real card number from a long lookalike id, which
# is what makes a detection alert actionable rather than noise.
present "Luhn confirms a real PAN"              "dlp.luhn_valid: Bool(true)"
present "Luhn rejects a bad checksum"           "dlp.luhn_valid: Bool(false)"
# Queryable marker for credentials-in-URL, so it can be alerted on and driven
# to zero rather than noticed by eye. Bool(true), not Str(****): the dlp.*
# entry in ignored_key_patterns is what stops the blocklist eating its own
# signal, since "credentials" is itself a blocked word.
present "credentials-in-URL marker queryable"   "dlp.url_credentials: Bool(true)"
absent  "signals not masked by own blocklist"   "dlp.url_credentials: Str(****)"
absent  "signals absent from masked.keys"       "dlp.url_credentials,"

echo
echo "== 6. URL sanitisation =="
absent  "access_token param value gone"         "CANARYaccessTokenParam"
absent  "api_key param value gone"              "CANARYapiKeyParam"
absent  "token param in url.query gone"         "CANARYtokenQueryParam"
absent  "signature param gone"                  "CANARYsigQueryParam"
absent  "userinfo credential gone"              "CANARYp@ssw0rd"
# Masked in place, not deleted: the URL still shows a credential was present,
# and the username survives because it is debug-useful and not the secret.
present "userinfo masked, username kept"        "svcuser:REDACTED@"
present "DSN username kept, password masked"    "appuser:REDACTED@"
# No password means the username IS the credential, so all of it goes. Also
# proves replace_all_patterns reaches a key no rule names (app.repo_url).
absent  "bare-token userinfo gone"              "CANARYrepoToken"
present "bare-token userinfo fully masked"      "//REDACTED@github.com"
absent  "TOK_ in url.path masked"               "CANARYpathToken123"
# Prefixed/suffixed param names. An exact-match alternation missed all three
# and shipped the values; the hybrid substring pattern catches them.
absent  "prefixed param callback_token"         "CANARYcallbackToken"
absent  "prefixed param merchant_secret"       "CANARYmerchantSecret"
absent  "prefixed param x_api_key"             "CANARYxApiKey"
# The other side of substring matching: short ambiguous words stay exact-match,
# or `code` would eat both of these.
present "status_code param survives"            "status_code=200"
present "currency_code param survives"          "currency_code=NGN"
# Map-wide, so a URL under a key nothing enumerates is covered too. Before the
# collapse to replace_all_patterns only url.full/http.url/url.query/http.target
# were scanned, and this one shipped its token in full.
absent  "sensitive param on unenumerated key"   "CANARYcallbackUrlToken"
present "non-sensitive param on that key kept"  "ref=KEEPME"
present "param names kept: access_token"        "access_token=REDACTED"
present "param names kept: api_key"             "api_key=REDACTED"
present "non-sensitive param kept"              "page=2"
present "business reference kept"               "reference=ORD-99"
present "amount kept in http.target"            "amount=5000"
# If the collector's $$ escape did not unwrap, Go writes a literal ${1} here
# instead of expanding the capture group.
absent  "capture group expanded, not literal"   '${1}'

echo
echo "== 7. DB query sanitisation =="
absent  "email literal gone"                    "CANARYada@paystack.co"
present "table identifier users_2024 intact"    "users_2024"
present "numeric literal parameterised"         "LIMIT ?"
present "db.system kept"                        "postgresql"

echo
echo "== 8. sensitive header removal =="
absent  "x-paystack-signature gone"             "CANARYpaystackSignature"
present "content-type kept"                     "application/json"
present "user-agent kept"                       "Mozilla/5.0"

echo
echo "== negative controls: must NOT be over-redacted =="
present "status_code survives (bare 'code' not blocked)" "status_code"
present "messaging.kafka.message.key survives"  "order-42"
present "net.peer.name survives"                "api.paystack.co"
present "metric datapoint service.tier survives" "gold"
present "log body with no secrets untouched"    "35ms"

echo
echo "== log body (redaction processor never sees a body) =="
absent "JWT in log body masked"                 "CANARYlogJwtSig"
absent "TOK_ in log body masked"                "CANARYlogToken"
# The over-broad Maestro range (5[06-9]|6[0-9]) masked any 16-digit run
# starting 5 or 6, which includes nanosecond timestamps. Real BINs now.
present "nanosecond timestamp NOT masked"        "ts=1786000000000000000"
# Luhn net, reinstated with three candidates. Mir 2200-2204 is a real scheme
# absent from the BIN list, so only the checksum can catch it. The second case
# puts a timestamp FIRST, which defeated the single-candidate version.
absent  "unlisted brand caught by Luhn"          "2200000000000004"
present "timestamp-only line left alone"         "ts=1786000000000000000"
# A PAN in a log body was masked silently before this - log bodies are the
# likeliest place a raw card lands and were the one surface with no signal.
present "PAN in log body is signalled"           "dlp.pan_in_body: Bool(true)"

echo
echo "== structured JSON log bodies (the request/response framework) =="
# Keys are quoted in JSON, which defeats the free-text key=value rule. All five
# of these leaked before the JSON-shaped statements were added.
absent  "json header: authorization"             "CANARYjsonBearerToken"
absent  "json header: x-api-key"                 "CANARYjsonApiKey"
absent  "json header: cookie"                    "CANARYjsonCookie"
absent  "json query object: access_token"        "CANARYjsonQueryToken"
absent  "json body: session_id"                  "CANARYjsonSessionId"
absent  "url query inside a json string"         "CANARYurlToken"
absent  "response body: authorization_code"      "CANARYjsonAuthCode"
# Object-valued keys must not match, or "card": { eats the brace and the line
# stops being parseable JSON.
present "json stays parseable: card object"      '"card": {'
present "json cvv masked in place"               '"cvv": "REDACTED"'
present "json pin (numeric value) masked"        '"pin": "REDACTED"'
# Negative controls specific to this shape.
present "json content-type kept"                 '"content-type": "application/json"'
present "json status_code kept"                  '"status_code": 200'
present "json code kept (not an OAuth code)"     '"code": "charge_ok"'
present "json shipping kept (not 'pin')"         '"shipping": "lagos"'
present "json client IP kept (policy)"           '"client": "102.89.34.1"'
present "json email kept (policy)"               "ada@paystack.co"

echo
echo "== a real production log line =="
# Separators in the card pattern were independent per group ([ -]?), so the tail
# of dd.trace_id plus the hyphen plus the head of dd.span_id matched as a
# hyphen-formatted card: [1721208786896622340-9015...] came out [172120878689662****7600].
# That would have broken Datadog trace-log correlation. Separators are now
# all-or-nothing, which is how a real card is actually written.
present "dd.trace_id not mangled"                "1721208786896622340-9015850156125847600"
absent  "prod authorization header masked"       "Bearer xxxxx"
present "prod client IP kept (policy)"           "34.252.160.94"
present "prod endpoint kept"                     "/transaction/charge_authorization"
present "prod classification kept"               '"classification":"auth"'
present "escaped inner json untouched"           "cf-visitor"

echo
echo "-----------------------------------------------------------------"
printf 'passed %s   failed %s   known gaps %s\n' "$(green $PASS)" "$(red $FAIL)" "$(yellow $GAPS)"
echo "full debug output: $OUT"
echo "  grep -n 'redaction.masked.keys' $OUT   # which values were replaced with ****"
# redaction.redacted.keys is not emitted under allow_all_keys: true - a
# blocked_key_patterns hit masks the value and keeps the key rather than
# deleting the attribute. Verified on 0.153.0.
[[ "$FAIL" -eq 0 ]]
