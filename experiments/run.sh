#!/usr/bin/env bash
# Runs the experiments and writes experiments/results/<name>.md.
#
#   bash experiments/run.sh                 # everything
#   bash experiments/run.sh strategies k6   # a subset
#
# Needs the local stack (make up) and Docker for the k6 runs. Names:
# strategies overshoot limiter fallback littles latency concurrency k6.
set -euo pipefail
cd "$(dirname "$0")/.."

export DATABASE_URL="${DATABASE_URL:-postgres://gateway:gateway@127.0.0.1:5432/gateway?sslmode=disable}"
export REDIS_URL="${REDIS_URL:-redis://127.0.0.1:6379/0}"
export TOXIPROXY_URL="${TOXIPROXY_URL:-http://127.0.0.1:8474}"
export TOXIPROXY_REDIS_ADDR="${TOXIPROXY_REDIS_ADDR:-127.0.0.1:26379}"
K6_IMAGE="grafana/k6:0.54.0"
RESULTS=experiments/results
mkdir -p "$RESULTS"

want=("$@")
[ ${#want[@]} -eq 0 ] && want=(strategies overshoot limiter fallback littles latency concurrency k6)
has() { local x; for x in "${want[@]}"; do [ "$x" = "$1" ] && return 0; done; return 1; }

# In-process experiments: each program prints its own results file.
for name in strategies overshoot limiter fallback littles; do
  if has "$name"; then
    echo "== $name" >&2
    go run "./experiments/cmd/$name" > "$RESULTS/$name.md"
  fi
done

if ! has latency && ! has concurrency && ! has k6; then exit 0; fi

# Binary experiments: run cmd/fakeprovider and cmd/gateway on loopback.
BIN="$(mktemp -d)"
EXE=""
case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) EXE=".exe" ;; esac
pids=()
cleanup() { for p in "${pids[@]}"; do kill "$p" 2>/dev/null || true; done; }
trap cleanup EXIT
for c in gateway fakeprovider gateway-admin; do go build -o "$BIN/$c$EXE" "./cmd/$c"; done

"$BIN/fakeprovider$EXE" -addr 127.0.0.1:9100 -latency 20ms -tokens-per-sec 200 2> "$BIN/fake.log" & pids+=($!)
"$BIN/fakeprovider$EXE" -addr 127.0.0.1:9101 -tokens-per-sec 1 2> "$BIN/fake-slow.log" & pids+=($!)
cat > "$BIN/deployments.yaml" <<EOF
deployments:
  - {name: fake, adapter: openai, base_url: "http://127.0.0.1:9100", model: gpt-small, weight: 1, price_in: 150, price_out: 600, max_context: 16000}
  - {name: fake-slow, adapter: openai, base_url: "http://127.0.0.1:9101", model: gpt-slow, weight: 1, price_in: 150, price_out: 600, max_context: 16000}
EOF
KEY="$("$BIN/gateway-admin$EXE" create-tenant -id "xp-$(date +%s)" -budget 1000000000000000 -rpm 100000000)"
GATEWAY_LISTEN=127.0.0.1:8080 DEPLOYMENTS="$BIN/deployments.yaml" ADMIN_TOKEN="xp-$RANDOM" \
  "$BIN/gateway$EXE" 2> "$BIN/gateway.log" & pids+=($!)
for _ in $(seq 50); do curl -sf http://127.0.0.1:8080/healthz > /dev/null && break; sleep 0.2; done
curl -sf http://127.0.0.1:8080/healthz > /dev/null || { cat "$BIN/gateway.log" >&2; exit 1; }

if has latency; then
  echo "== latency" >&2
  GATEWAY_KEY="$KEY" go run ./experiments/cmd/latency > "$RESULTS/latency.md"
fi

if has concurrency; then
  echo "== concurrency" >&2
  GATEWAY_KEY="$KEY" go run ./experiments/cmd/concurrency > "$RESULTS/concurrency.md"
fi

if has k6; then
  HOSTDIR="$(pwd -W 2>/dev/null || pwd)"
  k6() { # k6 <script> <results file> [extra docker args...]
    local script="$1" out="$2"; shift 2
    local cmd="docker run --rm $K6_IMAGE run experiments/k6/$script"
    echo "== k6 $script" >&2
    MSYS_NO_PATHCONV=1 docker run --rm --add-host host.docker.internal:host-gateway \
      -v "$HOSTDIR/experiments/k6:/scripts:ro" -v "$HOSTDIR/$RESULTS:/out" \
      -e DIRECT=http://host.docker.internal:9100 -e GATEWAY=http://host.docker.internal:8080 -e KEY="$KEY" \
      -e HEADER="$(go run ./experiments/cmd/header "$cmd")" -e OUT="/out/$out" "$@" \
      "$K6_IMAGE" run --quiet --no-color "/scripts/$script" >&2
  }
  k6 latency.js latency-k6.md
  k6 concurrency.js concurrency-k6.md
fi
