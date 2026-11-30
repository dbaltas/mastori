#!/usr/bin/env bash
# Randomized benchmark protocol (review 2026-11-24, 05 §6 / H7): the 11-22/23
# sessions ran configs in ascending order, N=1, 30s windows, no warmup, no
# restarts. This script runs the fix: a shuffled list of rate configs and
# repetitions, a discarded warmup per run, and a Redis flush between runs,
# recording the executed order so results stay attributable.
#
# Engine restarts are opt-in since 2026-11-30: prefix caching is pinned OFF
# at the engine (vllm-server.yaml), so cross-run prefix/KV contamination is
# gone and the between-config restart (weights re-copy + engine init, ~3-5
# min) is not needed. Set RESTART_ENGINE=1 to restore it (H7 strict mode).
#
# Usage: EXPERIMENT=20261124-randomized-protocol-pilot scripts/randomized-protocol.sh
#
# Env overrides: RATES="5 10 20 40" REPS=3 RUN_DURATION=2m WARMUP=30s
#                ORDER_SEED=42 WORKLOAD=short MAX_TOKENS=256
#                RESTART_ENGINE=1 restarts the engine before the first rep
#                of each rate (weights reload, ~3-5 min per rate).
set -euo pipefail

EXPERIMENT="${EXPERIMENT:?set EXPERIMENT=<name>, e.g. 20261124-randomized-protocol-pilot}"
RATES="${RATES:-5 10 20 40}"
REPS="${REPS:-3}"
RUN_DURATION="${RUN_DURATION:-2m}"
WARMUP="${WARMUP:-30s}"
ORDER_SEED="${ORDER_SEED:-42}"
WORKLOAD="${WORKLOAD:-short}"
MAX_TOKENS="${MAX_TOKENS:-256}"
RESTART_ENGINE="${RESTART_ENGINE:-0}"

# Append-mode: repeated invocations with the same EXPERIMENT accumulate
# reps in one order file (a second set should re-shuffle via ORDER_SEED).
exp_dir="benchmark/results/${EXPERIMENT}"
mkdir -p "$exp_dir"
order_file="$exp_dir/order.txt"
if [ ! -f "$order_file" ]; then
  {
    echo "# randomized protocol — $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
    echo "# rates=[$RATES] reps=$REPS duration=$RUN_DURATION warmup=$WARMUP order_seed=$ORDER_SEED workload=$WORKLOAD max_tokens=$MAX_TOKENS"
  } > "$order_file"
fi

# Build the (rate, rep) schedule and shuffle it with a recorded seed: random
# execution order (H7) but reproducible after the fact.
schedule=$(python3 - "$ORDER_SEED" "$REPS" $RATES <<'PY'
import random, sys
seed, reps, rates = int(sys.argv[1]), int(sys.argv[2]), [int(r) for r in sys.argv[3:]]
items = [(r, rep) for r in rates for rep in range(1, reps + 1)]
random.Random(seed).shuffle(items)
for r, rep in items:
    print(r, rep)
PY
)

# Read the schedule line-by-line: a plain `for entry in $schedule` word-splits
# "15 1" into two tokens, turning each rep into a phantom rate run (rates
# "1".."reps" appear in the order file — seen 2026-11-30, run 1).
echo "$schedule" | while read -r rate rep; do
  [ -n "$rate" ] || continue
  echo "=== run: rate=$rate rep=$rep ($(date -u '+%H:%M:%S'))"

  make redis-flush

  # Engine restart before the first rep of each rate, opt-in (default off
  # since 2026-11-30: prefix caching is pinned off, no cross-run state).
  if [ "$RESTART_ENGINE" = "1" ] && ! grep -q "rate=$rate " "$order_file"; then
    echo "--- restarting vllm engine (first rep of rate $rate)"
    kubectl -n mastori rollout restart deployment/vllm deployment/vllmworker
    kubectl -n mastori rollout status deployment/vllm --timeout=10m
    kubectl -n mastori rollout status deployment/vllmworker --timeout=10m
  fi

  make aws-run-traffic \
    EXPERIMENT="$EXPERIMENT" \
    TRAFFIC_WORKLOAD="$WORKLOAD" \
    TRAFFIC_RATE="$rate" \
    TRAFFIC_DURATION="$RUN_DURATION" \
    TRAFFIC_WARMUP="$WARMUP" \
    TRAFFIC_MAX_TOKENS="$MAX_TOKENS" \
    TRAFFIC_IGNORE_EOS=true \
    TRAFFIC_EXPECTED_WORKERS=1 \
    TRAFFIC_MAX_INFLIGHT=3000

  runid=$(make cluster-traffic-results | tail -1 | sed -n 's|.*cluster/\([0-9A-Za-z-]*\)\.jsonl.*|\1|p')
  echo "$(date -u '+%Y-%m-%dT%H:%M:%SZ') rate=$rate rep=$rep run_id=$runid" >> "$order_file"
  echo "--- done: rate=$rate rep=$rep run_id=$runid"
done

echo "=== protocol complete"
cat "$order_file"
