#!/usr/bin/env bash
set -euo pipefail
names=.github/process-level-tests.txt
root="$RUNNER_TEMP/bisect-rate"
mkdir -p "$root"
printf 'runner=%s\nclass=tp04-seaweed-block\nhead=%s\nproduct_pin=%s\n' "$RUNNER_NAME" "$(git rev-parse HEAD)" "$BISECT_PRODUCT_PIN" > "$root/provenance.txt"
go version >> "$root/provenance.txt"
git diff --exit-code "$BISECT_PRODUCT_PIN" HEAD -- . ':!.github'
python3 -I .github/scripts/shard-named-tests.py "$names" .github/process-level-seconds.txt 4 "$root/shards"
for round in 1 2 3 4 5; do
  dir="$root/round-$round"
  mkdir -p "$dir"
  pids=()
  for shard in 1 2 3 4; do
    mkdir -p "$dir/tmp-$shard" "$dir/logs-$shard"
    SWBLOCK_TEST_PORT_SHARD=$shard SWBLOCK_TEST_PORT_SHARDS=4 TMPDIR="$dir/tmp-$shard" SWBLOCK_TEST_LOG_DIR="$dir/logs-$shard" \
      bash .github/scripts/run-named-tests.sh "$SWBLOCK_TEST_BINS/blockvolume.test" "$root/shards/$shard.txt" \
      "$dir/$shard.json" "$dir/$shard.status" "$TEST_TIMEOUT" cmd/blockvolume > "$dir/$shard.log" 2>&1 &
    pids+=("$!")
  done
  for pid in "${pids[@]}"; do wait "$pid" || true; done
  for shard in 1 2 3 4; do sed "s/^/[round $round shard $shard] /" "$dir/$shard.log"; done
  cat "$dir"/*.status > "$dir/all.status"
  python3 -I .github/scripts/required-tests-check.py --status "$dir/all.status" "$names" "$dir"/*.json > "$dir/check.txt" 2>&1 || true
  cat "$dir/check.txt"
done
python3 -I .github/scripts/bisect-rate-results.py "$names" "$root"
