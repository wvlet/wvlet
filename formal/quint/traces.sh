#!/usr/bin/env bash
# Replays random traces of the Quint specs on the Lean models that share their steps, and fails
# when they disagree, or when the traces miss a kind of step.
#   TRACES=60 STEPS=80 SEED=1 formal/quint/traces.sh
# Needs Node.js and elan. Quint and the traces go to target/quint.
set -euo pipefail
. "$(dirname "$0")/install.sh"

# spec, module, expected: agree, or disagree for a module that breaks a rule Lean has
TRACED='
ClusterLifecycle Restart        agree
ClusterLifecycle Faults         agree
ClusterLifecycle NoWorkers      agree
ClusterLifecycle LastCommitWins disagree
FlowRuns         RunDies        agree
FlowRuns         RunStalls      agree
FlowRuns         RunFaults      agree
FlowRuns         RunFails       agree
FlowRuns         StaleSaves     disagree
JobPools         PoolLosses     agree
JobPools         PoolRepeats    agree
JobPools         PoolDeaths     agree
JobPools         PoolCancels    agree
JobPools         PoolFaults     agree
JobPools         AnyProcessStarts disagree
OltpFailover     TwoWriters     agree
OltpFailover     ThreeWriters   agree
OltpFailover     LateDeaths     agree
OltpFailover     LateLostDisk   agree
OltpFailover     NoPromise      disagree
OltpFailover     AdmitsWithoutClaim disagree
'

(cd "$SPECS/.." && lake build --wfail quint-traces > "$OUT/lean.txt" 2>&1) || { cat "$OUT/lean.txt"; exit 1; }
REPLAY="$SPECS/../.lake/build/bin/quint-traces"
rm -rf traces
mkdir traces

pids=()
while read -r spec module expected; do
  [ -n "$spec" ] || continue
  mkdir -p "traces/$spec-$expected"
  "$QUINT" run --mbt --backend=typescript --no-invariant --main="$module" --seed="${SEED:-1}" \
    --max-steps="${STEPS:-80}" --n-traces="${TRACES:-60}" --max-samples="${TRACES:-60}" \
    --out-itf="traces/$spec-$expected/$module-{seq}.itf.json" "$SPECS/$spec.qnt" \
    > "traces/$module.txt" 2>&1 < /dev/null &
  pids+=($!)
done <<< "$TRACED"
for p in "${pids[@]}"; do wait "$p" || { cat traces/*.txt; exit 1; }; done

failed=0
for dir in traces/*-agree; do
  spec=$(basename "$dir" -agree)
  "$REPLAY" "$spec" "$dir"/*.json || failed=1
done
for dir in traces/*-disagree; do
  spec=$(basename "$dir" -disagree)
  "$REPLAY" "$spec" "$dir"/*.json > traces/refused.txt 2>&1 || true
  # Not for another reason, such as a trace that can't be read
  if grep -q "^DISAGREE .*, and Lean doesn't" traces/refused.txt; then echo "$spec: Lean refuses the broken variant, as expected"
  else echo "$spec: Lean must refuse the broken variant:"; cat traces/refused.txt; failed=1; fi
done
exit $failed
