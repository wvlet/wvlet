#!/usr/bin/env bash
# Runs the checks of the Quint specs, and fails unless each ends as expected.
#   formal/quint/check.sh [pattern]     only the checks whose "module property" matches
#   JOBS=5 WORKERS=4 HEAP=4G            checks at once, and TLC threads and heap of each
# Needs Node.js and Java 21+. Quint, its downloads, and the logs go to target/quint.
set -euo pipefail

QUINT_VERSION=0.35.1
SPEC="$(cd "$(dirname "$0")" && pwd)/ClusterLifecycle.qnt"
OUT="$(cd "$(dirname "$0")/../.." && pwd)/target/quint"

# module, kind, property, expected: ok or violation. The longest check starts first
CHECKS='
Faults             temporal  queryEnds     ok
Restart            temporal  queryEnds     ok
RestartWithout3950 temporal  queryEnds     violation
NoWorkers          temporal  queryEnds     ok
LostLeases         temporal  queryEnds     ok
LostLeaseForgotten temporal  queryEnds     violation
WaitsForGoneWorker temporal  queryEnds     violation
Restart            invariant safe          ok
RestartWithout3950 invariant safe          ok
Faults             invariant safe          ok
NoWorkers          invariant safe          ok
LostLeases         invariant safe          ok
LostLeaseForgotten invariant safe          ok
WaitsForGoneWorker invariant safe          ok
Restart            invariant neverFinishes violation
Restart            invariant neverResumes  violation
NoWorkers          invariant neverFails    violation
'

mkdir -p "$OUT/logs"
cd "$OUT"
export QUINT_HOME="$OUT/home"
QUINT="$OUT/node_modules/.bin/quint"
if [ "$("$QUINT" --version 2>/dev/null)" != "$QUINT_VERSION" ]; then
  [ -f package.json ] || echo '{"private":true}' > package.json
  npm install --silent --save-exact --ignore-scripts "@informalsystems/quint@$QUINT_VERSION"
fi
echo "{\"maxHeap\":\"-Xmx${HEAP:-4G}\",\"stackSize\":\"-Xss64m\",\"workers\":${WORKERS:-4}}" > tlc.json
"$QUINT" typecheck "$SPEC" > /dev/null

check() {
  local port=$1 module=$2 kind=$3 property=$4 expected=$5 log="logs/$2-$4.txt" start=$SECONDS found
  "$QUINT" verify --backend=tlc --verbosity=3 --tlc-config=tlc.json --main="$module" \
    "--$kind=$property" --server-endpoint="localhost:$port" "$SPEC" > "$log" 2>&1 < /dev/null || true
  if grep -q '^\[ok\]' "$log"; then found=ok
  elif grep -q '^\[violation\]' "$log"; then found=violation
  else found=error; fi
  local states
  states=$(grep -oE '[0-9,]+ distinct states found' "$log" | tail -1 || true)
  local result=pass
  [ "$found" = "$expected" ] || result=FAIL
  printf '%s %-18s %-13s %-9s (expected %s) %4ds  %s\n' \
    "$result" "$module" "$property" "$found" "$expected" $((SECONDS - start)) "$states"
  [ $result = pass ]
}

# The first run downloads Apalache, which Quint translates specs to TLA+ with
if ! ls home/apalache-dist-*/apalache/lib/apalache.jar > /dev/null 2>&1; then
  check 8940 LostLeaseForgotten invariant safe ok
fi

failed=0
port=8950
pids=()
while read -r module kind property expected; do
  [ -n "$module" ] || continue
  [[ "$module $property" == *${1:-}* ]] || continue
  while [ "$(jobs -rp | wc -l)" -ge "${JOBS:-5}" ]; do sleep 0.2; done
  port=$((port + 1))
  check $port "$module" "$kind" "$property" "$expected" &
  pids+=($!)
done <<< "$CHECKS"
for p in ${pids[@]+"${pids[@]}"}; do wait "$p" || failed=1; done
if [ $port = 8950 ]; then
  echo "No check matches: $1" >&2
  exit 2
fi
exit $failed
