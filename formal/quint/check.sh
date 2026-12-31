#!/usr/bin/env bash
# Runs the checks of the Quint specs, and fails unless each ends as expected.
#   formal/quint/check.sh [pattern]     only the checks whose "spec module property" matches
#   SIZE=small                          leave out the large ones, which run once a day in CI
#   JOBS=5 WORKERS=4 HEAP=4G            checks at once, and TLC threads and heap of each
# Needs Node.js and Java 21+. Quint, its downloads, and the logs go to target/quint.
set -euo pipefail
. "$(dirname "$0")/install.sh"

# spec, module, kind, property, expected (ok or violation), size. The longest check starts first
CHECKS='
ClusterLifecycle Faults             temporal  queryEnds     ok        large
ClusterLifecycle Restart            temporal  queryEnds     ok        small
ClusterLifecycle RestartWithout3950 temporal  queryEnds     violation small
ClusterLifecycle NoWorkers          temporal  queryEnds     ok        small
ClusterLifecycle LostLeases         temporal  queryEnds     ok        small
ClusterLifecycle LostLeaseForgotten temporal  queryEnds     violation small
ClusterLifecycle WaitsForGoneWorker temporal  queryEnds     violation small
ClusterLifecycle Restart            invariant safe          ok        small
ClusterLifecycle RestartWithout3950 invariant safe          ok        small
ClusterLifecycle Faults             invariant safe          ok        large
ClusterLifecycle NoWorkers          invariant safe          ok        small
ClusterLifecycle LostLeases         invariant safe          ok        small
ClusterLifecycle LostLeaseForgotten invariant safe          ok        small
ClusterLifecycle WaitsForGoneWorker invariant safe          ok        small
ClusterLifecycle Restart            invariant neverFinishes violation small
ClusterLifecycle Restart            invariant neverResumes  violation small
ClusterLifecycle NoWorkers          invariant neverFails    violation small
FlowRuns RunFaults            temporal  runEnds        ok        large
FlowRuns RunDies              temporal  runEnds        ok        small
FlowRuns RunStalls            temporal  runEnds        ok        small
FlowRuns RunFaults            invariant safe           ok        large
FlowRuns RunDies              invariant safe           ok        small
FlowRuns RunStalls            invariant safe           ok        small
FlowRuns RunStalls            temporal  successStays   ok        small
FlowRuns StaleSaves           temporal  successStays   violation small
FlowRuns RunFails             invariant safe           ok        small
FlowRuns RunFails             temporal  successStays   ok        small
FlowRuns RunDies              temporal  successStays   ok        small
FlowRuns RunDies              temporal  runEndsAlone   violation small
FlowRuns RestartIsSkipped     invariant safe           violation small
FlowRuns RestartMakesRequests invariant safe           violation small
FlowRuns ResumeMakesRequests  invariant safe           violation small
FlowRuns NoRequests           invariant safe           violation small
FlowRuns RunDies              invariant neverSucceeds  violation small
FlowRuns RunStalls            invariant neverReplaced  violation small
FlowRuns RunStalls            invariant neverRace      violation small
Build    BuildFaults          invariant safe           ok        small
Build    LateWriteCommits     invariant safe           violation small
Build    LateSaveReplaces     invariant safe           violation small
Build    BuildFaults          invariant historyIsTrue  ok        small
Build    RecordsBeforePublish invariant historyIsTrue  violation small
Build    BuildFaults          invariant neverPublishes violation small
Build    BuildFaults          invariant neverLate      violation small
JobPools PoolLosses           temporal  tasksEnd       ok        small
JobPools PoolRepeats          temporal  tasksEnd       ok        small
JobPools PoolDeaths           temporal  tasksEnd       ok        small
JobPools PoolCancels          temporal  tasksEnd       ok        small
JobPools PoolLambda           temporal  tasksEnd       ok        small
JobPools PoolLosses           invariant safe           ok        small
JobPools PoolRepeats          invariant safe           ok        small
JobPools PoolDeaths           invariant safe           ok        small
JobPools PoolCancels          invariant safe           ok        small
JobPools PoolLambda           invariant safe           ok        small
JobPools PoolFaults           invariant safe           ok        large
JobPools NoDeadline           temporal  tasksEnd       violation small
JobPools AnyProcessStarts     invariant safe           violation small
JobPools RefusedEndsTask      invariant safe           violation small
JobPools StopsRunning         invariant safe           violation small
JobPools PoolLosses           invariant neverFinish    violation small
JobPools PoolDeaths           invariant neverOutlives  violation small
JobPools PoolLosses           invariant neverLate      violation small
OltpFailover TwoWriters       temporal  commitsEnd     ok        small
OltpFailover TwoWriters       invariant safe           ok        small
OltpFailover ThreeWriters     invariant safe           ok        large
OltpFailover NoPromise        invariant safe           violation small
OltpFailover ReadsBeforeSync  invariant safe           violation small
OltpFailover OldReadsPass     invariant safe           violation small
OltpFailover AnswersBeforeSync invariant safe           violation small
OltpFailover LongestLogWins   invariant safe           violation large
OltpFailover LostDisk         temporal  commitsEnd     ok        small
OltpFailover LostDisk         invariant safe           ok        small
OltpFailover LostDisks        invariant safe           ok        large
OltpFailover EmptyNodeAnswers invariant safe           violation small
OltpFailover HolesPass        invariant safe           violation small
OltpFailover AdmitsWithoutClaim invariant safe         violation small
OltpFailover LostDisk         invariant neverNeedsNew  violation small
OltpFailover TwoWriters       invariant neverAllCommit violation small
OltpFailover TwoWriters       invariant neverTwoOpen   violation small
OltpFailover TwoWriters       invariant neverRevives   violation small
OltpSharedStore Shared          invariant safe           ok        small
OltpSharedStore SharedThree     invariant safe           ok        large
OltpSharedStore DeletesNewer    invariant safe           violation small
OltpSharedStore TakesFreeNumber invariant safe           violation small
OltpSharedStore DeletesBeforeClaim invariant safe        violation small
OltpSharedStore Large           invariant safe           ok        small
OltpSharedStore LargeTwo        invariant safe           ok        large
OltpSharedStore ForgetsUnanswered invariant safe         violation small
OltpSharedStore ForgetsLog      invariant safe           violation small
OltpSharedStore Large           invariant neverLateAnswer violation small
OltpSharedStore Shared          invariant neverLateDelete violation small
OltpSharedStore Shared          invariant neverFreed     violation small
OltpSplitLog SplitTwoWriters     invariant safe           ok        small
OltpSplitLog SplitThreeWriters   invariant safe           ok        small
OltpSplitLog KeepsHalves         invariant safe           violation small
OltpSplitLog OpensWithOneRange   invariant safe           violation small
OltpSplitLog AnswersOutOfOrder   invariant safe           violation small
OltpSplitLog ReadsNewestRows     invariant safe           violation small
OltpSplitLog SplitTwoWriters     invariant neverAllCommit violation small
OltpSplitLog SplitTwoWriters     invariant neverCuts      violation small
OltpSplitLog SplitTwoWriters     invariant neverReadsAcross violation small
'

# Checks that start together fail when they create the folder of Apalache at the same time
mkdir -p logs _apalache-out/server
echo "{\"maxHeap\":\"-Xmx${HEAP:-4G}\",\"stackSize\":\"-Xss64m\",\"workers\":${WORKERS:-4}}" > tlc.json

check() {
  local port=$1 spec=$2 module=$3 kind=$4 property=$5 expected=$6 log="logs/$3-$5.txt" start=$SECONDS found
  "$QUINT" verify --backend=tlc --verbosity=3 --tlc-config=tlc.json --main="$module" \
    "--$kind=$property" --server-endpoint="localhost:$port" "$SPECS/$spec.qnt" > "$log" 2>&1 < /dev/null || true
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
  check 8940 ClusterLifecycle LostLeaseForgotten invariant safe ok
fi

failed=0
port=8950
pids=()
while read -r spec module kind property expected size; do
  [ -n "$spec" ] || continue
  [ "${SIZE:-large}" = large ] || [ "$size" = small ] || continue
  [[ "$spec $module $property" == *${1:-}* ]] || continue
  while [ "$(jobs -rp | wc -l)" -ge "${JOBS:-5}" ]; do sleep 0.2; done
  port=$((port + 1))
  check $port "$spec" "$module" "$kind" "$property" "$expected" &
  pids+=($!)
done <<< "$CHECKS"
for p in ${pids[@]+"${pids[@]}"}; do wait "$p" || failed=1; done
if [ $port = 8950 ]; then
  echo "No check matches: ${1:-}" >&2
  exit 2
fi
exit $failed
