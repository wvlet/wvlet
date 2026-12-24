#!/usr/bin/env bash
# Sweeps OLTP simulation seeds [from, to) in chunks, under the shared bench lock so it does not
# overlap benchmarks on a DGX Spark. Failures, with the command that replays each, go to
# target/oltp-sim/sweep-<from>-<to>.log.
#
#   wvlet-oltp/scripts/sim-sweep.sh 0 1000000 [chunk] [--records]
set -euo pipefail
from=${1:?from seed}
to=${2:?to seed}
chunk=${3:-50000}
workload=${4:-}
cd "$(dirname "$0")/../.."
mkdir -p target/oltp-sim
log="target/oltp-sim/sweep-${from}-${to}${workload}.log"
: > "${log}"
lock="$(scripts/runner/bench-lock "${HOME}/wvlet-bench.lock")"
flock "${lock}" ./sbt "oltpJVM/Test/compile"
failed=0
for ((s = from; s < to; s += chunk)); do
  e=$((s + chunk < to ? s + chunk : to))
  if ! flock "${lock}" ./sbt "oltpJVM/Test/runMain wvlet.lang.oltp.sim.OltpSim ${s} ${e} ${workload}" 2>&1 \
    | grep -E "FAILED|reproduce|^  \||Ran seeds" | tee -a "${log}"; then
    failed=1
  fi
done
grep -q "FAILED" "${log}" && failed=1
echo "Sweep ${from} until ${to} done; failures: $(grep -c FAILED "${log}" || true) (${log})"
exit ${failed}
