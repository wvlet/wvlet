#!/usr/bin/env bash
# Runs the OLTP benchmarks (O1-interim, O2) against PostgreSQL 16 on the same host, not in a
# container. Every run takes ~/wvlet-bench.lock, so it doesn't overlap other benchmarks.
#
#   PG_HOME=<root of an unpacked postgresql-16> wvlet-oltp/scripts/pg-host-bench.sh [phase...]
#
# Phases: build, kv, mirror, analytics (the default), and O1's o1-inprocess (Wvlet statements
# against the keyed-table API, no Postgres), o1-server (TPC-C as Wvlet blocks sent to a wvlet
# server, against Postgres over JDBC), htap (transactions and analytic queries on the same tables at
# the same time, `HtapBench`), and beyond (a database larger than memory: each system within
# MEMORY_LIMIT, page cache included), which run only when named. SERVER_CLASSPATH is a file with
# another build's server classpath, to compare builds. PG_HOME holds
# usr/lib/postgresql/16 and usr/lib/<arch>-linux-gnu/libpq.so.5; without root, unpack Ubuntu's packages there:
#   apt-get download postgresql-16 postgresql-client-16 libpq5 && for f in *.deb; do dpkg -x $f "$PG_HOME"; done
# htap also needs libllvm17t64 there: Postgres compiles its large queries, and fails without the library
#
# Each benchmark runs in its own JVM from the exported test classpath. Results go
# to target/oltp-host-bench/results.log, Postgres's non-default settings to settings.log. The
# Postgres data folder is deleted at exit.
set -euo pipefail
cd "$(dirname "$0")/../.."
: "${PG_HOME:?root of the unpacked postgresql-16 packages}"
PG_BIN="${PG_HOME}/usr/lib/postgresql/16/bin"
export LD_LIBRARY_PATH="$(dirname "$(find "${PG_HOME}/usr/lib" -name 'libpq.so.5' | head -1)")${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
if [[ -n "${JAVA_HOME:-}" ]]; then export PATH="${JAVA_HOME}/bin:${PATH}"; fi
JAVA=java
lock="$(scripts/runner/bench-lock "${HOME}/wvlet-bench.lock")"
out="${PWD}/target/oltp-host-bench"
work="${out}/work"
mkdir -p "${out}" "${work}"
results="${out}/results.log"

PG_PORT=${PG_PORT:-55433}
CLIENTS=${CLIENTS:-"1 16 64"}
ISOS=${ISOS:-"si ssi"}
SECONDS_PER_RUN=${SECONDS_PER_RUN:-30}
WARMUP=${WARMUP:-5}
JVM_OPTS=${JVM_OPTS:-"-Xmx24g -XX:+UseG1GC"}
# O1: each configuration runs REPEATS times; the in-process runs hold up to 64 Wvlet runners
REPEATS=${REPEATS:-2}
INPROCESS_JVM_OPTS=${INPROCESS_JVM_OPTS:-"-Xmx48g -XX:+UseG1GC"}
INPROCESS_ISOS=${INPROCESS_ISOS:-"si"}
# Appended to every benchmark's options, e.g. "--records=10000 --scale=1" for a quick trial
EXTRA_ARGS=${EXTRA_ARGS:-}
# Postgres settings that differ from the defaults; synchronous_commit and fsync stay on
PG_SETTINGS=(
  "shared_buffers=16GB"
  "effective_cache_size=64GB"
  "max_connections=300"
  "wal_buffers=64MB"
  "max_wal_size=32GB"
  "checkpoint_timeout=30min"
  "synchronous_commit=on"
  "fsync=on"
  "listen_addresses='127.0.0.1'"
  "port=${PG_PORT}"
  "unix_socket_directories='${work}'"
)
# beyond: 10M rows of 1 KB, and 180 warehouses, are about 5 times the limit
MEMORY_LIMIT=${MEMORY_LIMIT:-2G}
BEYOND_RECORDS=${BEYOND_RECORDS:-10000000}
BEYOND_WAREHOUSES=${BEYOND_WAREHOUSES:-180}
BEYOND_PG_SETTINGS=("shared_buffers=512MB" "effective_cache_size=1500MB" "max_wal_size=8GB" "jit=off")
BEYOND_JVM_OPTS=${BEYOND_JVM_OPTS:-"-Xmx1g -XX:+UseG1GC"}
BEYOND_BUFFER_MB=${BEYOND_BUFFER_MB:-400}
# htap: 40 warehouses have 12M order lines. HTAP_SIDES are the ways to read of HtapBench's --side,
# HTAP_ARGS more options of it for both systems, and HTAP_SYSTEMS which of the two run
# (only wvlet takes --lookups)
HTAP_WAREHOUSES=${HTAP_WAREHOUSES:-40}
HTAP_SIDES=${HTAP_SIDES:-"txn:none direct:tables"}
HTAP_ROUNDS=${HTAP_ROUNDS:-3}
HTAP_SECONDS=${HTAP_SECONDS:-60}
HTAP_ARGS=${HTAP_ARGS:-}
HTAP_PG_SETTINGS=("max_worker_processes=20" "max_parallel_workers=20" "max_parallel_workers_per_gather=8" "work_mem=256MB")
PG_URL="jdbc:postgresql://127.0.0.1:${PG_PORT}/postgres"
export OLTP_BENCH_PG_USER=postgres OLTP_BENCH_PG_PASSWORD=""

log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "${results}"; }

export_classpath() { # sbt project, output file
  scripts/runner/share-machine "${HOME}/wvlet-bench.lock" ./sbt "$1/Test/compile" "export $1/Test/fullClasspath" \
    | sed "s/\x1b\[[0-9;]*m//g" | grep -v "^\[" | tail -1 > "$2.raw"
  # sbt 2 exports virtual files: List(${OUT}/a.jar>sha256-..., ${CSR_CACHE}/b.jar, ...)
  sed -e 's/^List(//' -e 's/)$//' "$2.raw" | tr ',' '\n' \
    | sed -e 's/^ *//' -e 's/>.*$//' -e "s#\${OUT}#${PWD}/target/out#" \
      -e "s#\${CSR_CACHE}#${COURSIER_CACHE:-${HOME}/.cache/coursier/v1}#" \
      -e "s#\${SBT_BOOT}#${HOME}/.sbt/boot#" | paste -sd: - > "$2"
  tr ':' '\n' < "$2" | while read -r f; do test -e "${f}" || { echo "missing ${f}" >&2; exit 1; }; done
}

build() {
  export_classpath oltpJVM "${out}/classpath"
  export_classpath runnerJVM "${out}/classpath-runner"
  export_classpath server "${out}/classpath-server"
}

bench() { # main class and options; one locked JVM per run
  log "run $*"
  flock "${lock}" "${JAVA}" ${JVM_OPTS} -cp "$(cat "${out}/classpath")" "$@" ${EXTRA_ARGS} 2>&1 \
    | grep -v -E '^\[|^SLF4J|WARNING' | tee -a "${results}"
}

pg_start() { # more settings, if any
  rm -rf "${work}/pgdata"
  "${PG_BIN}/initdb" -D "${work}/pgdata" -U postgres --auth=trust -E UTF8 > "${work}/initdb.log"
  printf '%s\n' "${PG_SETTINGS[@]}" "$@" >> "${work}/pgdata/postgresql.conf"
  "${PG_BIN}/pg_ctl" -D "${work}/pgdata" -l "${work}/pg.log" -w start > /dev/null \
    || { tail -20 "${work}/pg.log" >&2; exit 1; }
  pg_settings
}

pg_settings() {
  "${PG_BIN}/psql" -h 127.0.0.1 -p "${PG_PORT}" -U postgres -Atc \
    "select version()" -c "select name || '=' || current_setting(name) from pg_settings
      where source not in ('default', 'override') order by name" > "${out}/settings.log"
}

pg_stop() {
  if [[ -d "${work}/pgdata" ]]; then
    "${PG_BIN}/pg_ctl" -D "${work}/pgdata" -w -t 300 stop > /dev/null 2>&1 || true
    rm -rf "${work}/pgdata"
  fi
  # Postgres logs every serialization failure: ~1 GB per matrix
  rm -f "${work}/pg.log"
}

trap 'pg_stop; limit_stop; if declare -F server_stop > /dev/null; then server_stop; fi' EXIT

kv() { # KV API: YCSB-A, YCSB-B, TPC-C on Postgres and on the durable OLTP store
  pg_start
  for iso in ${ISOS}; do
    for w in ycsb-a ycsb-b tpcc; do
      for c in ${CLIENTS}; do
        common="--workload=${w} --iso=${iso} --clients=${c} --seconds=${SECONDS_PER_RUN} --warmup=${WARMUP}"
        bench wvlet.lang.oltp.bench.OltpBench --target=postgres --url="${PG_URL}" ${common}
        rm -rf "${work}/oltp-disk"
        bench wvlet.lang.oltp.bench.OltpBench --target=oltp-disk --dir="${work}/oltp-disk" \
          --replica=false ${common}
        rm -rf "${work}/oltp-disk"
      done
    done
  done
  pg_stop
}

inprocess() { # main class and options; one locked JVM per run on the runner's classpath
  log "run $*"
  flock "${lock}" "${JAVA}" ${INPROCESS_JVM_OPTS} -cp "$(cat "${out}/classpath-runner")" "$@" ${EXTRA_ARGS} 2>&1 \
    | grep -v -E '^\[|^SLF4J|WARNING' | tee -a "${results}"
}

o1-inprocess() { # O1's compile overhead: Wvlet statements vs the keyed-table API, one durable store
  for rep in $(seq 1 "${REPEATS}"); do
    for iso in ${INPROCESS_ISOS}; do
      for w in ycsb-a ycsb-b tpcc; do
        for c in ${CLIENTS}; do
          for t in api wvlet; do
            rm -rf "${work}/o1-store"
            inprocess wvlet.lang.runner.bench.O1Bench --target="${t}" --workload="${w}" --iso="${iso}" \
              --clients="${c}" --seconds="${SECONDS_PER_RUN}" --warmup="${WARMUP}" --dir="${work}/o1-store"
          done
        done
      done
    done
    # Every statement compiled (no plan cache), and numbers written at their natural width (a new
    # shape per number of digits)
    for w in ycsb-a tpcc; do
      for opt in --plan-cache=false --fixed-width=false; do
        rm -rf "${work}/o1-store"
        inprocess wvlet.lang.runner.bench.O1Bench --target=wvlet --workload="${w}" --iso=si \
          --clients=1 --seconds="${SECONDS_PER_RUN}" --warmup="${WARMUP}" --dir="${work}/o1-store" "${opt}"
      done
    done
  done
  rm -rf "${work}/o1-store"
}

SERVER_PORT=${SERVER_PORT:-59090}
server_pid=""

server_stop() {
  if [[ -n "${server_pid}" ]]; then kill "${server_pid}" 2>/dev/null || true; wait "${server_pid}" 2>/dev/null || true; fi
  server_pid=""
}

server_start() { # isolation; serves the store at ${work}/o1-store as the oltp connector o1
  mkdir -p "${work}/home/.wvlet" "${work}/server"
  cat > "${work}/home/.wvlet/profiles.json" <<JSON
{"profiles": [{"name": "o1", "connectors": [
  {"name": "wvlet", "type": "wvlet", "default": true},
  {"name": "o1", "type": "oltp", "properties": {"schema": "${work}/o1-store.sql", "path": "${work}/o1-store", "isolation": "$1"}}]}]}
JSON
  WVLET_HOME="${work}/home/.wvlet" "${JAVA}" ${JVM_OPTS} -Duser.home="${work}/home" -cp "$(cat "${SERVER_CLASSPATH:-${out}/classpath-server}")" \
    wvlet.lang.server.WvletServerMain --port "${SERVER_PORT}" -w "${work}/server" --profile o1 \
    > "${work}/server.log" 2>&1 &
  server_pid=$!
  for _ in $(seq 1 60); do
    if curl -s -o /dev/null "http://127.0.0.1:${SERVER_PORT}/"; then return; fi
    sleep 0.5
  done
  tail -20 "${work}/server.log" >&2; exit 1
}

o1-server() { # O1 over the network: a server and a client process on one host, for each system
  local cp_runner opts iso c rep
  cp_runner="$(cat "${out}/classpath-runner")"
  exec 9> "${lock}"
  for rep in $(seq 1 "${REPEATS}"); do
    for iso in ${ISOS}; do
      for c in ${CLIENTS}; do
        opts="--workload=tpcc --iso=${iso} --clients=${c} --seconds=${SECONDS_PER_RUN} --warmup=${WARMUP}"
        flock 9
        if [[ "${O1_SYSTEMS:-pg wvlet}" == *pg* ]]; then
          log "run postgres ${opts}"
          pg_start
          "${JAVA}" ${JVM_OPTS} -cp "${cp_runner}" wvlet.lang.oltp.bench.PgBench --url="${PG_URL}" ${opts} ${EXTRA_ARGS} 2>&1 \
            | grep -v -E '^\[|^SLF4J|WARNING' | tee -a "${results}"
          pg_stop
        fi
        if [[ "${O1_SYSTEMS:-pg wvlet}" == *wvlet* ]]; then
          log "run server ${opts}"
          rm -rf "${work}/o1-store"
          "${JAVA}" ${JVM_OPTS} -cp "${cp_runner}" wvlet.lang.runner.bench.O1Bench --target=load --dir="${work}/o1-store" ${opts} ${EXTRA_ARGS} > /dev/null
          server_start "${iso}"
          "${JAVA}" ${JVM_OPTS} -cp "${cp_runner}" wvlet.lang.runner.bench.O1Bench --target=server \
            --url="http://127.0.0.1:${SERVER_PORT}" ${opts} ${EXTRA_ARGS} 2>&1 \
            | grep -v -E '^\[|^SLF4J|WARNING' | tee -a "${results}"
          server_stop
        fi
        flock -u 9
      done
    done
  done
  rm -rf "${work}/o1-store" "${work}/o1-store.sql" "${work}/server" "${work}/home"
}

htap_run() { # HtapBench's target and options
  log "run htap $*"
  "${JAVA}" ${INPROCESS_JVM_OPTS} -cp "$(cat "${out}/classpath-runner")" wvlet.lang.runner.bench.HtapBench \
    --target="$1" --warehouses="${HTAP_WAREHOUSES}" --rounds="${HTAP_ROUNDS}" --seconds="${HTAP_SECONDS}" \
    --warmup="${WARMUP}" "${@:2}" ${HTAP_ARGS} ${EXTRA_ARGS} > "${work}/htap-$1.log" 2>&1 \
    || { tail -50 "${work}/htap-$1.log" >&2; exit 1; }
  grep -v -E '^\[|^SLF4J|WARNING' "${work}/htap-$1.log" | tee -a "${results}"
}

htap() { # Wvlet in the benchmark's process, and Postgres behind a connection, one after the other
  local s sides=() digests
  exec 9> "${lock}"
  flock 9
  rm -f "${work}"/htap-*.log
  if [[ "${HTAP_SYSTEMS:-wvlet pg}" == *wvlet* ]]; then
    for s in ${HTAP_SIDES}; do sides+=("--side=${s}"); done
    rm -rf "${work}/htap"
    htap_run wvlet --dir="${work}/htap" "${sides[@]}"
    rm -rf "${work}/htap"
  fi
  if [[ "${HTAP_SYSTEMS:-wvlet pg}" == *pg* ]]; then
    pg_start "${HTAP_PG_SETTINGS[@]}"
    htap_run postgres --url="${PG_URL}"
    pg_stop
  fi
  flock -u 9
  # Both load the same rows, so every query must return the same rows before the transactions
  digests="$(grep -h '^loaded-rows=' "${work}"/htap-*.log | sort -u)"
  if [[ "$(wc -l <<< "${digests}")" -ne 1 ]]; then
    log "The systems returned different rows from the same data: ${digests}"
    exit 1
  fi
}

mirror() { # O2: mirror lag at several cut intervals
  for cut in 100 1000 5000; do
    rm -rf "${work}/mirror"
    bench wvlet.lang.oltp.mirror.bench.MirrorBench --clients=16 --seconds=60 --records=1000000 \
      --cut-millis="${cut}" --dir="${work}/mirror"
  done
  rm -rf "${work}/mirror"
}

analytics() { # O2: analytic queries over the mirror vs the OLTP snapshot at the same version
  for n in 1000000 10000000; do
    rm -rf "${work}/analytics"
    bench wvlet.lang.oltp.mirror.bench.MirrorAnalyticsBench --records="${n}" --clients=16 \
      --update-seconds=20 --cut-millis=1000 --reps=5 --dir="${work}/analytics"
  done
  rm -rf "${work}/analytics"
}

# One slice holds everything a system runs from its load to its last run. A scope of its own per run
# would leave its pages in the page cache, where the next run reads them outside its limit.
beyond_slice=oltpbench.slice

limit_start() { # a new slice, which the holder keeps while no run is in it
  systemd-run --user -q --slice="${beyond_slice}" --unit=oltpbench-hold sleep infinity
  systemctl --user set-property --runtime "${beyond_slice}" "MemoryMax=${MEMORY_LIMIT}" MemorySwapMax=0
}

limit_stop() {
  systemctl --user stop oltpbench-hold.service "${beyond_slice}" 2>/dev/null || true
}

limit_stats() { # the limit in force and the memory in use, and the MB read and written since boot
  local cg
  cg="/sys/fs/cgroup$(systemctl --user show "${beyond_slice}" -p ControlGroup --value)"
  log "  memory max=$(cat "${cg}/memory.max") current=$(cat "${cg}/memory.current") file=$(awk '$1=="file"{print $2}' "${cg}/memory.stat")" \
    "device $(awk '/^pgpgin/{r=$2} /^pgpgout/{w=$2} END{printf "read_mb=%d written_mb=%d", r/1024, w/1024}' /proc/vmstat)"
}

limited() { systemd-run --user --scope -q --slice="${beyond_slice}" "$@"; }

beyond_run() { # system (pg or wvlet) and options
  local system="$1"; shift
  local opts="--clients=16 --replica=false $*" main=wvlet.lang.oltp.bench.OltpBench
  log "run ${system} ${opts}"
  if [[ "${system}" == pg ]]; then
    "${JAVA}" -Xmx4g -cp "$(cat "${out}/classpath")" ${main} --target=postgres --url="${PG_URL}" ${opts} ${EXTRA_ARGS} 2>&1
  else
    limited "${JAVA}" ${BEYOND_JVM_OPTS} -cp "$(cat "${out}/classpath")" ${main} --target=oltp-disk \
      --dir="${work}/beyond" --buffer-mb="${BEYOND_BUFFER_MB}" ${opts} ${EXTRA_ARGS} 2>&1
  fi | grep -v -E '^\[|^SLF4J|WARNING' | tee -a "${results}"
  limit_stats
}

beyond() { # each system loads once, then runs the same workloads in the same order
  local system kind data timed w d i
  timed="--load=false --seconds=${SECONDS_PER_RUN} --warmup=${WARMUP}"
  exec 9> "${lock}"
  for kind in ${BEYOND_KINDS:-ycsb tpcc}; do
    for system in ${BEYOND_SYSTEMS:-pg wvlet}; do
      # Held until the server stops, so that its checkpoints don't disturb another benchmark
      flock 9
      rm -rf "${work}/beyond"
      limit_stop
      limit_start
      if [[ "${system}" == pg ]]; then
        "${PG_BIN}/initdb" -D "${work}/pgdata" -U postgres --auth=trust -E UTF8 > "${work}/initdb.log"
        printf '%s\n' "${PG_SETTINGS[@]}" "${BEYOND_PG_SETTINGS[@]}" >> "${work}/pgdata/postgresql.conf"
        limited "${PG_BIN}/postgres" -D "${work}/pgdata" > "${work}/pg.log" 2>&1 9>&- &
        until "${PG_BIN}/pg_isready" -q -h 127.0.0.1 -p "${PG_PORT}"; do
          kill -0 $! || { tail -20 "${work}/pg.log" >&2; exit 1; }
          sleep 0.5
        done
        pg_settings
      fi
      if [[ "${kind}" == tpcc ]]; then
        data="--workload=tpcc --warehouses=${BEYOND_WAREHOUSES} --home=false"
        beyond_run "${system}" ${data} --seconds=0 --warmup=0
        for i in 1 2; do beyond_run "${system}" ${data} ${timed}; done
      else
        data="--records=${BEYOND_RECORDS}"
        beyond_run "${system}" ${data} --workload=ycsb-c --seconds=0 --warmup=0
        for w in ycsb-c scan ycsb-b ycsb-a; do
          for d in uniform zipf; do
            beyond_run "${system}" ${data} --workload="${w}" --dist="${d}" ${timed}
          done
        done
        for w in ycsb-c scan; do # after the updates
          beyond_run "${system}" ${data} --workload="${w}" --dist=uniform ${timed}
        done
      fi
      pg_stop
      limit_stop
      rm -rf "${work}/beyond"
      flock -u 9
    done
  done
}

phases=("$@")
if [[ ${#phases[@]} -eq 0 ]]; then phases=(build kv mirror analytics); fi
log "host=$(hostname) arch=$(uname -m) cpus=$(nproc) commit=$(git rev-parse --short HEAD 2>/dev/null || cat REVISION 2>/dev/null || echo unknown) phases=${phases[*]}"
for p in "${phases[@]}"; do
  "${p}"
done
