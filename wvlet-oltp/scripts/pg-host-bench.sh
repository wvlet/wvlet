#!/usr/bin/env bash
# Runs the OLTP benchmarks (O1-interim, O2) against PostgreSQL 16 on the same host, not in a
# container. Every run takes ~/wvlet-bench.lock, so it doesn't overlap other benchmarks.
#
#   PG_HOME=<root of an unpacked postgresql-16> wvlet-oltp/scripts/pg-host-bench.sh [phase...]
#
# Phases: build, kv, pgwire, mirror, analytics (the default), and O1's o1 (pgwire, against
# Postgres) and o1-inprocess (Wvlet statements against the keyed-table API, no Postgres), which
# run only when named. PG_HOME holds usr/lib/postgresql/16 and usr/lib/<arch>-linux-gnu/libpq.so.5;
# without root, unpack Ubuntu's packages there:
#   apt-get download postgresql-16 postgresql-client-16 libpq5 && for f in *.deb; do dpkg -x $f "$PG_HOME"; done
#
# Each benchmark runs in its own JVM from the exported test classpath; for pgwire runs the OLTP
# front end (PgServerMain) runs in another JVM, so both servers sit behind a socket. Results go
# to target/oltp-host-bench/results.log, Postgres's non-default settings to settings.log. The
# Postgres data folder is deleted at exit.
set -euo pipefail
cd "$(dirname "$0")/../.."
: "${PG_HOME:?root of the unpacked postgresql-16 packages}"
PG_BIN="${PG_HOME}/usr/lib/postgresql/16/bin"
export LD_LIBRARY_PATH="$(dirname "$(find "${PG_HOME}/usr/lib" -name 'libpq.so.5' | head -1)")${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
if [[ -n "${JAVA_HOME:-}" ]]; then export PATH="${JAVA_HOME}/bin:${PATH}"; fi
JAVA=java
lock="${HOME}/wvlet-bench.lock"
out="${PWD}/target/oltp-host-bench"
work="${out}/work"
mkdir -p "${out}" "${work}"
results="${out}/results.log"

PG_PORT=${PG_PORT:-55433}
OLTP_PORT=${OLTP_PORT:-55434}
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
PG_URL="jdbc:postgresql://127.0.0.1:${PG_PORT}/postgres"
export OLTP_BENCH_PG_USER=postgres OLTP_BENCH_PG_PASSWORD=""

log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "${results}"; }

export_classpath() { # sbt project, output file
  flock "${lock}" ./sbt "$1/Test/compile" "export $1/Test/fullClasspath" \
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
}

bench() { # main class and options; one locked JVM per run
  log "run $*"
  flock "${lock}" "${JAVA}" ${JVM_OPTS} -cp "$(cat "${out}/classpath")" "$@" ${EXTRA_ARGS} 2>&1 \
    | grep -v -E '^\[|^SLF4J|WARNING' | tee -a "${results}"
}

pg_start() {
  rm -rf "${work}/pgdata"
  "${PG_BIN}/initdb" -D "${work}/pgdata" -U postgres --auth=trust -E UTF8 > "${work}/initdb.log"
  printf '%s\n' "${PG_SETTINGS[@]}" >> "${work}/pgdata/postgresql.conf"
  "${PG_BIN}/pg_ctl" -D "${work}/pgdata" -l "${work}/pg.log" -w start > /dev/null \
    || { tail -20 "${work}/pg.log" >&2; exit 1; }
  "${PG_BIN}/psql" -h 127.0.0.1 -p "${PG_PORT}" -U postgres -Atc \
    "select version()" -c "select name || '=' || current_setting(name) from pg_settings
      where source not in ('default', 'override') order by name" > "${out}/settings.log"
}

pg_stop() {
  if [[ -d "${work}/pgdata" ]]; then
    "${PG_BIN}/pg_ctl" -D "${work}/pgdata" -w stop > /dev/null 2>&1 || true
    rm -rf "${work}/pgdata"
  fi
  # Postgres logs every serialization failure: ~1 GB per matrix
  rm -f "${work}/pg.log"
}

server_pid=""
server_stop() {
  if [[ -n "${server_pid}" ]]; then
    kill "${server_pid}" 2>/dev/null || true
    wait "${server_pid}" 2>/dev/null || true
    server_pid=""
  fi
  rm -rf "${work}/oltp-store"
}
trap 'server_stop; pg_stop' EXIT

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

server_start() { # a durable OLTP front end in its own JVM, on an empty store; tpcc: O1's tables
  local iso=$1 workload=${2:-}
  if [[ "${workload}" == "tpcc" ]]; then
    "${JAVA}" -cp "$(cat "${out}/classpath")" wvlet.lang.oltp.bench.O1Schema > "${work}/pgbench.sql"
  else
    printf '%s\n' "create table pgbench_accounts (aid bigint primary key, bid integer," \
      "abalance integer, filler text);" > "${work}/pgbench.sql"
  fi
  rm -rf "${work}/oltp-store"
  # Run java directly (not in a function) so that $! is the server's JVM
  "${JAVA}" ${JVM_OPTS} -cp "$(cat "${out}/classpath")" wvlet.lang.oltp.pg.PgServerMain --schema="${work}/pgbench.sql" \
    --dir="${work}/oltp-store" --port="${OLTP_PORT}" --iso="${iso}" > "${work}/server.log" 2>&1 &
  server_pid=$!
  for _ in $(seq 1 120); do
    if (echo > "/dev/tcp/127.0.0.1/${OLTP_PORT}") 2> /dev/null; then return 0; fi
    sleep 0.5
  done
  echo "PgServerMain did not start" >&2
  cat "${work}/server.log" >&2
  return 1
}

pgwire() { # pgbench-style and YCSB over the wire, both servers in their own processes
  pg_start
  for iso in ${ISOS}; do
    for w in select update ycsb-a ycsb-b; do
      for c in ${CLIENTS}; do
        common="--workload=${w} --iso=${iso} --clients=${c} --seconds=${SECONDS_PER_RUN} --warmup=${WARMUP} --scale=10"
        bench wvlet.lang.oltp.pg.bench.PgBench --target=postgres --url="${PG_URL}" ${common}
        server_start "${iso}"
        bench wvlet.lang.oltp.pg.bench.PgBench --target=remote \
          --url="jdbc:postgresql://127.0.0.1:${OLTP_PORT}/oltp" ${common}
        server_stop
      done
    done
  done
  pg_stop
}

o1() { # O1 over pgwire: the OLTP front end (its own JVM) and Postgres, the same JDBC driver and SQL
  pg_start
  for rep in $(seq 1 "${REPEATS}"); do
    for iso in ${ISOS}; do
      for w in ycsb-a ycsb-b tpcc; do
        for c in ${CLIENTS}; do
          common="--workload=${w} --iso=${iso} --clients=${c} --seconds=${SECONDS_PER_RUN} --warmup=${WARMUP} --scale=10"
          log "o1 rep=${rep}"
          bench wvlet.lang.oltp.pg.bench.PgBench --target=postgres --url="${PG_URL}" ${common}
          server_start "${iso}" "${w}"
          bench wvlet.lang.oltp.pg.bench.PgBench --target=remote \
            --url="jdbc:postgresql://127.0.0.1:${OLTP_PORT}/oltp" ${common}
          server_stop
        done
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

phases=("$@")
if [[ ${#phases[@]} -eq 0 ]]; then phases=(build kv pgwire mirror analytics); fi
log "host=$(hostname) arch=$(uname -m) cpus=$(nproc) commit=$(git rev-parse --short HEAD 2>/dev/null || cat REVISION 2>/dev/null || echo unknown) phases=${phases[*]}"
for p in "${phases[@]}"; do
  "${p}"
done
