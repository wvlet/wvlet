#!/usr/bin/env bash
# Builds a per-platform JVM CLI package: the portable wvlet-cli-<version>.tar.gz plus a Java
# runtime made by jlink in runtime/, which the wvlet and wv launchers prefer over JAVA_HOME and
# PATH. Run it on the target platform: the runtime is linked from the JDK that runs this script.
# See design/releasing.md.
#
# Usage: add-jlink-runtime.sh <wvlet-cli-<version>.tar.gz> <output.tar.gz> [<native wvlet>]
# With the binary that cliCoreNative/nativeLinkReleaseFast links from the same commit, the launcher
# runs `wvlet build`, `run`, and `init` natively when it can.
# The JDK is taken from JAVA_HOME, or from the java on PATH.
set -euo pipefail

# JDK modules of the CLI. java.desktop is required only by the PostgreSQL driver
# (java.beans); jdk.charsets and jdk.zipfs are loaded as services, which jdeps does not report.
# java.rmi, jdk.httpserver, and jdk.jfr are for the JDBC drivers that `wvlet plugin install` adds
# (snowflake-jdbc, duckdb_jdbc), which are not in lib/ for jdeps to see.
MODULES="java.base,java.desktop,java.logging,java.management,java.naming,java.net.http"
MODULES="${MODULES},java.security.jgss,java.sql,java.transaction.xa,java.xml"
MODULES="${MODULES},jdk.unsupported,jdk.charsets,jdk.zipfs"
MODULES="${MODULES},java.rmi,jdk.httpserver,jdk.jfr,jdk.management"
# kafka-clients (wvlet-kafka, the `--sink kafka://` of wvlet store changes) authenticates with SASL
MODULES="${MODULES},java.security.sasl"

if [ $# -lt 2 ] || [ $# -gt 3 ]; then
  echo "usage: $0 <wvlet-cli-<version>.tar.gz> <output.tar.gz> [<native wvlet>]" >&2
  exit 2
fi
input=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
output_dir=$(mkdir -p "$(dirname "$2")" && cd "$(dirname "$2")" && pwd)
output="${output_dir}/$(basename "$2")"

if [ -z "${JAVA_HOME:-}" ]; then
  # Ask the JVM: on macOS, /usr/bin/java is a stub outside any JDK
  JAVA_HOME=$(java -XshowSettings:properties -version 2>&1 | awk -F' = ' '/^ *java.home = / { print $2 }')
fi
for tool in java jdeps jlink; do
  if [ ! -x "${JAVA_HOME}/bin/${tool}" ]; then
    echo "error: ${JAVA_HOME}/bin/${tool} not found; set JAVA_HOME to a JDK" >&2
    exit 1
  fi
done
java_feature=$("${JAVA_HOME}/bin/java" -XshowSettings:properties -version 2>&1 |
  awk -F' = ' '/java.specification.version/ { print $2 }')
echo "Linking the runtime from ${JAVA_HOME} (Java ${java_feature})"

# Resolve symlinks (macOS /var -> /private/var) so that the java.home check below matches
work=$(cd "$(mktemp -d)" && pwd -P)
trap 'rm -rf "${work}"' EXIT
tar -xzf "${input}" -C "${work}"
pack_name=$(ls "${work}")
pack="${work}/${pack_name}"
if [ ! -d "${pack}/lib" ] || [ -e "${pack}/runtime" ]; then
  echo "error: ${input} is not a portable wvlet-cli package" >&2
  exit 1
fi
if [ ! -f "${pack}/web/index.html" ]; then
  echo "error: ${input} has no web UI for wvlet server (web/index.html)" >&2
  exit 1
fi

# Fail when a jar needs a JDK module that the runtime leaves out, so that a new dependency breaks
# this build instead of failing with NoClassDefFoundError on a user's machine
# jdeps prints "<jar or module> -> <module>" per dependency; a jdeps error fails this assignment
# (set -e). Modular jars (Caffeine) require other jars by module name, so pass them on a module path.
# Scala jars (*_3-*.jar) stay off it: "_3" makes an invalid automatic module name, and no module
# requires them.
modules_dir="${work}/module-path"
mkdir "${modules_dir}"
for jar in "${pack}"/lib/*.jar; do
  case "$(basename "${jar}")" in
    *_3-*) ;;
    *) ln -s "${jar}" "${modules_dir}/" ;;
  esac
done
# The GPU plugin (plugins/gpu) loads in the same runtime. Its cudf jar, which `wvlet plugin install gpu`
# adds, needs java.base and jdk.unsupported only (jdeps on cudf 26.10.2)
shopt -s nullglob
plugin_jars=("${pack}"/plugins/*/*.jar)
shopt -u nullglob
deps=$("${JAVA_HOME}/bin/jdeps" --ignore-missing-deps --multi-release "${java_feature}" \
  --module-path "${modules_dir}" -summary -q "${pack}"/lib/*.jar ${plugin_jars[@]+"${plugin_jars[@]}"})
missing=""
while read -r source _ module; do
  case "${module}" in java.* | jdk.*) ;; *) continue ;; esac
  case ",${MODULES}," in
    *",${module},"*) ;;
    *) missing="${missing}  ${source} -> ${module}"$'\n' ;;
  esac
done <<< "${deps}"
if [ -n "${missing}" ]; then
  echo "error: JDK modules missing from MODULES in $0:" >&2
  printf '%s' "${missing}" >&2
  exit 1
fi

"${JAVA_HOME}/bin/jlink" --add-modules "${MODULES}" --strip-debug --no-man-pages \
  --no-header-files --output "${pack}/runtime"

# Smoke test: the launcher must run the bundled runtime even when JAVA_HOME and PATH name
# another JDK. -XshowSettings:properties prints java.home before the query runs.
result=$(cd "${work}" && JAVA_HOME=/nonexistent JAVA_OPTS=-XshowSettings:properties \
  "${pack}/bin/wvlet" run 'from [[1],[2]] as t(x) select x * 2 as y' 2>&1) || {
  echo "${result}" >&2
  echo "error: the smoke query failed on the bundled runtime" >&2
  exit 1
}
if ! echo "${result}" | grep -q "java.home = ${pack}/runtime\$"; then
  echo "${result}" | grep 'java.home' >&2 || true
  echo "error: the launcher did not run the bundled runtime" >&2
  exit 1
fi
if ! echo "${result}" | grep -q '│ *4 │'; then
  echo "${result}" >&2
  echo "error: unexpected smoke query result" >&2
  exit 1
fi

# AOT cache (JDK 25+) for faster startup and warm-up, trained on synthetic data. See design/releasing.md
aot_cache=""
if [ "${java_feature%%.*}" -ge 25 ]; then
  aot_cache="${pack}/runtime/wvlet.aot"
  training="${work}/aot-training"
  mkdir -p "${training}/home"
  cp "$(dirname "$0")/aot-training.wv" "${training}/"
  # Text files for the training queries. The compiler types them, so they exist before the run
  awk 'BEGIN { print "k,price,name,day,flag"; for (i = 0; i < 1000000; i++)
    printf "%d,%d.%02d,item-%d,20%02d-%02d-%02d,%s\n", i, i % 900, i % 100, i % 97, i % 30,
      i % 12 + 1, i % 28 + 1, i % 3 ? "true" : "false" }' > "${training}/aot-training.csv"
  awk 'BEGIN { for (i = 0; i < 500000; i++)
    printf "{\"k\":%d,\"price\":%d.%02d,\"item\":{\"name\":\"item-%d\",\"flag\":%s}}\n", i,
      i % 900, i % 100, i % 97, i % 3 ? "true" : "false" }' > "${training}/aot-training.jsonl"
  (cd "${training}" && JAVA_HOME=/nonexistent WVLET_HOME="${training}/home/.wvlet" \
    JAVA_OPTS="-Duser.home=${training}/home -XX:AOTCacheOutput=${aot_cache}" \
    "${pack}/bin/wvlet" run -f aot-training.wv) > "${training}/log" 2>&1 || {
    cat "${training}/log" >&2
    echo "error: the AOT training run failed" >&2
    exit 1
  }
  rm -rf "${training}"
  if [ ! -f "${aot_cache}" ]; then
    echo "error: the AOT training run wrote no ${aot_cache}" >&2
    exit 1
  fi
fi

if [ $# -eq 3 ]; then
  native="${pack}/runtime/bin/wvlet-native"
  cp "$3" "${native}"
  if [ "$(uname)" = Darwin ]; then
    strip -x "${native}"
    codesign --sign - --force "${native}"
  else
    strip "${native}"
  fi
  # Both CLIs must give the same results, and the launcher must have run the one it was asked to
  mkdir -p "${work}/wvlet-home"
  echo '{"profiles": [{"name": "moved", "connectors": [{"name": "wvlet", "type": "wvlet"}]}]}' \
    > "${work}/wvlet-home/profiles.json"
  for mode in debug off; do
    mkdir -p "${work}/native-${mode}"
    (
      cd "${work}/native-${mode}"
      export WVLET_NATIVE="${mode}" JAVA_HOME=/nonexistent
      unset JAVA_OPTS JVM_OPTS
      "${pack}/bin/wvlet" init shop > /dev/null
      cd shop
      "${pack}/bin/wvlet" build > build.log
      "${pack}/bin/wvlet" run --format csv 'from daily_revenue' > ../rows.csv
      # Its profile is only in WVLET_HOME
      WVLET_HOME="${work}/wvlet-home" "${pack}/bin/wvlet" run --profile moved --format csv \
        'from [[1]] as t(x)' >> ../rows.csv
    ) 2> "${work}/native-${mode}.log" || {
      cat "${work}/native-${mode}.log" >&2
      echo "error: init, build, or run failed with WVLET_NATIVE=${mode}" >&2
      exit 1
    }
  done
  if [ "$(grep -c '^wvlet: running natively$' "${work}/native-debug.log")" != 4 ]; then
    cat "${work}/native-debug.log" >&2
    echo "error: the launcher did not run init, build, and both runs natively" >&2
    exit 1
  fi
  if [ ! -s "${work}/native-off/rows.csv" ] ||
    ! diff "${work}/native-debug/rows.csv" "${work}/native-off/rows.csv" >&2; then
    echo "error: the native binary and the JVM give different rows" >&2
    exit 1
  fi
  # Without the build times, which differ
  native_version=$("${native}" --version | cut -d' ' -f3)
  pack_version=$("${pack}/bin/wvlet" --version | cut -d' ' -f3)
  if [ "${native_version}" != "${pack_version}" ]; then
    echo "error: ${native_version} (native) is not ${pack_version}" >&2
    exit 1
  fi
  echo "Native binary: $(du -h "${native}" | cut -f1)"
fi

# COPYFILE_DISABLE keeps macOS tar from adding ._* AppleDouble entries
COPYFILE_DISABLE=1 tar -czf "${output}" -C "${work}" "${pack_name}"

# The cache must load from the package extracted elsewhere, as an install does: -XX:AOTMode=on
# fails instead of running without it
if [ -n "${aot_cache}" ]; then
  verify="${work}/verify"
  mkdir -p "${verify}"
  tar -xzf "${output}" -C "${verify}"
  result=$(cd "${verify}" && JAVA_HOME=/nonexistent JAVA_OPTS=-XX:AOTMode=on \
    "${verify}/${pack_name}/bin/wvlet" run 'from [[1],[2]] as t(x) select x * 2 as y' 2>&1) || {
    echo "${result}" >&2
    echo "error: the extracted package could not use its AOT cache" >&2
    rm -f "${output}"
    exit 1
  }
  echo "AOT cache: $(du -h "${aot_cache}" | cut -f1)"
fi
echo "Wrote ${output} ($(du -h "${output}" | cut -f1); runtime $(du -sh "${pack}/runtime" | cut -f1))"
