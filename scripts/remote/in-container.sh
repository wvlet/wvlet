#!/usr/bin/env bash
# One step of a remote test run, in a container with the sources in /work. See ../remote-test
set -uo pipefail
set -f
cd /work || exit 1
export CUDF_JAR=/work/target/cudf-classes.jar
# fsync does nothing: the sources are thrown away, and the disk is shared with the other runs
export LD_PRELOAD=libeatmydata.so
exclude="--exclude-tags integration"

# The shards of the "Scala 3" job in test.yml
engine_io() {
  sed -n '/ENGINE_IO: >-/,/steps:/p' .github/workflows/test.yml |
    grep -oE 'wvlet\.lang\.engine\.[a-z0-9_]+\.\*' | tr '\n' ' '
}

step="$1"
shift
case "$step" in
  compile)
    version=$(sed -nE 's/^val CUDF_VERSION *= *"([^"]+)".*/\1/p' build.sbt)
    cached="$HOME/cudf-$version.jar"
    [ -f "$cached" ] || .github/scripts/cudf-classes.sh "$cached" || exit 1
    mkdir -p target
    cp "$cached" "$CUDF_JAR"
    ./sbt "scalafmtCheckAll; scalafmtSbtCheck; projectJVM/Test/compile; bench/Test/compile; engineGpu/Test/compile"
    ;;
  engine-io | engine | others)
    packages=$(engine_io)
    [ -n "$packages" ] || { echo "[error] No ENGINE_IO in test.yml"; exit 1; }
    case "$step" in
      engine-io) ./sbt "engineJVM/testOnly ${packages} -- ${exclude}" ;;
      engine)
        # shellcheck disable=SC2086 # one -pattern per package
        ./sbt "engineJVM/testOnly * $(printf -- '-%s ' $packages) -- ${exclude}" \
          "bench/testOnly wvlet.lang.engine.bench.* -- ${exclude}"
        engine=$?
        WVLET_GPU_TEST_HEAP=4g ./sbt "engineGpu/testOnly *" && [ $engine = 0 ]
        ;;
      others) ./sbt "projectJVM/testOnly * -wvlet.lang.engine.* -- ${exclude}" ;;
    esac
    ;;
  sbt)
    unset CUDF_JAR
    ./sbt "$@"
    ;;
esac
