#!/usr/bin/env bash
# Writes the cudf jar of build.sbt's CUDF_VERSION without its native libraries to the given path
# (default target/cudf-classes.jar). The 320 MB jar is under 1 MB without them, which compiling
# wvlet-engine-gpu (CUDF_JAR) and its tests without a device don't need. See design/engine.md.
set -euo pipefail

out="${1:-target/cudf-classes.jar}"
version=$(sed -nE 's/^val CUDF_VERSION *= *"([^"]+)".*/\1/p' build.sbt)
test -n "$version"
url="https://repo1.maven.org/maven2/ai/rapids/cudf/${version}/cudf-${version}-cuda13.jar"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -sSfL --retry 3 -o "$tmp/cudf.jar" "$url"
echo "$(curl -sSfL --retry 3 "$url.sha1")  $tmp/cudf.jar" | sha1sum -c -
zip -qd "$tmp/cudf.jar" '*.so' '*.so.*'
mkdir -p "$(dirname "$out")"
mv "$tmp/cudf.jar" "$out"
