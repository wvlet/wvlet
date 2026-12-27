#!/usr/bin/env bash
# Usage: native-fallback.sh <wvlet-cli-(platform).tar.gz>
# Builds a new project with the package on Linux distributions that can and can't start its native
# binary. The launcher must choose the right one, and every build must succeed.
set -euo pipefail

work=$(mktemp -d)
trap 'rm -rf "${work}"' EXIT
tar -xzf "$1" -C "${work}"
pack=$(cd "${work}"/wvlet-cli-* && pwd)

# check <image> <command that prepares it> <expected choice>
check() {
  local log
  log=$(docker run --rm -e WVLET_NATIVE=debug -v "${pack}:/opt/wvlet:ro" "$1" sh -ec "
    { $2; } > /tmp/log 2>&1 || { tail /tmp/log; exit 1; }
    cd /tmp
    /opt/wvlet/bin/wvlet init shop
    cd shop
    /opt/wvlet/bin/wvlet build
    /opt/wvlet/bin/wvlet run --format csv 'from daily_revenue'" 2>&1) || {
    echo "${log}" >&2
    echo "error: the package does not work on $1 ($2)" >&2
    exit 1
  }
  if [ "$(grep -c "^wvlet: running $3" <<< "${log}")" != 3 ]; then
    echo "${log}" >&2
    echo "error: expected 'running $3' on $1 ($2)" >&2
    exit 1
  fi
  echo "$1 ($2): $(grep -m1 '^wvlet: running' <<< "${log}")"
}

libraries='apt-get update && apt-get install -y libcurl4 zlib1g tzdata'
check ubuntu:22.04 "${libraries}" natively
check debian:trixie-slim 'apt-get update && apt-get install -y libcurl4t64 zlib1g tzdata' natively
check ubuntu:22.04 true 'on the JVM'
# It has the libraries, but its glibc (2.34) is older than the one the binary was linked with
check amazonlinux:2023 true 'on the JVM'
