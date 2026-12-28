#!/usr/bin/env bash
# Copies spec/tpch/data into a container of HiveServer2, for TPCHAgreementTest
# Usage: copy-tpch-to-hive.sh <container>
set -euo pipefail

folder=$(mktemp -d)
trap 'rm -rf "$folder"' EXIT
for file in "$(dirname "$0")"/../../spec/tpch/data/*.parquet; do
  table=$(basename "$file" .parquet)
  mkdir -p "$folder/wvlet-tpch/$table"
  cp "$file" "$folder/wvlet-tpch/$table/"
done
chmod -R a+rX "$folder"
docker cp "$folder/wvlet-tpch" "$1:/tmp/"
