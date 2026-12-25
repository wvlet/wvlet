#!/usr/bin/env bash
# Downloads the parser of Apache Hive and what it needs into a folder, for HiveSyntaxTest
# Usage: fetch-hive-parser.sh <folder>
set -euo pipefail

lib="$1"
mkdir -p "$lib"
cd "$lib"
while read -r sha256 path; do
  jar=$(basename "$path")
  [ -f "$jar" ] || curl -fsSL --retry 5 -o "$jar" "https://repo1.maven.org/maven2/${path}"
  echo "${sha256}  ${jar}" | shasum -a 256 -c -
done <<EOF
ce3fc8ecb10f39e9a3cddcbb2ce350d272d9cd3d0b1e18e6fe73c3b9389c8734 org/antlr/antlr-runtime/3.5.2/antlr-runtime-3.5.2.jar
50f11b09f877c294d56f24463f47d28f929cf5044f648661c0f0cfbae9a2f49c commons-lang/commons-lang/2.6/commons-lang-2.6.jar
7b96bf3ee68949abb5bc465559ac270e0551596fa34523fddf890ec418dde13c org/apache/commons/commons-lang3/3.14.0/commons-lang3-3.14.0.jar
6d4e2b5a118aab62e6e5e29d185a0224eed82c85c40ac3d33cf04a270c3b3744 com/google/guava/guava/32.1.3-jre/guava-32.1.3-jre.jar
a964d4daa054c9615bbafb4553efbb140fa7fb9ac6f358a24393f183a5703438 org/apache/hadoop/hadoop-client-api/3.4.1/hadoop-client-api-3.4.1.jar
f6a800a159f918670db533606d33560d6c13b7e13f14eda493280ae33b9eeb2f org/apache/hadoop/hadoop-client-runtime/3.4.1/hadoop-client-runtime-3.4.1.jar
8e62f91679455f2dcb4810ea4d29910968bfbf819dc64e1900afd0322b0f18f5 org/apache/hive/hive-common/4.1.0/hive-common-4.1.0.jar
c7e2dbd0792a3dc562ee4998a2826427e92e919a1c8b69d884ef039224bd0079 org/apache/hive/hive-parser/4.1.0/hive-parser-4.1.0.jar
2a990462ad07fd58d0c03ff535254aca207879b78d69d5512a8cd2a96eccd778 org/apache/hive/hive-storage-api/4.1.0/hive-storage-api-4.1.0.jar
d3ef575e3e4979678dc01bf1dcce51021493b4d11fb7f1be8ad982877c16a1c0 org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar
EOF
