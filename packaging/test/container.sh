#!/usr/bin/env bash
# Run a server and two workers from the container image given, and stop a worker while queries run
set -euo pipefail
image=$1
here=$(cd "$(dirname "$0")" && pwd)
net=wvlet-test
work=$(mktemp -d)
names=(wvlet-test-server wvlet-test-w1 wvlet-test-w2)
cleanup() {
  status=$?
  if [ ${status} -ne 0 ]; then
    for n in "${names[@]}"; do echo "--- ${n}"; docker logs "${n}" 2>&1 | tail -40 || true; done
  fi
  docker rm -f "${names[@]}" > /dev/null 2>&1 || true
  docker network rm "${net}" > /dev/null 2>&1 || true
  rm -rf "${work}"
}
trap cleanup EXIT

docker run --rm "${image}" version
# The startup cache must match the runtime and jars in the image
docker run --rm -e JAVA_OPTS="-XX:AOTMode=on" "${image}" run -c "from [[1]] as t(x)" > /dev/null

export WVLET_API_KEY=container-test
hash=$(printf %s "${WVLET_API_KEY}" | sha256sum | cut -d' ' -f1)
echo "{\"keys\": [{\"sha256\": \"${hash}\", \"user\": \"test\", \"admin\": true}]}" > "${work}/api-keys.json"
echo "{}" > "${work}/access.json"
chmod 755 "${work}" && chmod 644 "${work}"/*.json
docker network create "${net}" > /dev/null
run() { docker run -d --network "${net}" -e WVLET_CLUSTER_TOKEN=container-test --name "$@" > /dev/null; }
run wvlet-test-server -p 127.0.0.1:19090:9090 -v "${work}:/etc/wvlet:ro" \
  "${image}" server --host 0.0.0.0 --api-keys /etc/wvlet/api-keys.json --access-policy /etc/wvlet/access.json --cluster-port 9091 --cluster-host 0.0.0.0
for w in wvlet-test-w1 wvlet-test-w2; do
  run "${w}" "${image}" cluster worker --coordinator http://wvlet-test-server:9091 --advertise "${w}"
done
python3 "${here}/check_cluster.py" http://127.0.0.1:19090 2 /data/lineitem.parquet \
  docker stop -t 60 wvlet-test-w1
code=$(docker inspect -f '{{.State.ExitCode}}' wvlet-test-w1)
[ "${code}" = 0 ] || { echo "FAILED: the stopped worker exited with ${code}"; exit 1; }
