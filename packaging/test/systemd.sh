#!/usr/bin/env bash
# Install the package given and the systemd units on this machine, a throwaway one, and stop the
# worker while queries run
set -euo pipefail
package=$1
here=$(cd "$(dirname "$0")" && pwd)
trap '[ $? -eq 0 ] || { systemctl status wvlet-server wvlet-worker --no-pager -n 40; sudo journalctl -u wvlet-server -u wvlet-worker --no-pager -n 60; }' EXIT

export WVLET_API_KEY=systemd-test
hash=$(printf %s "${WVLET_API_KEY}" | sha256sum | cut -d' ' -f1)
sudo useradd --system --home-dir /var/lib/wvlet wvlet
sudo mkdir -p /opt/wvlet /etc/wvlet /srv/wvlet
sudo tar -xzf "${package}" -C /opt/wvlet --strip-components 1
sudo cp -p "${here}/../../spec/tpch/data/lineitem.parquet" /srv/wvlet/
sudo chmod -R a+rX /srv/wvlet
openssl rand -hex 32 | sudo tee /etc/wvlet/cluster-token > /dev/null
echo "{\"keys\": [{\"sha256\": \"${hash}\", \"user\": \"test\", \"admin\": true}]}" |
  sudo tee /etc/wvlet/api-keys.json > /dev/null
echo '{}' | sudo tee /etc/wvlet/access.json > /dev/null
sudo tee /etc/wvlet/wvlet.env > /dev/null <<'ENV'
WVLET_CLUSTER_TOKEN_FILE=/etc/wvlet/cluster-token
WVLET_COORDINATOR=http://localhost:9091
WVLET_SERVER_OPTS=--host 0.0.0.0 --api-keys /etc/wvlet/api-keys.json --access-policy /etc/wvlet/access.json
WVLET_WORKER_OPTS=--advertise localhost
JAVA_OPTS=-XX:MaxRAMPercentage=25
ENV
sudo chown root:wvlet /etc/wvlet/* && sudo chmod 640 /etc/wvlet/*
sudo cp "${here}"/../systemd/*.service /etc/systemd/system/
systemd-analyze verify /etc/systemd/system/wvlet-{server,worker}.service
sudo systemctl daemon-reload
sudo systemctl start wvlet-server wvlet-worker
python3 "${here}/check_cluster.py" http://127.0.0.1:9090 1 /srv/wvlet/lineitem.parquet \
  sudo systemctl restart wvlet-worker
# The worker leaves through the server, so one after the other
sudo systemctl stop wvlet-worker
sudo systemctl stop wvlet-server
for s in wvlet-worker wvlet-server; do
  result=$(systemctl show -p Result --value ${s})
  [ "${result}" = success ] || { echo "FAILED: ${s} stopped with ${result}"; exit 1; }
done
echo OK
