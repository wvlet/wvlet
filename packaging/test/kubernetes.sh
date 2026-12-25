#!/usr/bin/env bash
# Run packaging/kubernetes/cluster.yaml with the image given in the current kubectl context, a
# throwaway cluster, and restart its workers while queries run
set -euo pipefail
image=$1
here=$(cd "$(dirname "$0")" && pwd)
trap 'status=$?; kill $(jobs -p) 2> /dev/null || true
  [ ${status} -eq 0 ] || { kubectl get pods,events; kubectl logs wvlet-server-0 --tail 40; kubectl logs wvlet-worker-0 --tail 40; }' EXIT

export WVLET_API_KEY=kubernetes-test
hash=$(printf %s "${WVLET_API_KEY}" | sha256sum | cut -d' ' -f1)
kubectl create secret generic wvlet-cluster-token --from-literal=token="$(openssl rand -hex 32)"
kubectl create secret generic wvlet-access --from-literal=access.json="{}" \
  --from-literal=api-keys.json="{\"keys\": [{\"sha256\": \"${hash}\", \"user\": \"test\", \"admin\": true}]}"
# Only what depends on the size of the test machine differs from the example
sed -e "s|ghcr.io/wvlet/wvlet:VERSION|${image}|" -e 's/replicas: 3/replicas: 2/' \
  -e 's/cpu: .*/cpu: 100m/' -e 's/memory: .*/memory: 1500Mi/' -e 's/storage: .*/storage: 1Gi/' \
  "${here}/../kubernetes/cluster.yaml" | kubectl apply -f -
kubectl rollout status statefulset/wvlet-server --timeout 180s
kubectl rollout status statefulset/wvlet-worker --timeout 180s
kubectl port-forward service/wvlet-server 19090:9090 > /dev/null &
python3 "${here}/check_cluster.py" http://127.0.0.1:19090 2 /data/lineitem.parquet \
  sh -c 'kubectl rollout restart statefulset/wvlet-worker && kubectl rollout status statefulset/wvlet-worker --timeout 240s'
