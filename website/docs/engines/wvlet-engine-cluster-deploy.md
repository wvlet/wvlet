---
sidebar_label: Deploying a Cluster
description: "Run a Wvlet cluster as systemd services, in containers, or on Kubernetes, and upgrade it without failing queries on its workers."
---

# Deploying a Cluster

[Running on a Cluster](wvlet-engine-cluster.md) starts a server and its workers by hand. To keep them running, use one of these (for a server without workers, see [Set Up a Server](../usage/server-setup.md)):

- [systemd](#systemd), on Linux hosts you manage
- [The container image](#container-image), with any container tool
- [Kubernetes](#kubernetes)

In all three, a worker that is stopped finishes its tasks before it exits, so restarting workers doesn't fail queries. Every host or container must run the same version of Wvlet, and see the data files at the same path.

For data in an object store, give the server and every worker credentials for it, and start the server with `--allow-remote <prefix>`, such as `--allow-remote s3://my-bucket/data/`. A server reads no [remote files](../usage/remote-server.md#remote-files) otherwise.

## Sign-in files

A server that listens beyond its own host needs users. This creates an admin with an API key, for any of the setups below:

```bash
KEY=$(openssl rand -base64 32)   # the admin signs in with this; keep it
HASH=$(printf %s "$KEY" | shasum -a 256 | cut -d' ' -f1)
echo "{\"keys\": [{\"sha256\": \"$HASH\", \"user\": \"admin\", \"admin\": true}]}" > api-keys.json
echo '{}' > access.json
openssl rand -hex 32 > cluster-token
```

`access.json` grants nothing yet, so only the admin can run queries. See [users and sign-in](../usage/remote-server.md#users-and-sign-in) and [access control](../usage/remote-server.md#access-control) to add people.

## systemd

On each host:

1. Extract a [release package](../usage/install.md#release-packages) with a bundled runtime to `/opt/wvlet`, and create a user:

   ```bash
   sudo mkdir -p /opt/wvlet /etc/wvlet
   sudo tar -xzf wvlet-cli-<version>-linux-x64.tar.gz -C /opt/wvlet --strip-components 1 --no-same-owner
   sudo useradd --system --home-dir /var/lib/wvlet wvlet
   ```

2. Copy `cluster-token` to `/etc/wvlet/`, and on the server's host also `api-keys.json` and `access.json`.

3. Write the settings to `/etc/wvlet/wvlet.env`. `<server>` is the server's host name:

   ```bash title='/etc/wvlet/wvlet.env'
   WVLET_CLUSTER_TOKEN_FILE=/etc/wvlet/cluster-token
   WVLET_COORDINATOR=http://<server>:9091
   WVLET_SERVER_OPTS=--host 0.0.0.0 --api-keys /etc/wvlet/api-keys.json --access-policy /etc/wvlet/access.json
   WVLET_WORKER_OPTS=
   JAVA_OPTS=-XX:MaxRAMPercentage=70
   ```

   The server and the other workers reach a worker by its host name. If they can't resolve it, set `WVLET_WORKER_OPTS=--advertise <address>` on that worker.

   Without `JAVA_OPTS`, a process uses a quarter of the host's memory. If the server and a worker share a host, give each a smaller share.

4. Let only the service read the files:

   ```bash
   sudo chown root:wvlet /etc/wvlet/* && sudo chmod 640 /etc/wvlet/*
   ```

5. Install [`wvlet-server.service`](https://github.com/wvlet/wvlet/blob/main/packaging/systemd/wvlet-server.service) on the server's host, and [`wvlet-worker.service`](https://github.com/wvlet/wvlet/blob/main/packaging/systemd/wvlet-worker.service) on the workers, in `/etc/systemd/system/`. Then start them:

   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now wvlet-server   # wvlet-worker on the workers
   ```

Open port 9091 on the server's host to the workers, and port 9092 on the workers to the server and each other. `journalctl -u wvlet-worker` shows a worker's log.

`systemctl stop wvlet-worker` waits for the worker's tasks, up to 5 minutes. To change that, set `--drain-seconds` in `WVLET_WORKER_OPTS`, and `TimeoutStopSec` to a little more with `systemctl edit wvlet-worker`.

## Container image

`ghcr.io/wvlet/wvlet:<version>` runs `wvlet` on x64 and arm64 Linux. It works in `/work`, as user 1000:

```bash
docker run --rm ghcr.io/wvlet/wvlet:<version> version
```

- A process uses up to 75% of its container's memory limit as Java heap. If you set `JAVA_OPTS`, add `-XX:MaxRAMPercentage=75` or an `-Xmx` to it, since it replaces the image's own.
- Mount a disk at `/tmp`, where operators and results that don't fit in memory go.
- Give a stopped worker time to finish its tasks: `docker stop -t 330`.
- Start a worker with `--advertise <address>`, since the server and the other workers can't usually resolve a container's own host name. Between hosts, also set `--port` and publish that port.

## Kubernetes

[`cluster.yaml`](https://github.com/wvlet/wvlet/blob/main/packaging/kubernetes/cluster.yaml) is an example with one server and three workers.

1. Create the secrets from the [sign-in files](#sign-in-files):

   ```bash
   kubectl create secret generic wvlet-cluster-token --from-file=token=cluster-token
   kubectl create secret generic wvlet-access --from-file=api-keys.json --from-file=access.json
   ```

2. Download the example, set the version, and adjust the CPU, memory, and storage. Mount your data in both StatefulSets, at the same path, unless it is in an object store.

   ```bash
   curl -fsSLO https://raw.githubusercontent.com/wvlet/wvlet/main/packaging/kubernetes/cluster.yaml
   sed -i.bak "s/wvlet:VERSION/wvlet:<version>/" cluster.yaml
   ```

3. Start the cluster:

   ```bash
   kubectl apply -f cluster.yaml
   kubectl rollout status statefulset/wvlet-worker
   ```

4. Open the web UI at `http://localhost:9090` and sign in with the API key:

   ```bash
   kubectl port-forward service/wvlet-server 9090
   ```

   For regular use, put an ingress that terminates TLS in front of port 9090 of the `wvlet-server` service.

**Scale** with `kubectl scale statefulset/wvlet-worker --replicas 5`. Pods that Kubernetes removes finish their tasks first. The example needs no `preStop` hook for that, since the worker handles the `SIGTERM` that Kubernetes sends. `terminationGracePeriodSeconds` has to stay longer than `--drain-seconds`.

**Encrypt the connections** with a certificate for `wvlet-server` and each worker's name (`wvlet-worker-0.wvlet-worker`, and so on). Mount it in both StatefulSets, set the [`WVLET_CLUSTER_TLS_*` variables](wvlet-engine-cluster.md#encrypt-the-connections), use `https` in `--coordinator`, and add `scheme: HTTPS` to the workers' probes.

## Upgrade

Workers join only a server of their own version, so upgrade both together: first the server, then the workers. The queries that are running when the server restarts fail. Until the first new worker joins, queries run on the server. With `--cluster-mode cluster` they wait for a worker, for up to 60 seconds.

With systemd, replace the package while the service is stopped. Remove the old one first, or the files of both versions mix:

```bash
sudo systemctl stop wvlet-worker   # wvlet-server on the server's host
sudo rm -rf /opt/wvlet && sudo mkdir /opt/wvlet
sudo tar -xzf wvlet-cli-<version>-linux-x64.tar.gz -C /opt/wvlet --strip-components 1 --no-same-owner
sudo systemctl start wvlet-worker
```

On Kubernetes, change the version in `cluster.yaml` and apply it again.

To change only the workers' settings, restart them: systemd hosts one at a time, or `kubectl rollout restart statefulset/wvlet-worker`, which does the same. No query fails.
