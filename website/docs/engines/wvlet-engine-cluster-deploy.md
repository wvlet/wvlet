---
sidebar_label: Deploying a Cluster
description: "Run a Wvlet cluster as systemd services, in containers, or on Kubernetes, and upgrade it without failing queries on its workers."
---

# Deploying a Cluster

[Running on a Cluster](wvlet-engine-cluster.md) starts a server and its workers by hand. To keep them running, use one of these (for a server without workers, see [Set Up a Server](../usage/server-setup.md)):

- [systemd](#systemd), on Linux hosts you manage
- [The container image](#container-image), with any container tool
- [Kubernetes](#kubernetes)
- [AWS ECS](#aws-ecs), where the server starts and stops the workers as queries need them

In all of them, a worker that is stopped finishes its tasks before it exits, so restarting workers doesn't fail queries. Every host or container must run the same version of Wvlet, and see the data files at the same path.

For data in an object store, give the server and every worker credentials for it, and allow the server to read it with `"allowRemote": ["s3://my-bucket/data/"]` in `server.jsonc`. A server reads no [remote files](../usage/remote-server.md#remote-files) otherwise.

*Not released yet: newer than 2027.1.0 (the names of the server commands; see [`wvlet server`](../usage/cli-reference.md#wvlet-server) for those of 2027.1.0).*

## Server files

The server reads its [settings](../usage/remote-server.md#server-settings) from files with fixed names. These let it listen beyond its own host, for users and for workers. Such a server needs users, so this also creates an admin with an API key:

```bash
KEY=$(openssl rand -base64 32)   # the admin signs in with this; keep it
HASH=$(printf %s "$KEY" | shasum -a 256 | cut -d' ' -f1)
echo "{\"keys\": [{\"sha256\": \"$HASH\", \"user\": \"admin\", \"admin\": true}]}" > api-keys.json
echo '{}' > access.json
echo '{ "host": "0.0.0.0", "clusterHost": "0.0.0.0", "clusterPort": 9091 }' > server.jsonc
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

2. Copy `cluster-token` to `/etc/wvlet/`. On the server's host, also install the server's files:

   ```bash
   sudo install -d -m 700 -o wvlet -g wvlet /var/lib/wvlet /var/lib/wvlet/.wvlet /var/lib/wvlet/.wvlet/server
   sudo install -m 600 -o wvlet -g wvlet server.jsonc api-keys.json access.json /var/lib/wvlet/.wvlet/server/
   ```

3. Write the settings to `/etc/wvlet/wvlet.env`. `<server>` is the server's host name:

   ```bash title='/etc/wvlet/wvlet.env'
   WVLET_CLUSTER_TOKEN_FILE=/etc/wvlet/cluster-token
   WVLET_COORDINATOR=http://<server>:9091
   WVLET_WORKER_OPTS=
   JAVA_OPTS=-XX:MaxRAMPercentage=70
   ```

   The server and the other workers reach a worker by its host name. If they can't resolve it, set `WVLET_WORKER_OPTS=--advertise <address>` on that worker.

   Without `JAVA_OPTS`, a process uses a quarter of the host's memory. If the server and a worker share a host, give each a smaller share.

4. Let only the service read these files:

   ```bash
   sudo chown root:wvlet /etc/wvlet/* && sudo chmod 640 /etc/wvlet/*
   ```

5. Install [`wvlet-server.service`](https://github.com/wvlet/wvlet/blob/main/packaging/systemd/wvlet-server.service) on the server's host, and [`wvlet-worker.service`](https://github.com/wvlet/wvlet/blob/main/packaging/systemd/wvlet-worker.service) on the workers, in `/etc/systemd/system/`. Take them from the tag of the release that you run, since their commands can differ. Then start them:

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

- A server reads its files from `~/.wvlet/server/`. To keep them on the host, mount a folder that has `server/` in it, and name it: `-v /srv/wvlet-config:/etc/wvlet -e WVLET_HOME=/etc/wvlet`. User 1000 must be able to read the files, and to write `access.json` for `grant` to work.
- A server keeps deployed projects and its job history in the [`server-state` folder](../usage/remote-server.md#server-state) of the same place, `~/.wvlet` or `WVLET_HOME`. Mount a disk there to keep them when the container is replaced, or [keep them in a bucket](../usage/remote-server.md#state-store). If the server can't write to that folder, name others on a disk with `projectsDir` and `jobsDir` in `server.jsonc`: it doesn't start otherwise.
- A process uses up to 75% of its container's memory limit as Java heap. If you set `JAVA_OPTS`, add `-XX:MaxRAMPercentage=75` or an `-Xmx` to it, since it replaces the image's own.
- Mount a disk at `/tmp`, where operators and results that don't fit in memory go.
- Give a stopped worker time to finish its tasks: `docker stop -t 330`.
- Start a worker with `--advertise <address>`, since the server and the other workers can't usually resolve a container's own host name. Between hosts, also set `--port` and publish that port.

## Kubernetes

[`cluster.yaml`](https://github.com/wvlet/wvlet/blob/main/packaging/kubernetes/cluster.yaml) is an example with one server and three workers.

1. Create the secrets from the [server files](#server-files):

   ```bash
   kubectl create secret generic wvlet-cluster-token --from-file=token=cluster-token
   kubectl create secret generic wvlet-access --from-file=api-keys.json --from-file=access.json
   ```

2. Download the example of the release that you run, set the version, and adjust the CPU, memory, and storage. Mount your data in both StatefulSets, at the same path, unless it is in an object store.

   The settings of `server.jsonc` are in the ConfigMap `wvlet-server` of the example. Add yours there. The server's pod has it and the secret `wvlet-access` in the folder `/etc/wvlet/server`, which the server can't write: change who may do what in the secret, since `grant` and `revoke` fail. To use a profile, mount its `profiles.json` as `/etc/wvlet/profiles.json`.

   ```bash
   curl -fsSLO https://raw.githubusercontent.com/wvlet/wvlet/v<version>/packaging/kubernetes/cluster.yaml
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

## AWS ECS

The server can start its workers as containers on [AWS ECS](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/Welcome.html) when queries need them, and stop them afterwards. Large queries then get many CPUs, and you pay for no worker while none runs. The server itself runs anywhere in the same private network, such as on an EC2 instance set up with [systemd](#systemd). A [template](../usage/aws.md) sets up both, with the steps below done.

1. Store the content of [`cluster-token`](#server-files) in AWS Secrets Manager:

   ```bash
   aws secretsmanager create-secret --name wvlet-cluster-token --secret-string "$(cat cluster-token)"
   ```

2. Register a task definition for the workers, with `aws ecs register-task-definition --cli-input-json file://worker-task.json`. The image must have the server's version of Wvlet:

   ```json title='worker-task.json'
   {
     "family": "wvlet-worker",
     "requiresCompatibilities": ["FARGATE"],
     "networkMode": "awsvpc",
     "cpu": "8192",
     "memory": "32768",
     "ephemeralStorage": { "sizeInGiB": 100 },
     "executionRoleArn": "arn:aws:iam::123456789012:role/wvlet-worker-execution",
     "taskRoleArn": "arn:aws:iam::123456789012:role/wvlet-worker",
     "containerDefinitions": [
       {
         "name": "wvlet",
         "image": "ghcr.io/wvlet/wvlet:<version>",
         "stopTimeout": 120,
         "secrets": [
           {
             "name": "WVLET_CLUSTER_TOKEN",
             "valueFrom": "arn:aws:secretsmanager:us-east-1:123456789012:secret:wvlet-cluster-token-AbCdEf"
           }
         ],
         "logConfiguration": {
           "logDriver": "awslogs",
           "options": {
             "awslogs-group": "/wvlet/workers",
             "awslogs-region": "us-east-1",
             "awslogs-stream-prefix": "worker"
           }
         }
       }
     ]
   }
   ```

   - The execution role reads the secret (`secretsmanager:GetSecretValue`) and writes the logs. Create the log group first.
   - The task role reads your data, such as `s3:GetObject` and `s3:ListBucket` on its bucket.
   - `ephemeralStorage` holds what doesn't fit in memory.

3. Describe where the workers run in a file beside the server's `server.jsonc`:

   ```json title='/var/lib/wvlet/.wvlet/server/workers.jsonc'
   {
     "launcher": "ecs",
     "region": "us-east-1",
     "cluster": "wvlet",
     "taskDefinition": "wvlet-worker",
     "container": "wvlet",
     "cpus": 8,
     "subnets": ["subnet-0123456789abcdef0"],
     "securityGroups": ["sg-0123456789abcdef0"],
     "coordinator": "http://10.0.1.5:9091"
   }
   ```

   `cpus` is the number of vCPUs in the task definition, and `coordinator` the server's private address with its cluster port. The [other settings](#settings-of-the-workers-on-ecs) are optional.

4. Set the most workers you want, and restart the server:

   ```jsonc title='/var/lib/wvlet/.wvlet/server/server.jsonc'
   {
     "host": "0.0.0.0",
     "clusterHost": "0.0.0.0",
     "clusterPort": 9091,
     "clusterWorkers": "0-8",
     "allowRemote": ["s3://my-bucket/data/"]
   }
   ```

   The server needs the [same AWS rights as for a pool](../usage/remote-server.md#pools-on-aws-ecs), for the task definition `wvlet-worker`.

5. Run a query with `use device cluster`. The first one waits while a container starts, about 20 seconds on Fargate with the image in Amazon ECR in the same region. The Cluster view of the web UI shows the workers as they join.

**Network**: workers get only private addresses, and no setting changes that. Their subnets need a way to the image, Secrets Manager, CloudWatch Logs, and your data: VPC endpoints or a NAT gateway. To use VPC endpoints only, copy the image to Amazon ECR. The security groups must let the workers reach port 9091 of the server, and let the server and the workers reach port 9092 of the workers. As they connect to each other by IP address, [encrypted connections](wvlet-engine-cluster.md#encrypt-the-connections) need a certificate for that address in each container.

**The token** is never sent to ECS. Everyone in the AWS account who may call `ecs:DescribeTasks` can see the server's address and the workers' ids, but not the token. To change the token, change the secret and the server's file, and restart the server.

**Stopping**: a worker that no query needs for 5 minutes leaves, and its container ends. No query fails or starts over because of it. If ECS stops a container for another reason, such as a Spot interruption, its worker has 110 seconds to finish its tasks, since Fargate kills a container after 120 seconds at most. If a query still needs it then, the tasks run again on other workers, or the query starts over. With [`clusterExchange`](wvlet-engine-cluster.md#keep-long-queries-going-when-a-worker-is-lost), long queries keep their finished tasks.

**When the server stops**, it stops its workers. If it crashes, they end by themselves after 5 minutes. If a server starts at the same `coordinator` address before that, it stops them and starts its own. It doesn't touch other ECS tasks, but two servers must not use the same address in one ECS cluster.

**If no worker starts**, queries fail with `the server couldn't start one`. The server's log has the reason that ECS gives, and the logs of the containers have the rest: `refused the cluster token` if the secret differs from the server's token, or `runs wvlet X, but the coordinator runs Y` if the image has another version.

### Settings of the workers on ECS

| Setting | Description |
|---------|-------------|
| `launcher` | `ecs`. Required |
| `region`, `cluster` | The AWS region and the ECS cluster. Required |
| `taskDefinition` | A family, `family:revision`, or an ARN. Required |
| `container` | The container in it that runs the Wvlet image. Required |
| `cpus` | The vCPUs of the task definition. Required |
| `subnets` | Where the workers run. Required |
| `securityGroups` | The security groups of the workers (default: that of the VPC) |
| `coordinator` | URL of the server's cluster port, as the workers reach it. Required |
| `capacityProvider` | Such as `FARGATE_SPOT`, in place of `launchType` (default: none) |
| `launchType` | `FARGATE` (default) or `EC2` |
| `port` | Port of the workers' pages (default: 9092) |
| `drainSeconds` | How long a worker that ECS stops may take to finish its tasks (default: 110). Keep it shorter than the container's `stopTimeout`, which may be longer than 120 seconds only on EC2 |
| `launchTimeoutSeconds` | How long a worker may take to join (default: 300) |
| `endpoint` | URL of the ECS API (default: the region's) |

## Upgrade

Workers join only a server of their own version, so upgrade both together: first the server, then the workers. The queries that are running when the server restarts fail. Until the first new worker joins, queries run on the server. With `"clusterMode": "cluster"` they wait for a worker, for up to 60 seconds.

With systemd, replace the package while the service is stopped. Remove the old one first, or the files of both versions mix:

```bash
sudo systemctl stop wvlet-worker   # wvlet-server on the server's host
sudo rm -rf /opt/wvlet && sudo mkdir /opt/wvlet
sudo tar -xzf wvlet-cli-<version>-linux-x64.tar.gz -C /opt/wvlet --strip-components 1 --no-same-owner
sudo systemctl start wvlet-worker
```

On Kubernetes, change the version in `cluster.yaml` and apply it again.

On AWS ECS, register the task definition with the new image, upgrade the server, and start it again. If `taskDefinition` names no revision, new workers use the latest one.

To change only the workers' settings, restart them: systemd hosts one at a time, or `kubectl rollout restart statefulset/wvlet-worker`, which does the same. No query fails.
