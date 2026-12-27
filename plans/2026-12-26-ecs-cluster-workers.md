# Cluster workers on AWS ECS

## Goals

- The workers that `wvlet server --cluster-workers 0-8` starts can run as ECS tasks, so that a query gets more CPUs than the server's host has, and nothing is paid for while no query needs them.
- No query fails because the cluster shrinks, and no container goes on costing money after its server is gone.

## Background

- `WorkerScaler` decides how many workers there are and starts them through a `WorkerStarter`. The only one starts processes on the server's host.
- The launcher of task pools has a signed ECS client. Its requests can be read by everyone in the AWS account with `ecs:DescribeTasks`.
- On Fargate, a container is killed at most 120 seconds after its SIGTERM (`stopTimeout`, 30 by default), and a Spot task gets a notice of two minutes.
- A local worker ends with the server because its stdin closes. A container has no such tie.

## Design

Lane: Standard. The direction is approved with the goal, so this is an FYI.

- **User flow**
  - An operator registers a task definition with the `ghcr.io/wvlet/wvlet` image of the server's version, and with the cluster token as a secret.
  - They describe it in a file (region, cluster, task definition, subnets, CPUs, and the coordinator's URL as containers reach it), and start the server with `--cluster-workers 0-8 --cluster-worker-launcher workers.json`.
  - Queries wait while a container starts. If none can start, they fail, and the server's log has the reason that ECS gives.
  - To back out, remove the option. The server stops its containers as it stops.
- **The token** never leaves the secret: the overrides hold only the coordinator's URL, the worker's id, its slots, its port, and time limits.
- **Address**: a worker in a task with the network mode `awsvpc` advertises the private IP from the task's metadata, unless `--advertise` is given. Public IPs are never asked for, and the file has no setting for them.
- **Scaling down has no deadline**: the coordinator releases a worker once no query needs it, and its process ends by itself. SIGTERM is only for Spot interruptions, operators, and a server that stops.
- **A drain on SIGTERM** gets 110 seconds, so that a worker ends by itself before Fargate kills it. If a query still needs it then, it is a lost worker: its tasks run again, or the query does.
- **Orphans**: `startedBy` names the coordinator's URL (hashed). The server stops tasks with it that it doesn't know, at its start and every 5 minutes, and never any other task. A worker also ends by itself after 5 minutes without its coordinator.
- **Another version** in the image is refused as the worker joins, and the server's log names both versions.
- The calls of ECS move from the pools' launcher to a class that both use.
- **Tests**: a fake ECS endpoint that starts real worker processes: 0 → N → 0 under queries, SIGTERM during queries, a lost answer, orphans, and failing starts.

## Alternatives and Why Not?

- An ECS service whose desired count the server changes: ECS chooses which task to stop, also one that a query needs.
- The settings in the machines file: that file turns on tasks and pools, which a cluster doesn't need.
- Adopting the workers of a server that restarted: they drain, and new ones start. Knowing them again needs stored state.
