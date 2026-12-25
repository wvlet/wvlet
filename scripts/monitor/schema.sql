-- The tables of the monitor, for a connector of type oltp named monitor. See design/monitoring.md.
-- Rows are stored by column position: never change, reorder, or index the columns of a table that
-- has data. Add a table instead, or start a new store folder. Times are epoch milliseconds.

-- What is watched, and whether it answers
create table sources (
  name text, kind text, reachable boolean, checked_at bigint, last_seen_at bigint, error text, synced_at bigint,
  cpus int, memory_bytes bigint,
  primary key (name)
);

create table host_samples (
  sampled_at bigint, host text,
  cpu_percent double precision, load1 double precision, load5 double precision, load15 double precision,
  memory_used_bytes bigint, swap_used_bytes bigint, disk_used_bytes bigint, disk_total_bytes bigint,
  gpu_percent double precision, gpu_watts double precision, gpu_celsius double precision,
  running_tasks int, waiting_tasks int, containers int,
  primary key (sampled_at, host)
);

create table containers (
  host text, container_id text, name text, image text, created_at bigint, last_seen_at bigint, ended_at bigint,
  cpu_percent double precision, memory_bytes bigint,
  primary key (host, container_id)
);

create table tasks (
  id text, host text, kind text, state text, mode text, waits_for text, command text, folder text,
  step text, result text, log_path text, pid bigint,
  queued_at bigint, started_at bigint, ended_at bigint, last_seen_at bigint,
  primary key (id)
);
create index on tasks (state);

-- GitHub Actions. A run is one start of a workflow; a job has a row per attempt
create table ci_runs (
  run_id bigint, repository text, workflow text, event text, branch text, commit_sha text, title text, pr int,
  attempt int, state text, conclusion text, created_at bigint, started_at bigint, updated_at bigint,
  jobs_recorded_at bigint,
  primary key (run_id)
);
create index on ci_runs (state);

create table ci_jobs (
  job_id bigint, run_id bigint, workflow text, name text, attempt int, runner text, labels text,
  state text, conclusion text, queued_at bigint, started_at bigint, ended_at bigint,
  primary key (job_id)
);
create index on ci_jobs (run_id);
create index on ci_jobs (state);

create table ci_steps (
  job_id bigint, number int, name text, state text, conclusion text, started_at bigint, ended_at bigint,
  primary key (job_id, number)
);

-- Insert a row with the state requested to have a log fetched
create table ci_logs (
  job_id bigint, state text, requested_at bigint, fetched_at bigint, parts int, truncated boolean, error text,
  primary key (job_id)
);
create index on ci_logs (state);

create table ci_log_parts (
  job_id bigint, part int, fetched_at bigint, text text,
  primary key (job_id, part)
);

-- The output of tasks. Insert a row with the state requested to have it fetched, or fetched again
create table task_logs (
  task_id text, state text, requested_at bigint, fetched_at bigint, parts int, truncated boolean, error text,
  primary key (task_id)
);
create index on task_logs (state);

create table task_log_parts (
  task_id text, part int, fetched_at bigint, text text,
  primary key (task_id, part)
);
