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
