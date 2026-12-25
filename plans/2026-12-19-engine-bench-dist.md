# engine-bench dist and GPU verification

## Goals

- Run the multi-host TPC-H bench from the packed `engine-bench` CLI with typed, documented options, as #3384 did for the single-engine suites, instead of a test class driven by 18 `WVLET_DIST_BENCH_*` environment variables.
- Confirm that `engine-bench tpch --gpu` and `--gpu-ab` from #3384 work on a CUDA DGX Spark, and fix them if not.

## Background

- `DistributedTPCHBench` is a skipped-unless-configured test in wvlet-engine's JVM tests; it runs through `sbt engineJVM/testOnly`, and a misspelled variable silently runs the defaults.
- Everything it uses (HttpCluster, WorkerLauncher, ClusterWorkerMain, BenchmarkQueries) is in wvlet-engine's main sources, which wvlet-bench already depends on.
- Remote workers run on this JVM's class path, copied to ssh hosts with rsync at the same paths; the packed `lib/` folder works for that as well as sbt's class path.
- The spark1 scripts (`run-dist2n-exp.sh`, `run-vleft.sh`) live outside the repository and call sbt with the variables; in the repo only `design/distributed.md` names them.

## Design

- Lane: Express — internal bench tooling, no user-facing behaviour, no always-gate area.
- `engine-bench dist --data <dir> [--workers local@a,ssh:h@b] [--sf] [--queries] [--runs] [--slots] [--tasks] [--buckets] [--disable] ...`: one option per former variable, same defaults, `--help` text from the old Scaladoc.
- Same outputs under `target/distributed-bench` (`tpch.tsv`, `progress.tsv`, `stages.tsv`, `tasks.tsv`, `<q>.plan`), with `--out-dir` to move them; adds `env.txt` with the command line, machine, JVM, and cluster settings.
- Runs in a started JVM like the other commands, so `--heap` and `--jvm-opt` set the coordinator's JVM; `--jvms` stays 1.
- Remove the test class; update `design/distributed.md` to the new command. The spark1 scripts get rewritten to call the command when they're next used (not in the repo).
- Check: SF1 two queries locally, old harness (from main) vs new command, same rows digest and matched=true.
- GPU: on a Spark, `engineGpu/pack`, then `tpch --sf 1 --queries q1,q3,q6 --gpu` and `--gpu-ab <feature>`; reports written and row contents equal to the CPU run (`--contents`). Fixes go in this PR; otherwise the result goes in the PR body.

## Alternatives and Why Not?

- Keep the test and add a CLI wrapper that sets variables: two entry points for one bench.
- Fold into `tpch --cluster`: that runs in-JVM clusters against DuckDB; the multi-host run has different options and outputs.
