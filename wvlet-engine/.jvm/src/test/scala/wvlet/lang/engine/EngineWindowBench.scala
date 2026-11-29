package wvlet.lang.engine

import wvlet.uni.test.UniTest

/**
  * Opt-in benchmark of window queries over TPC-H data (`engine-bench/window/`), one per window
  * rewrite and adverse cases for each, on the engine and DuckDB. Takes the environment variables of
  * [[EngineTPCHBench]]; `WVLET_ENGINE_BENCH_AB=<toggle>` gives the ablation of one rewrite.
  *
  * {{{
  *   WVLET_ENGINE_BENCH_SF=1 ./sbt "engineJVM/testOnly *EngineWindowBench"
  * }}}
  */
class EngineWindowBench extends UniTest:
  import EngineTPCHBench.*

  test("time window queries on the engine and DuckDB") {
    BenchOptions.fromEnv() match
      case None =>
        ignore("Set WVLET_ENGINE_BENCH_SF=<scale factor> (e.g. 1) to run the engine benchmark")
      case Some(opts) =>
        runBench(
          "tpch-window",
          "wvlet-engine/.jvm/src/test/resources/engine-bench/window",
          prepareData(opts.sf),
          tables,
          opts
        )
  }

end EngineWindowBench
