package wvlet.lang.oltp.pg.bench

import wvlet.uni.test.UniTest

class PgBenchTest extends UniTest:
  test("should run both workloads over the wire for a moment") {
    for w <- Seq("select", "update") do
      val r = PgBench.run(
        PgBench.Options(workload = w, scale = 1, clients = 2, seconds = 1, warmup = 0)
      )
      (r.txns > 0) shouldBe true
  }
