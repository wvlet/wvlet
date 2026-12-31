/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.oltp.bench

import wvlet.lang.oltp.Isolation
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.OltpTestDirs
import wvlet.uni.test.UniTest

class OltpBenchTest extends UniTest:
  private def tiny(workload: String) = OltpBench.Options(
    workload = workload,
    clients = 4,
    seconds = 1,
    warmup = 0,
    records = 1000,
    warehouses = 2,
    customersPerDistrict = 30,
    items = 200
  )

  test("should run YCSB-A on the in-memory store") {
    val r = OltpBench.run(tiny("ycsb-a"))
    debug(r.report)
    (r.commits > 0L) shouldBe true
    r.kinds.map(_.kind) shouldBe Seq("read", "update")
    r.replicaLag.map(_.kind) shouldBe Some("replica-lag")
  }

  test("should run YCSB-B, mostly reads") {
    val r = OltpBench.run(tiny("ycsb-b"))
    debug(r.report)
    r.kinds.map(_.kind) shouldBe Seq("read", "update")
    val reads = r.kinds.find(_.kind == "read").get.count
    (reads > r.commits / 2) shouldBe true
  }

  test("should run TPC-C NewOrder and Payment on the disk store") {
    val o = tiny("tpcc").copy(
      target = "oltp-disk",
      dir = Some(OltpTestDirs.newDir("bench").toString)
    )
    val r = OltpBench.run(o)
    debug(r.report)
    r.kinds.map(_.kind) shouldBe Seq("new-order", "payment")
  }

  test("should run read-only and scan workloads on the rows of an earlier run") {
    val o = tiny("ycsb-c").copy(
      target = "oltp-disk",
      replica = false,
      dir = Some(OltpTestDirs.newDir("bench").toString)
    )
    OltpBench.run(o).kinds.map(_.kind) shouldBe Seq("read")
    val r = OltpBench.run(
      o.copy(workload = "scan", uniform = true, load = false, bufferMb = Some(64))
    )
    debug(r.report)
    r.kinds.map(_.kind) shouldBe Seq("scan")
    // A read of a missing row fails instead of counting as a fast one
    Seq("ycsb-c", "scan").foreach { w =>
      intercept[IllegalStateException](
        OltpBench.run(o.copy(workload = w, records = 100000, load = false))
      )
    }
  }

  test("should run YCSB-A on the replicated log") {
    val o = tiny("ycsb-a").copy(
      target = "oltp-replicated",
      dir = Some(OltpTestDirs.newDir("bench").toString)
    )
    val r = OltpBench.run(o)
    debug(r.report)
    (r.commits > 0L) shouldBe true
  }

  test("should keep TPC-C consistent with one client") {
    val target   = OltpTarget.inMemory(OltpConfig())
    val workload = TpccLite(warehouses = 1, customersPerDistrict = 30, items = 200)
    workload.load(target)
    val r = OltpBench.run(tiny("tpcc").copy(clients = 1), target, workload)
    r.kinds.map(_.kind) shouldBe Seq("new-order", "payment")
    workload.checkConsistency(target) shouldBe true
    target.close()
  }

  for iso <- Isolation.values do
    test(s"should keep TPC-C consistent with concurrent clients under ${iso}") {
      val target   = OltpTarget.inMemory(OltpConfig().withIsolation(iso))
      val workload = TpccLite(warehouses = 1, customersPerDistrict = 30, items = 200)
      workload.load(target)
      val r = OltpBench.run(tiny("tpcc").copy(clients = 8), target, workload)
      debug(r.report)
      r.kinds.map(_.kind) shouldBe Seq("new-order", "payment")
      workload.checkConsistency(target) shouldBe true
      target.close()
    }

  test("should run against Postgres when OLTP_BENCH_PG_URL is set") {
    if sys.env.get("OLTP_BENCH_PG_URL").isEmpty then
      skip("OLTP_BENCH_PG_URL is not set")
    val r = OltpBench.run(tiny("tpcc").copy(target = "postgres"))
    debug(r.report)
    (r.commits > 0L) shouldBe true
  }

end OltpBenchTest
