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
package wvlet.lang.oltp.pg.bench

import wvlet.lang.oltp.Isolation
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.pg.PgSchema
import wvlet.lang.oltp.pg.PgServer
import wvlet.lang.oltp.pg.PgServerConfig
import wvlet.uni.test.UniTest

class PgBenchTest extends UniTest:
  private def tiny(workload: String) = PgBench.Options(
    workload = workload,
    scale = 1,
    clients = 2,
    seconds = 1,
    warmup = 0
  )

  test("should run every workload over the wire for a moment") {
    for w <- Seq("select", "update", "ycsb-a", "ycsb-b") do
      val r = PgBench.run(tiny(w))
      (r.txns > 0) shouldBe true
  }

  test("should run against a front end that is already serving") {
    val store  = OltpStore.inMemory()
    val server = PgServer.start(
      store,
      PgServerConfig()
        .withPort(0)
        .withTables(
          PgSchema.parse(
            "create table pgbench_accounts (aid bigint primary key, bid integer, " +
              "abalance integer, filler text)"
          )
        )
    )
    try
      val r = PgBench.run(
        tiny("ycsb-a").copy(
          target = "remote",
          pgUrl = Some(s"jdbc:postgresql://127.0.0.1:${server.port}/oltp")
        )
      )
      (r.txns > 0) shouldBe true
    finally
      server.close()
      store.close()
  }

  for iso <- Isolation.values do
    test(
      s"should run TPC-C NewOrder and Payment over the wire under ${iso}, keeping it consistent"
    ) {
      val r = PgBench.run(
        tiny("tpcc").copy(
          clients = 4,
          isolation = iso,
          warehouses = 1,
          customersPerDistrict = 30,
          items = 200
        )
      )
      debug(r.report)
      r.kinds.map(_.kind) shouldBe Seq("new-order", "payment")
      r.consistent shouldBe Some(true)
    }

  test("should run TPC-C against Postgres when OLTP_BENCH_PG_URL is set") {
    if sys.env.get("OLTP_BENCH_PG_URL").isEmpty then
      skip("OLTP_BENCH_PG_URL is not set")
    val r = PgBench.run(
      tiny("tpcc").copy(target = "postgres", warehouses = 1, customersPerDistrict = 30, items = 200)
    )
    r.consistent shouldBe Some(true)
  }

end PgBenchTest
