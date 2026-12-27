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
package wvlet.lang.runner.bench

import wvlet.lang.oltp.Isolation
import wvlet.uni.test.UniTest

/**
  * A small run of each in-process O1 target, so CI checks the workload code. Each runs a fixed
  * number of transactions, so that no assertion depends on the speed of the machine
  */
class O1BenchTest extends UniTest:
  private def tiny(target: String, workload: String) = O1Bench.Options(
    target = target,
    workload = workload,
    clients = 2,
    transactions = Some(5),
    records = 1000,
    warehouses = 1,
    customersPerDistrict = 30,
    items = 200
  )

  for target <- Seq("wvlet", "api") do
    test(s"should run YCSB-A through ${target}") {
      val r = O1Bench.run(tiny(target, "ycsb-a"))
      debug(r.report)
      r.kinds.map(_.kind) shouldBe Seq("read", "update")
    }

    for iso <- Isolation.values do
      test(s"should keep TPC-C consistent through ${target} under ${iso}") {
        val r = O1Bench.run(tiny(target, "tpcc").copy(clients = 4, isolation = iso))
        debug(r.report)
        r.kinds.map(_.kind) shouldBe Seq("new-order", "payment")
        r.consistent shouldBe Some(true)
      }

  test("should reuse the plans of YCSB statements and transaction blocks") {
    val r = O1Bench.run(tiny("wvlet", "tpcc").copy(clients = 1, transactions = Some(12)))
    debug(r.report)
    val tries = r.attempts.map(a => a.kind -> a.count).toMap
    // Payment has one shape. NewOrder has 11, one per line count (5 to 15), so 12 repeat one
    (tries.getOrElse("payment/hit", 0L) > 0L) shouldBe true
    (tries.getOrElse("new-order/hit", 0L) > 0L) shouldBe true
    (tries.getOrElse("payment/miss", 0L) <= 1L) shouldBe true
  }

  test("should compile every statement without the plan cache") {
    val r = O1Bench.run(tiny("wvlet", "ycsb-b").copy(clients = 1, planCache = false))
    r.attempts.map(_.kind) shouldBe Seq("read/miss", "update/miss")
  }

end O1BenchTest
