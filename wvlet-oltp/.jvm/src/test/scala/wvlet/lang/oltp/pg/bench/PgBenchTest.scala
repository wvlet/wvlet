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

import wvlet.uni.test.UniTest

class PgBenchTest extends UniTest:
  test("should run TPC-C against Postgres when OLTP_BENCH_PG_URL is set") {
    if sys.env.get("OLTP_BENCH_PG_URL").isEmpty then
      skip("OLTP_BENCH_PG_URL is not set")
    val r = PgBench.run(
      PgBench.Options(
        workload = "tpcc",
        clients = 2,
        seconds = 1,
        warmup = 0,
        warehouses = 1,
        customersPerDistrict = 30,
        items = 200
      )
    )
    r.consistent shouldBe Some(true)
  }

end PgBenchTest
