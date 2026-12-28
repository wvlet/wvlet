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

import wvlet.lang.engine.plan.Optimization
import wvlet.uni.test.UniTest

/** A small run of HtapBench, so CI checks its queries and their rows, not its speed */
class HtapBenchTest extends UniTest:
  private val tiny = HtapBench.Options(
    rounds = 2,
    clients = 2,
    transactions = Some(5),
    warehouses = 2,
    customersPerDistrict = 30,
    items = 200,
    orders = 40
  )

  test("should run transactions and analytic queries on the same tables") {
    val r = HtapBench.run(tiny)
    debug(r.report)
    r.rounds.map(_.side) shouldBe Seq("txn", "direct", "direct", "txn")
    r.rounds.map(_.txns.commits) shouldBe Seq.fill(4)(20L)
    r.rounds.map(_.txns.consistent) shouldBe Seq.fill(4)(Some(true))
    r.rounds.filter(_.side == "txn").flatMap(_.samples) shouldBe Nil
    r.rounds.filter(_.side == "direct").forall(_.samples.nonEmpty) shouldBe true
    // A direct scan sees every commit before it: the one heartbeat it may lack is still in flight
    r.rounds.flatMap(_.samples).forall(s => s.ageAtEnd >= 0) shouldBe true
  }

  test("should start queries at the given pace, and end the round without waiting for the next") {
    val o = HtapBench.parse(Seq("--query-millis=600000", "--side=direct:tables"))
    val r = HtapBench.run(tiny.copy(sides = o.sides, queryMillis = o.queryMillis))
    r.rounds.map(_.samples.size) shouldBe Seq(1, 1)
  }

  test("should wait for the mirror, and end with the store's rows in it") {
    val mirror = HtapBench.Side.parse("mirror:lstore,mirror={dir}/lstore,mirrorInterval=50ms")
    val r      = HtapBench.run(tiny.copy(sides = Seq(mirror)))
    r.rounds.map(_.side) shouldBe Seq("mirror", "mirror")
    r.rounds.forall(_.samples.nonEmpty) shouldBe true
  }

  test("should time lookups beside transactions, and on an idle store") {
    val sides = Seq(
      "plain:none",
      "fresh:none,mirror={dir}/lstore,mirrorInterval=50ms",
      "off:none,mirror={dir}/lstore,mirrorInterval=50ms,disable=oltp_mirror_scans"
    ).map(HtapBench.Side.parse)
    sides.last.disabled shouldBe Set(Optimization.OltpMirrorScans)
    sides.last.connectorProperties("/x").keySet shouldBe Set("mirror", "mirrorInterval")
    for clients <- Seq(0, 2) do
      val r = HtapBench.run(tiny.copy(rounds = 1, clients = clients, lookups = 1, sides = sides))
      debug(r.report)
      r.rounds.map(_.lookups.map(_.kind)) shouldBe
        Seq.fill(3)(Seq("key", "key-prefix", "index", "index-orders"))
      r.rounds.map(_.txns.commits) shouldBe Seq.fill(3)(clients * 10L)
  }

  test("should return the rows that were loaded") {
    val r    = HtapBench.run(tiny.copy(rounds = 0))
    val rows = tiny.workload.initialRows().flatMap((t, rs) => rs.map(t -> _)).toSeq

    def table(name: String): Seq[IndexedSeq[Long]] = rows.collect { case (`name`, row) =>
      row
        .toIndexedSeq
        .collect { case v: Long =>
          v
        }
    }
    val lines  = table("order_line")
    val orders = table("orders")
    orders.size shouldBe 2 * 10 * 40
    lines.size.toLong shouldBe orders.map(_(4)).sum

    r.loadedRows("lines") shouldBe
      lines
        .groupBy(_(3))
        .toSeq
        .sortBy(_._1)
        .map((n, ls) => IndexedSeq(n, ls.map(_(5)).sum, ls.map(_(6)).sum, ls.size.toLong))
    val small = lines.filter(_(5) <= 2)
    r.loadedRows("small-lines") shouldBe Seq(IndexedSeq(small.map(_(6)).sum, small.size.toLong))
    r.loadedRows("top-items") shouldBe
      lines
        .groupMapReduce(_(4))(_(6))(_ + _)
        .toSeq
        .sortBy((i, amount) => (-amount, i))
        .take(10)
        .map((i, amount) => IndexedSeq(i, amount))
    val sizes = orders.map(o => o.take(3) -> o(4)).toMap
    r.loadedRows("order-sizes") shouldBe
      lines
        .groupBy(l => sizes(l.take(3)))
        .toSeq
        .sortBy(_._1)
        .map((n, ls) => IndexedSeq(n, ls.size.toLong, ls.map(_(6)).sum))
    r.loadedRows("low-stock") shouldBe
      Seq(IndexedSeq(table("stock").count(_(2) < 20).toLong, 0L, 0L))
    r.loadedRows("balances") shouldBe (1L to 10L).map(d => IndexedSeq(d, -60000L, 60000L, 60L))
  }

  test("should read a side's name, what it reads, and its properties") {
    val s = HtapBench.Side.parse("fresh:lstore,mirror={dir}/m,engine.threads=4")
    s.name shouldBe "fresh"
    s.reads shouldBe HtapBench.Reads.LStore
    s.connectorProperties("/x") shouldBe Map("mirror" -> "/x/m")
    s.engineProperties("/x") shouldBe Map("lstore" -> "/x/lstore", "threads" -> "4")
    intercept[IllegalArgumentException](HtapBench.Side.parse("fresh"))
  }

  test("should load the same rows into PostgreSQL when OLTP_BENCH_PG_URL is set") {
    if sys.env.get("OLTP_BENCH_PG_URL").isEmpty then
      skip("OLTP_BENCH_PG_URL is not set")
    val pg = HtapBench.run(tiny.copy(target = "postgres"))
    pg.loadedRows shouldBe HtapBench.run(tiny.copy(rounds = 0)).loadedRows
  }

end HtapBenchTest
