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
package wvlet.lang.engine

import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

import scala.util.Random

/**
  * `interval_depth` and `interval_merge` over random intervals: the engine's rows equal a sweep
  * computed here, and DuckDB's rows for the compiled SQL
  */
class EngineIntervalOperatorsTest extends UniTest:
  private val conformance = EngineConformance.tpch(OptimizerOptions().withValidatePlans(true))

  override def afterAll: Unit = conformance.close()

  private type Interval = (Option[Long], Option[Long])

  private def intervals(rnd: Random): Seq[Interval] =
    val n = 1 + rnd.nextInt(300)
    (0 until n).map { _ =>
      def bound: Option[Long] =
        if rnd.nextInt(40) == 0 then
          None
        else
          Some(rnd.nextInt(200).toLong)
      val s = bound
      val e = s.map(v => v + rnd.nextInt(30) - 3).orElse(bound)
      (s, e)
    }

  private def valid(ivs: Seq[Interval]): Seq[(Long, Long)] = ivs.collect {
    case (Some(s), Some(e)) if s < e =>
      (s, e)
  }

  private def expectedDepth(ivs: Seq[Interval]): Seq[(Long, Long)] =
    val v = valid(ivs)
    v.flatMap((s, e) => Seq(s, e))
      .distinct
      .sorted
      .map(at => at -> v.count((s, e) => s <= at && at < e).toLong)

  private def expectedMerge(ivs: Seq[Interval]): Seq[(Long, Long, Long)] =
    val out = Seq.newBuilder[(Long, Long, Long)]
    var cur = Option.empty[(Long, Long, Long)]
    valid(ivs)
      .sorted
      .foreach { (s, e) =>
        cur match
          case Some((cs, ce, n)) if s <= ce =>
            cur = Some((cs, ce.max(e), n + 1))
          case other =>
            other.foreach(out += _)
            cur = Some((s, e, 1L))
      }
    cur.foreach(out += _)
    out.result()

  private def query(ivs: Seq[Interval], op: String): String =
    def v(x: Option[Long]) = x.map(_.toString).getOrElse("null")
    val rows               = ivs.map((s, e) => s"[${v(s)}, ${v(e)}]").mkString(", ")
    s"""from [${rows}] as iv(s, e)
       |apply ${op}(s, e)""".stripMargin

  private def check(query: String): Unit =
    val r = conformance.compareQuery(query)
    if !r.matched || r.message.startsWith("skipped") then
      fail(r.message)

  private def longs(rows: Seq[IndexedSeq[Any]]): Seq[Seq[Long]] = rows
    .map(_.map(_.toString.toLong).toSeq)
    .sortBy(_.head)

  test("should count the intervals covering each boundary") {
    for seed <- 0 until 20 do
      val ivs = intervals(Random(seed))
      val q   = query(ivs, "interval_depth")
      longs(conformance.engineRows(q)) shouldBe expectedDepth(ivs).map((a, d) => Seq(a, d))
      check(q)
  }

  test("should merge overlapping and touching intervals into covered ranges") {
    for seed <- 0 until 20 do
      val ivs = intervals(Random(seed))
      val q   = query(ivs, "interval_merge")
      longs(conformance.engineRows(q)) shouldBe expectedMerge(ivs).map((s, e, n) => Seq(s, e, n))
      check(q)
  }

  test("should run over a table") {
    check("""from lineitem
        |apply interval_depth(l_shipdate, l_receiptdate)
        || agg depth.max as peak, _.count as boundaries""".stripMargin)
    check("""from lineitem
        || where l_shipmode = 'AIR'
        |apply interval_merge(l_commitdate, l_receiptdate)
        || agg _.count as ranges, intervals.sum as items""".stripMargin)
  }

  test("should take the columns of a mapping") {
    val shipping =
      """extend shipping as interval[date] = {
                     |  def interval_start = l_shipdate
                     |  def interval_end = l_receiptdate
                     |}
                     |""".stripMargin
    check(s"""${shipping}from lineitem
             |cast as shipping
             |apply interval_depth
             |agg depth.max as peak, _.count as boundaries""".stripMargin)
    check(s"""${shipping.replace("shipping", "lineitem")}from lineitem
             |where l_shipmode = 'AIR'
             |apply interval_merge
             |agg _.count as ranges, intervals.sum as items""".stripMargin)
  }

end EngineIntervalOperatorsTest
