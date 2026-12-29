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
package wvlet.lang.runner

import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.PastRun
import wvlet.lang.api.v1.query.PlanFeatures
import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.query.QueryHistory
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.catalog.ConnectorConfig
import wvlet.uni.test.UniTest

class EngineRouterTest extends UniTest:
  private val now     = 1_800_000_000_000L
  private val trino   = ConnectorConfig(name = "adhoc", `type` = "trino")
  private val hive    = ConnectorConfig(name = "batch", `type` = "hive")
  private val wvlet   = ConnectorConfig(name = "lake", `type` = "wvlet")
  private val onTrino = QueryEngine.sql("trino", "adhoc")
  private val onHive  = QueryEngine.sql("hive", "batch")

  private def runs(rs: (QueryEngine, QueryOutcome, Long)*) = QueryHistory(
    PlanFeatures(),
    rs.zipWithIndex
      .map { case ((e, o, ms), i) =>
        PastRun(e, o, i + 1L, now - 60_000L * (rs.size - i), Some(ms))
      }
  )

  private def ok(e: QueryEngine, ms: Long)            = (e, QueryOutcome.FINISHED, ms)
  private def outOfMemory(e: QueryEngine)             = (e, QueryOutcome.OUT_OF_MEMORY, 1000L)
  private def moved(r: EngineRouter, h: QueryHistory) = r.choose(h, now).map(_._1.name)

  test("should stay without past runs, and without another connector") {
    moved(EngineRouter(trino, Seq(hive)), runs()) shouldBe None
    moved(EngineRouter(trino, Nil), runs(outOfMemory(onTrino))) shouldBe None
  }

  test("should move a query to the connector that was faster") {
    val h = runs(ok(onTrino, 60_000), ok(onHive, 5000), ok(onTrino, 61_000), ok(onHive, 5100))
    moved(EngineRouter(trino, Seq(hive)), h) shouldBe Some("batch")
    // Where it is faster already
    moved(EngineRouter(hive, Seq(trino)), h) shouldBe None
    moved(EngineRouter(trino.withProperty("engineLearning", "off"), Seq(hive)), h) shouldBe None
  }

  test("should leave a connector that ran out of memory, also for one that never ran the query") {
    moved(EngineRouter(trino, Seq(hive)), runs(outOfMemory(onTrino))) shouldBe Some("batch")
    // The other one failed too, and is no better
    moved(EngineRouter(trino, Seq(hive)), runs(outOfMemory(onHive))) shouldBe None
  }

  test("should stay off a connector for a day after the query failed there") {
    val h = runs(
      ok(onTrino, 60_000),
      ok(onHive, 5000),
      ok(onHive, 5000),
      (onHive, QueryOutcome.FAILED, 10L),
      ok(onTrino, 60_000)
    )
    moved(EngineRouter(trino, Seq(hive)), h) shouldBe None
    val nextDay = now + 25 * 3600 * 1000L
    EngineRouter(trino, Seq(hive)).choose(h, nextDay).map(_._1.name) shouldBe Some("batch")
  }

  test("should try another connector only when asked to") {
    val h = runs(ok(onTrino, 60_000))
    moved(EngineRouter(trino, Seq(hive)), h) shouldBe None
    val trying = EngineRouter(trino.withProperty("engineLearning", "trials"), Seq(hive))
    moved(trying, h) shouldBe Some("batch")
    // Once is enough to tell that it is slower
    moved(trying, runs(ok(onTrino, 60_000), ok(onHive, 200_000))) shouldBe None
    moved(trying, runs(ok(onTrino, 100))) shouldBe None
    val e = intercept[WvletLangException] {
      moved(EngineRouter(trino.withProperty("engineLearning", "maybe"), Seq(hive)), h)
    }
    e.getMessage shouldContain "engineLearning"
  }

  test("should take the Wvlet engine and its cluster for one connector") {
    val h = runs(ok(QueryEngine.Local, 60_000), ok(QueryEngine.Cluster, 5000))
    moved(EngineRouter(wvlet, Seq(hive)), h) shouldBe None
    val slow = runs(ok(onHive, 60_000), ok(QueryEngine.Cluster, 5000), ok(onHive, 60_000))
    moved(EngineRouter(hive, Seq(wvlet)), slow) shouldBe Some("lake")
  }

  private def trying(c: ConnectorConfig) = c.withProperty("engineLearning", "trials")

  test("should try another connector, not another engine of the same one") {
    val local = ok(QueryEngine.Local, 60_000)
    moved(EngineRouter(trying(wvlet), Seq(hive)), runs(local)) shouldBe Some("batch")
    val slower = runs(ok(onTrino, 60_000), ok(QueryEngine.Local, 300_000))
    moved(EngineRouter(trying(trino), Seq(wvlet)), slower) shouldBe None
    moved(EngineRouter(trying(trino), Seq(wvlet, hive)), slower) shouldBe Some("batch")
  }

  test("should try each connector, also after one failed and when the query already ran often") {
    val failed = runs(ok(onTrino, 60_000), (onHive, QueryOutcome.FAILED, 10L), ok(onTrino, 60_000))
    moved(EngineRouter(trying(trino), Seq(hive, wvlet)), failed) shouldBe Some("lake")
    val often = runs(Seq.fill(10)(ok(onTrino, 60_000))*)
    moved(EngineRouter(trying(trino), Seq(hive)), often) shouldBe Some("batch")
  }

end EngineRouterTest
