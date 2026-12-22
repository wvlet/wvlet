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

import wvlet.lang.compiler.*
import wvlet.lang.compiler.connector.QueryStats
import wvlet.lang.compiler.query.QueryMetric
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.engine.exec.JoinSpill
import wvlet.uni.test.UniTest

import scala.jdk.CollectionConverters.*

/** The rows and times that `explain analyze` counts, over the TPC-H queries at SF 0.01 */
class EngineExplainAnalyzeTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
  )

  private def newEngine(spillAt: Option[Long] = None) =
    val e = WvletEngine(baseDir = "spec/tpch", spillThreshold = spillAt)
    EngineTPCHBench
      .tables
      .foreach(t => e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))
    e

  private val engine = newEngine()

  private def analyzed(name: String, engine: WvletEngine = engine): String =
    val unit      = compiler.localCompilationUnits.find(_.sourceFile.fileName == s"${name}.wv").get
    val ctx       = compiler.compileSingleUnit(unit).context
    given Context = ctx
    engine.explainAnalyze(EngineTPCHBench.queryOf(unit).get)

  private val share = """ms \(([\d.]+)%\)""".r

  test("should split the operators' time over the lines of the plan") {
    for q <- Seq("q1", "q3", "q9", "q13", "q18", "q21") do
      val text = analyzed(q)
      debug(s"${q}:\n${text}")
      val total = share.findAllMatchIn(text).map(_.group(1).toDouble).sum
      // Each line is rounded to 0.1%
      (total - 100).abs < 2.5 shouldBe true
      text shouldNotContain "not run"
  }

  test("should count what an operator does with spilled data for that operator") {
    val before = JoinSpill.partitionsJoined.get()
    val text   = analyzed("q3", newEngine(spillAt = Some(100000L)))
    (JoinSpill.partitionsJoined.get() > before) shouldBe true
    val total =
      share.findAllMatchIn(text.substring(text.indexOf("\n\n"))).map(_.group(1).toDouble).sum
    (total - 100).abs < 2.5 shouldBe true
  }

  test("should report the rows scanned while a query runs, to a monitor that asks for it") {
    def progressOf(interval: Option[Long]): Seq[QueryStats] =
      val reports = java.util.concurrent.ConcurrentLinkedQueue[QueryStats]()
      val monitor =
        new QueryProgressMonitor:
          override def engineProgressMillis: Option[Long]        = interval
          override def reportProgress(metric: QueryMetric): Unit =
            metric match
              case s: QueryStats =>
                reports.add(s)
              case _ =>
      val unit      = compiler.localCompilationUnits.find(_.sourceFile.fileName == "q9.wv").get
      val ctx       = compiler.compileSingleUnit(unit).context
      given Context = ctx.withQueryProgressMonitor(monitor)
      engine.execute(EngineTPCHBench.queryOf(unit).get)
      reports.asScala.toSeq

    progressOf(None) shouldBe Nil
    val reports = progressOf(Some(0))
    reports.forall(_.elapsedMs.isDefined) shouldBe true
    (reports.map(_.rowsProcessed.get).max > 10000L) shouldBe true
  }

end EngineExplainAnalyzeTest
