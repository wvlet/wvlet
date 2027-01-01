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
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.exec.*
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

import java.io.File
import java.nio.file.Files
import scala.jdk.CollectionConverters.*

/**
  * Each optimizer toggle reaches the code it turns off. Most toggles change no plan and no row
  * ([[EngineOptimizerToggleTest]]), so a flag that nothing reads passes every other test
  */
class EngineToggleWiringTest extends UniTest:
  private val engine = WvletEngine()
  EngineTPCHBench
    .tables
    .foreach(t => engine.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))

  private def sourcesIn(dir: File): Seq[File] = Option(dir.listFiles())
    .toSeq
    .flatten
    .flatMap { f =>
      if f.isDirectory then
        sourcesIn(f)
      else
        Seq(f).filter(_.getName.endsWith(".scala"))
    }

  test("read each toggle in the main code") {
    val sources = File(".")
      .listFiles()
      .toSeq
      .filter(_.getName.startsWith("wvlet-"))
      .flatMap(m => Seq("", ".jvm/", ".jvm-native/").map(p => File(m, s"${p}src/main/scala")))
      .flatMap(sourcesIn)
      .filterNot(_.getName == "OptimizerOptions.scala")
    val reference = "Optimization\\.(\\w+)".r
    val read      =
      sources
        .flatMap(f => Files.readAllLines(f.toPath).asScala)
        .filterNot(l => l.trim.startsWith("*") || l.trim.startsWith("/"))
        .flatMap(l => reference.findAllMatchIn(l).map(_.group(1)))
        .toSet
    Optimization.values.map(_.toString).filterNot(read).toSeq shouldBe Nil
  }

  /** The Boolean settings of each operator of the plan, of its join table, and of its scan */
  private def settings(op: Operator): Set[(String, Boolean)] =
    def fields(o: AnyRef): Seq[java.lang.reflect.Field] =
      Iterator
        .iterate[Class[?]](o.getClass)(_.getSuperclass)
        .takeWhile(_ != null)
        .flatMap(_.getDeclaredFields)
        .toSeq
    def own(o: AnyRef): Set[(String, Boolean)] =
      fields(o)
        .filter(_.getType == classOf[Boolean])
        .map { f =>
          f.setAccessible(true)
          f.getName -> f.getBoolean(o)
        }
        .toSet
    val parts =
      op match
        case j: HashJoinOp =>
          own(j) ++ own(j.joinBuild)
        case s: ScanOp =>
          own(s) ++ own(s.spec)
        case o =>
          own(o)
    parts ++ op.children.flatMap(settings)

  private def settingsWithout(toggles: Optimization*): Set[(String, Boolean)] =
    val unit = CompilationUnit.fromSqlString(
      """select l_orderkey, o_custkey, count(distinct l_partkey) as n, sum(l_quantity) as q
        |from lineitem join orders on l_orderkey = o_orderkey
        |group by l_orderkey, o_custkey""".stripMargin
    )
    val r = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
      .compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail("No query"))
    settings(
      engine
        .withOptimizer(OptimizerOptions().withDisabled(toggles*))
        .physicalPlan(GenSQL.expand(q, summon[Context]))
    )

  private lazy val default = settingsWithout()

  // The scan copies its parallelStringDecode into the spec that its source reads
  private val copied = "parallelStrings" -> true

  Seq(
    Optimization.CompactBufferedAggInput -> "compactInput",
    Optimization.CountAggRouting         -> "countRouting",
    Optimization.JoinRowFiltersFirst     -> "joinFiltersFirst",
    Optimization.LargeBuildBloomFilter   -> "largeBloomFilters",
    Optimization.LargeBuildRowFilter     -> "largeRowFilters",
    Optimization.LargeFlatTables         -> "largeFlatTables",
    Optimization.MarkJoinKeysOnce        -> "markKeysOnce",
    Optimization.MergeSpilledPartials    -> "mergeSpilledPartials",
    Optimization.NarrowJoinEntries       -> "narrowEntries",
    Optimization.ParallelAggPartitioning -> "parallelPartitioning",
    Optimization.ParallelJoinKeys        -> "parallelKeys",
    Optimization.ParallelStringDecode    -> "parallelStringDecode",
    Optimization.ReleaseInputBeforeSpill -> "releaseBeforeSpill",
    Optimization.SparseKeyPassRates      -> "sparseKeyPassRates",
    Optimization.SpilledBuildRowFilter   -> "spilledRowFilters",
    Optimization.UnspillUnevictedBuild   -> "unspillUnevicted"
  ).foreach { (toggle, field) =>
    test(s"should turn off ${field} with ${toggle.name}") {
      if TaskRunner.default.parallelism <= 1 then
        ignore("Plans are not parallelized on one processor")
      // Nothing but this setting: a flag wired to the one of another toggle changes that instead
      val off = settingsWithout(toggle)
      (default -- off).filterNot(_ == copied) shouldBe Set(field -> true)
      (off -- default).filterNot(_ == copied.copy(_2 = false)) shouldBe Set(field -> false)
    }
  }

end EngineToggleWiringTest
