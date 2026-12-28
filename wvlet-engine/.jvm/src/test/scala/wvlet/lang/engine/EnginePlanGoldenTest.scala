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

import wvlet.lang.compiler.Context
import wvlet.lang.engine.catalog.BenchmarkKeys
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.Relation
import wvlet.uni.log.LogSupport
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import scala.jdk.CollectionConverters.*

/**
  * The engine's physical plans of the TPC-H and TPC-DS queries must match the golden files under
  * spec/engine-plans, so that a planner change shows its plan changes in the PR diff. Regenerate
  * them with [[EnginePlanGolden.regenCommand]]
  */
class EnginePlanGoldenTest extends UniTest:
  import EnginePlanGolden.*

  for suite <- suites do
    test(s"${suite.name} plans match spec/engine-plans/${suite.name}") {
      if TaskRunner.default.parallelism <= 1 then
        ignore("The golden plans are parallel plans: run on a machine with 2 or more processors")
      val generated = suite.generate(OptimizerOptions().withValidatePlans(true))
      val dir       = suite.dir
      val existing  =
        if Files.isDirectory(dir) then
          planFiles(dir).map(_.getFileName.toString).toSet
        else
          Set.empty[String]
      val drift = Seq.newBuilder[String]
      generated.foreach { (file, plan) =>
        val path = dir.resolve(file)
        if !Files.exists(path) then
          drift += s"missing: ${path}"
        else
          val golden = String(Files.readAllBytes(path))
          if golden != plan then
            val g    = golden.linesIterator.toIndexedSeq
            val p    = plan.linesIterator.toIndexedSeq
            val line = g.zipAll(p, "<missing line>", "<missing line>").indexWhere(_ != _)
            drift += s"""changed: ${path} (line ${line + 1})
                 |  golden   : ${g.lift(line).getOrElse("<missing line>")}
                 |  generated: ${p.lift(line).getOrElse("<missing line>")}""".stripMargin
      }
      (existing -- generated.keySet).foreach(f => drift += s"stale: ${dir.resolve(f)}")
      val d = drift.result()
      if d.nonEmpty then
        fail(s"""Engine plans changed for ${d.size} ${suite.name} file(s):
             |${d.take(10).mkString("\n")}
             |If the plan changes are intended, regenerate the golden files with:
             |  ${regenCommand}""".stripMargin)
    }

  end for

end EnginePlanGoldenTest

/** Writes the golden plan files: `./sbt "engineJVM/Test/runMain ..."` (see [[regenCommand]]) */
object EnginePlanGolden extends LogSupport:
  val regenCommand: String = """./sbt "engineJVM/Test/runMain wvlet.lang.engine.EnginePlanGolden""""

  val root: Path = Paths.get("spec/engine-plans")

  /** A query set and the data it plans over */
  case class Suite(name: String, specPath: String, dataDir: () => (String, Seq[String])):
    def dir: Path = root.resolve(name)

    /** Plan file name -> plan text, for every unit of the spec folder */
    def generate(optimizer: OptimizerOptions = OptimizerOptions()): Map[String, String] =
      val c = compile()
      try c.plans(optimizer).toMap
      finally c.close()

    /** Compile the suite's queries, to plan them with several optimizer settings */
    def compile(): CompiledSuite =
      val (data, tables) = dataDir()
      CompiledSuite(this, data, tables)

  end Suite

  /** The queries of a suite, compiled once: only planning depends on the optimizer settings */
  class CompiledSuite(suite: Suite, data: String, tables: Seq[String]) extends AutoCloseable:
    private def register(engine: WvletEngine): Unit = tables.foreach(t =>
      engine.catalog.registerParquet(t, s"${data}/${t}.parquet", BenchmarkKeys.of(suite.name, t))
    )

    // Only compiles the queries: each `plans` call has an engine of its own
    private val conformance = EngineConformance(suite.specPath, Nil, _ => ())

    // Plan file name -> the queries in the file. Lazy, so that the owner can close this when a query
    // fails to compile
    private lazy val queries: Seq[(String, Seq[(Relation, Context)])] = conformance
      .units
      .map { unit =>
        s"${unit.sourceFile.fileName.stripSuffix(".wv")}.plan" ->
          conformance.queries(unit)((_, q) => (q, summon[Context]))
      }
      .filter(_._2.nonEmpty)

    /**
      * Plan file name -> plan text, planned as they are read, so that a reader can stop early. Each
      * call plans with an engine and catalog of its own: statistics read for other settings could
      * change the plans
      */
    def plans(optimizer: OptimizerOptions): Iterator[(String, String)] =
      val engine = WvletEngine(baseDir = suite.specPath, optimizer = optimizer)
      register(engine)
      queries
        .iterator
        .map { (file, qs) =>
          val name = file.stripSuffix(".plan")
          val text = qs
            .zipWithIndex
            .map { case ((q, ctx), i) =>
              given Context = ctx
              val plan      = EngineConformance.explain(engine, q)
              s"-- ${name}#${i + 1}\n${normalize(plan, data)}\n"
            }
            .mkString("\n")
          file -> text
        }

    override def close(): Unit = conformance.close()

  end CompiledSuite

  val suites: Seq[Suite] = Seq(
    Suite("tpch", "spec/tpch", () => ("spec/tpch/data", EngineTPCHBench.tables)),
    Suite("tpcds", "spec/tpcds", () => EngineTPCDSTest.prepareData(EngineTPCDSTest.scaleFactor))
  )

  /** The golden files of a suite folder (other files there are neither checked nor deleted) */
  def planFiles(dir: Path): Seq[Path] =
    Files.list(dir).iterator().asScala.filter(_.getFileName.toString.endsWith(".plan")).toSeq

  /** Remove what depends on the machine: the data folder and the thread count */
  private def normalize(plan: String, dataDir: String): String = plan
    .replace(Paths.get(dataDir).toAbsolutePath.toString, "<data>")
    .replace(dataDir, "<data>")
    .replaceAll("parallelism=\\d+", "parallelism=N")

  def main(args: Array[String]): Unit = suites.foreach { suite =>
    val generated = suite.generate()
    Files.createDirectories(suite.dir)
    planFiles(suite.dir)
      .filterNot(p => generated.contains(p.getFileName.toString))
      .foreach(Files.delete)
    generated.foreach((file, plan) => Files.write(suite.dir.resolve(file), plan.getBytes))
    info(s"Wrote ${generated.size} plans to ${suite.dir}")
  }

end EnginePlanGolden
