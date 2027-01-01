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
package wvlet.lang.engine.exec

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.EngineResult
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.distributed.WorkerLauncher
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.model.plan.ExecuteQuery
import wvlet.lang.model.plan.ExecuteTasks
import wvlet.lang.model.plan.ExecutionPlan
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit

/** A window top-N over partitions so small that it keeps most of its input, in a small heap */
class WindowTopNMemoryTest extends UniTest:
  test("should finish or name the limit for a top-N that keeps more rows than the heap holds") {
    val p = ProcessBuilder(
      s"${System.getProperty("java.home")}/bin/java",
      "-Xmx512m",
      "-cp",
      WorkerLauncher.LocalProcess.currentClasspath,
      "wvlet.lang.engine.exec.WindowTopNMemoryProbe"
    ).redirectErrorStream(true).start()
    // Ends a child that hangs, which closes its output
    val killer = CompletableFuture.runAsync(
      () => p.destroyForcibly(),
      CompletableFuture.delayedExecutor(5, TimeUnit.MINUTES)
    )
    val out  = String(p.getInputStream.readAllBytes())
    val code = p.waitFor()
    killer.cancel(false)
    out.linesIterator.filter(_.startsWith("probe ")).toList match
      case List(scan, spilled, limited)
          if code == 0 && scan == s"probe scan: ${WindowTopNMemoryProbe.scanned}" &&
            spilled == s"probe spill: ${WindowTopNMemoryProbe.ranked}" &&
            limited.contains("exceeded its memory limit") =>
        debug(out)
      case _ =>
        fail(s"The child ended with ${code}:\n${out}")
  }

/** Runs a top-N over 640 MB of rows and prints how it ended */
object WindowTopNMemoryProbe:
  private val Keys      = 8_000_000L
  private val BatchRows = 8192

  /** Two rows per key `k`, half the table apart; the first of them has v = 0 */
  private object Pairs extends TableSource:
    val name   = "pairs"
    val schema = Schema(IndexedSeq("k", "v", "a", "b", "c").map(Field(_, PType.Int64)))

    def scan(spec: ScanSpec): Iterator[Batch] = Iterator
      .iterate(0L)(_ + BatchRows)
      .takeWhile(_ < 2 * Keys)
      .map { from =>
        val n                            = math.min(BatchRows.toLong, 2 * Keys - from).toInt
        def column(f: Long => Long): Vec = LongVec(
          PType.Int64,
          Array.tabulate(n)(i => f(from + i)),
          null
        )
        val all = Map(
          "k" -> ((i: Long) => i % Keys),
          "v" -> ((i: Long) => i / Keys),
          "a" -> ((i: Long) => i),
          "b" -> ((i: Long) => i + 1),
          "c" -> ((i: Long) => i + 2)
        )
        Batch(spec.columns.getOrElse(schema.fields.map(_.name)).map(c => column(all(c))).toArray, n)
      }

  end Pairs

  private def sums(rows: Long): String =
    val a = rows * (rows - 1) / 2
    s"${rows},${a},${a + rows},${a + 2 * rows}"

  val scanned: String = sums(2 * Keys)
  val ranked: String  = sums(Keys)

  private val sum  = "agg _.count as n, a.sum as a, b.sum as b, c.sum as c"
  private val topN =
    s"""from pairs
       |select k, a, b, c, rank() over (partition by k order by v) as r
       |where r <= 1
       |${sum}""".stripMargin

  private def run(engine: WvletEngine, query: String): EngineResult =
    val unit = CompilationUnit.fromWvletString(query)
    val r    = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
    ).compileSingleUnit(unit)
    r.reportAllErrors
    given Context                                = r.context
    def find(e: ExecutionPlan): Option[Relation] =
      e match
        case ExecuteQuery(q: Relation) =>
          Some(q)
        case ExecuteTasks(ts) =>
          ts.iterator.flatMap(find).nextOption()
        case _ =>
          None
    engine.execute(find(unit.executionPlan).get)

  def main(args: Array[String]): Unit =
    val dir = Files.createTempDirectory("top-n-probe")
    def probe(name: String, o: OptimizerOptions, q: String): Unit =
      val engine = WvletEngine(optimizer = o)
        .withMemoryPool(MemoryPool())
        .withQueryMemoryLimit(200L << 20)
        .withSpillThreshold(100L << 20)
        .withSpillDirectory(dir.toString)
      engine.catalog.register(Pairs)
      val end =
        try
          run(engine, q).rows.map(_.mkString(",")).mkString(";")
        catch
          case e: Throwable =>
            e.toString.linesIterator.next()
      println(s"probe ${name}: ${end}")
    val o = OptimizerOptions()
    probe("scan", o, s"from pairs\n${sum}")
    probe("spill", o, topN)
    probe("limit", o.withDisabled(Optimization.SpillWindow), topN)
    Files.delete(dir)
    Runtime.getRuntime.halt(0)

end WindowTopNMemoryProbe
