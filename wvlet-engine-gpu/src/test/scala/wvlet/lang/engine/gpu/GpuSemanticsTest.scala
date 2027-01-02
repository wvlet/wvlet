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
package wvlet.lang.engine.gpu

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.engine.exec.OffloadedOp
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files

/**
  * Runs queries over special values on the GPU and on the CPU engine, which must agree: integers
  * near the limits of their type, where the CPU fails instead of wrapping, and NaN, which equals
  * itself and is above every other double. Without a CUDA device, only the CPU's results are
  * checked
  */
class GpuSemanticsTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  /** The GPU, keeping the operators it takes */
  private class Recorded extends PlanAccelerator:
    private val gpu = GpuAccelerator(GpuConfig())
    var ops         = List.empty[OffloadedOp]
    def name        = gpu.name
    def accelerate(p: RuntimePlan, cpu: RuntimePlan => Operator): Option[Operator] =
      val op = gpu.accelerate(p, cpu)
      op.foreach {
        case o: OffloadedOp =>
          ops = o :: ops
        case _ =>
      }
      op

  private def run(q: String, gpu: Option[PlanAccelerator]): Either[StatusCode, List[String]] =
    val unit      = CompilationUnit(SourceFile.fromString("q.sql", q))
    val ctx       = compiler.compileSingleUnit(unit).context
    given Context = ctx
    val engine    = gpu.foldLeft(WvletEngine())(_.withAccelerator(_))
    try
      Right(engine.execute(EngineTPCHBench.queryOf(unit).get).rows.toList.map(_.toString).sorted)
    catch
      case e: WvletLangException =>
        Left(e.statusCode)

  // Each query gives the CPU's rows on the device, or its error after falling back
  private def check(queries: Seq[String], fails: Boolean = false): Unit =
    val wrong = queries.flatMap { q =>
      val expected = run(q, None)
      (q, expected.left.toOption) shouldBe (q, Option.when(fails)(StatusCode.INVALID_ARGUMENT))
      if GpuRuntime.isAvailable then
        val gpu      = Recorded()
        val actual   = run(q, Some(gpu))
        val fellBack = gpu.ops.exists(_.fallback != null)
        Option.when(actual != expected || gpu.ops.isEmpty || fellBack != fails)(
          s"${q}: ${actual} instead of ${expected}, ${gpu
              .ops
              .size} on the GPU, fell back: ${fellBack}"
        )
      else
        None
    }
    wrong.mkString("\n") shouldBe ""

  private val max = Long.MaxValue

  test("fail on integers that overflow, as the CPU does") {
    val big = s"(values (1, ${max}), (1, 1), (2, 5)) t(k, x)"
    check(
      Seq(
        s"select k, sum(x) from ${big} group by k",
        s"select sum(x) from ${big}",
        s"select k, sum(-x) from (values (1, ${max}), (1, 2), (2, 5)) t(k, x) group by k",
        s"select cast(x as int) as i, count(*) from ${big} group by 1",
        "select -x as y, count(*) from (values (-2147483647 - 1), (1)) t(x) group by 1",
        s"select -x as y, count(*) from (values (-${max} - 1), (1)) t(x) group by 1"
      ),
      fails = true
    )
  }

  test("keep integers that fit on the device") {
    check(
      Seq(
        s"select k, sum(x) from (values (1, ${max}), (1, null), (2, null), (3, -5)) t(k, x) group by k",
        s"select k, sum(x) from (values (1, ${max}), (1, 1), (2, 5)) t(k, x) where k = 2 group by k",
        s"select k, sum(x) from (values (1, ${max}), (1, 1)) t(k, x) where k > 1 group by k",
        s"select cast(x as int) as i, count(*) from (values (1), (2), (${max})) t(x) where x < 9 group by 1",
        "select k, sum(x) from (values (1, 2147483647), (1, 2147483647), (2, 5)) t(k, x) group by k",
        s"select sum(x) from (values (${max}), (-4)) t(x)",
        "select k, sum(x) from (values (1, 2), (1, 3), (2, null)) t(k, x) group by k",
        "select cast(x as int) as i, count(*) from (values (2147483647::bigint), (-2147483648::bigint), (null)) t(x) group by 1",
        s"select -x as y, count(*) from (values (${max}), (1)) t(x) group by 1"
      )
    )
  }

  private val doubles =
    """(values (1, 'nan'::double, 'nan'::double), (1, 'nan'::double, 1.0::double),
      |(2, 1.0::double, 'nan'::double), (2, 1.0::double, 1.0::double), (2, 1.0::double, 2.0::double),
      |(3, 2.0::double, 1.0::double), (3, null, 'nan'::double), (3, 'nan'::double, null),
      |(4, 'infinity'::double, 'nan'::double), (4, 'nan'::double, '-infinity'::double),
      |(5, -0.0::double, 0.0::double), (5, null, null)) t(k, x, y)""".stripMargin

  private val comparisons = Seq("=", "<>", "<", "<=", ">", ">=")

  test("compare NaN as the CPU does") {
    val queries =
      for
        op     <- comparisons
        (l, r) <- Seq(
          ("x", "y"),
          ("x", "1.0::double"),
          ("1.0::double", "x"),
          ("x", "'nan'::double"),
          ("'nan'::double", "x"),
          ("x", "k"),
          ("k", "x"),
          ("x * 2", "y + 1")
        )
        q <- Seq(
          s"select k, count(*) from ${doubles} where ${l} ${op} ${r} group by k",
          // NULL stays NULL
          s"select ${l} ${op} ${r} as b, count(*) from ${doubles} group by 1",
          // Several comparisons run as one kernel
          s"select k, count(*) from ${doubles} where ${l} ${op} ${r} and k < 5 and k > 0 group by k"
        )
      yield q
    check(queries)
  }

  test("aggregate NaN as the CPU does") {
    val calls = Seq(
      "min(x)",
      "max(x)",
      "min(x), max(x), sum(k)",
      "min(y)",
      "max(y)",
      "sum(x)",
      "avg(y)",
      "count(x)"
    )
    check(
      calls.flatMap(a =>
        Seq(s"select k, ${a} from ${doubles} group by k", s"select ${a} from ${doubles}")
      )
    )
  }

  test("group and join by NaN as the CPU does") {
    val other = doubles.replace("t(k, x, y)", "u(k2, x2, y2)")
    check(
      Seq(
        s"select x, count(*) from ${doubles} group by x",
        s"select count(distinct x) from ${doubles}",
        s"select k, count(*) from ${doubles} join ${other} on x = y2 group by k",
        s"select k, count(*) from ${doubles} join ${other} on k = k2 and x < y2 group by k"
      )
    )
  }

  test("give NULL for the parts of infinite dates, as the CPU does") {
    val dir  = Files.createTempDirectory("wvlet-gpu-infinite-dates")
    val file = dir.resolve("t.parquet")
    try
      val conn = DuckDB.connect()
      try DuckDB.execute(
          conn,
          s"""copy (select v::date as d from (values ('infinity'), ('-infinity'), ('2024-01-05'), (null)) t(v))
             |to '${file}' (format parquet)""".stripMargin
        )
      finally conn.close()
      check(
        Seq("year", "month", "day").map(f =>
          s"select date_part('${f}', d) as p, count(*) from '${file}' group by 1"
        )
      )
    finally
      FileSystem.deleteRecursively(IOPath.parse(dir.toString))
  }

end GpuSemanticsTest
