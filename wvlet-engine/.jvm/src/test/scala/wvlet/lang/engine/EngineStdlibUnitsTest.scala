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

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.uni.test.UniTest
import wvlet.uni.util.Count
import wvlet.uni.util.DataSize
import wvlet.uni.util.ElapsedTime

import java.util.concurrent.TimeUnit

/** Data sizes, elapsed times, and counts match DuckDB, and their text matches uni */
class EngineStdlibUnitsTest extends UniTest:
  private val conformance     = EngineConformance(".", Nil, _ => ())
  override def afterAll: Unit = conformance.close()

  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  private def run(query: String): Seq[Seq[Any]] =
    val unit   = CompilationUnit.fromWvletString(query)
    val result = compiler.compileSingleUnit(unit)
    result.failureReport.values.headOption.foreach(e => throw e)
    given ctx: Context = result.context
    val plan           = EngineTPCHBench.queryOf(unit).getOrElse(fail("No query"))
    WvletEngine().execute(GenSQL.expand(plan, ctx)).rows.map(_.toSeq).toSeq

  private def check(query: String): Unit =
    val r = conformance.compareQuery(query)
    if r.message.startsWith("skipped") || !r.matched then
      fail(s"${r.message}\n${query}")

  // Unit boundaries, rounding ties, and random values of every magnitude
  private val values: Seq[Long] =
    val random = scala.util.Random(42)
    val bounds =
      for
        base <- Seq(1000L, 1024L)
        n    <- 1 to 5
        d    <- Seq(-1L, 0L, 1L)
      yield math.pow(base.toDouble, n).toLong + d
    Seq(0L, 1L, 999L, 1005L, 2675L, 59995L, 59999L, 3600000L, 86400000L) ++ bounds ++
      Seq.fill(300)(random.nextLong(1L << (1 + random.nextInt(49))))

  private val table = values.map(v => s"[${v}]").mkString("from [", ", ", "] as t(n)\n")

  test("print the same text as uni") {
    val rows = run(
      s"${table}select n, n.bytes.pretty as s, n.millis.pretty as d, n.pretty_count as c"
    )
    rows.size shouldBe values.size
    val different = rows.flatMap { r =>
      val n        = r.head.toString.toLong
      val expected = Seq(
        DataSize.succinct(n).toString,
        ElapsedTime.succinctDuration(n / 1000.0, TimeUnit.SECONDS).toString,
        // uni prints a whole count with digit grouping
        Count.succinct(n).toString.replace(",", "")
      )
      val actual = r.tail.map(_.toString)
      Option.when(actual != expected)(s"${n}: ${actual} (uni: ${expected})")
    }
    different shouldBe Nil
  }

  test("print and read the same values as DuckDB") {
    check(s"${table}select n, n.bytes.pretty as s, n.millis.pretty as d, n.pretty_count as c")
    check(
      "from [['2.5GB'], ['10 kB'], ['-1.5MB'], ['1024'], ['1,234'], ['1.5M'], ['2.5h'], ['1e3us'], " +
        "['5mb'], ['B'], [''], ['1.'], ['inf'], ['99999Q'], [null]] as t(s)\n" +
        "select s, s.try_to_data_size as b, s.try_to_duration as d, s.try_to_count as c"
    )
  }

  test("print a column of decimals, doubles, and NULLs as DuckDB") {
    check(
      "from [[1.5], [0.001], [-1.005], [null]] as t(x)\n" +
        "select x, x.bytes.pretty as s, x.seconds.pretty as d, x.to_double.hours.pretty as h, " +
        "x.megabytes.to_bytes as b, x.pretty_count as c"
    )
  }

  test("print no text for NaN and infinity, and no sign for a value that rounds to zero") {
    val q =
      "from [['NaN'], ['Infinity'], ['-Infinity'], ['-0.001'], ['-0.005'], ['-1e-12']] as t(s)\n" +
        "select s.to_double as x\n" +
        "select x.bytes.pretty as s, x.seconds.pretty as d, x.pretty_count as c"
    check(q)
    run(q).map(_.map(v => Option(v).map(_.toString).getOrElse("null")).mkString(" ")) shouldBe
      Seq(
        "null null null",
        "null null null",
        "null null null",
        "0.00B -1.00ms 0.00",
        "-0.01B -5.00ms -0.01",
        "0.00B 0.00ns 0.00"
      )
  }

  test("count whole values near the limit of exact doubles") {
    run(
      "from [['4503599627370497.0'], ['4503.599627370497T'], ['-2.5'], ['2.5']] as t(s)\n" +
        "select s.to_count as n"
    ).map(_.head.toString) shouldBe Seq("4503599627370497", "4503599627370497", "-3", "3")
  }

  test("fail on text that is not of the kind, in a column with valid text") {
    Seq("to_data_size" -> "data size", "to_duration" -> "duration", "to_count" -> "count").foreach {
      (f, kind) =>
        val e = intercept[WvletLangException] {
          run(s"from [['1'], ['2s'], ['5 apples'], [null]] as t(s)\nselect s.${f} as v")
        }
        e.getMessage shouldContain s"Invalid ${kind}"
    }
  }

end EngineStdlibUnitsTest
