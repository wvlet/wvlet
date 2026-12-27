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
package bench

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.bench.BenchContents.*
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

import java.io.File
import java.math.BigDecimal as JBigDecimal
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager

/** The benchmarks' contents comparison must catch every kind of wrong result */
class BenchContentsTest extends UniTest:
  import ContentsStatus.*

  private def rowsOf(rows: Seq[Any]*): Rows = Rows(
    rows.headOption.getOrElse(Seq("", "", "", "")).indices.map(i => s"c${i}"),
    rows.map(_.map(encode).toIndexedSeq).toIndexedSeq
  )

  // A key, a decimal, a double, and a string column
  private val base: Seq[Seq[Any]] = Seq(
    Seq(1L, JBigDecimal("10.25"), 0.5, "a"),
    Seq(1L, JBigDecimal("10.25"), 0.75, "a"),
    Seq(2L, JBigDecimal("11.00"), 1e-10, "01"),
    Seq(3L, null, null, null),
    Seq(4L, JBigDecimal("0.00"), 123456.789, "x\ty\\N")
  )

  private val unordered = ResultOrder(ordered = false)
  private val byKey     = ResultOrder(ordered = true, Some(Seq(0)))

  private def status(actual: Seq[Seq[Any]], order: ResultOrder = unordered): ContentsStatus =
    compare(rowsOf(base*), rowsOf(actual*), order).status

  private def altered(row: Int, col: Int, v: Any): Seq[Seq[Any]] = base.updated(
    row,
    base(row).updated(col, v)
  )

  test("accept equal contents") {
    status(base, byKey) shouldBe Match
    status(base.reverse) shouldBe Match
  }

  test("catch every altered cell") {
    for
      order <- Seq(unordered, byKey)
      r     <- base.indices
      c     <- base(r).indices
    do
      val replacements: Seq[Any] =
        base(r)(c) match
          case null =>
            Seq(0L, 0.0, "", "null", "\\N")
          case l: Long =>
            Seq(l + 10, -l, null)
          case d: JBigDecimal =>
            Seq(d.add(JBigDecimal("0.01")), d.add(JBigDecimal("1e-30")), null)
          case d: Double =>
            Seq(
              d * 1.000001 + 2e-12,
              d + 1e-8 + d * 1e-8,
              -d,
              Double.NaN,
              Double.PositiveInfinity,
              null
            )
          case s: String =>
            Seq(s + "x", s + " ", s.toUpperCase + "1", "", null)
      replacements.foreach { v =>
        val result = status(altered(r, c, v), order)
        if result != Mismatch then
          fail(s"row ${r}, column ${c} set to ${v}: ${result}")
      }
  }

  test("catch dropped, added, and duplicated rows") {
    base
      .indices
      .foreach { i =>
        status(base.patch(i, Nil, 1)) shouldBe Mismatch
        status(base :+ base(i)) shouldBe Mismatch
        // The row count stays the same
        base
          .indices
          .filter(_ != i)
          .foreach { j =>
            status(base.updated(i, base(j))) shouldBe Mismatch
          }
      }
    status(base.map(_.dropRight(1))) shouldBe Mismatch
    status(Nil) shouldBe Mismatch
    compare(rowsOf(), rowsOf(base*), unordered).status shouldBe Mismatch
  }

  test("catch values swapped between rows") {
    base(0)
      .indices
      .foreach { c =>
        val swapped = base
          .updated(1, base(1).updated(c, base(4)(c)))
          .updated(4, base(4).updated(c, base(1)(c)))
        status(swapped) shouldBe Mismatch
      }
  }

  test("apply the tolerance to floats only, and report the difference") {
    val c = compare(rowsOf(base*), rowsOf(altered(0, 2, 0.5 * (1 + 1e-10))*), unordered)
    c.status shouldBe Match
    (c.maxRelDiff > 5e-11 && c.maxRelDiff < 2e-10) shouldBe true
    status(altered(0, 2, 0.5 * (1 + 3e-9))) shouldBe Mismatch
    // Near zero
    status(altered(2, 2, 1e-10 + 5e-13)) shouldBe Match
    status(altered(2, 2, 5e-10)) shouldBe Mismatch
    // Pairs that were tried and rejected don't count as accepted differences
    val tiny = Seq(Seq[Any](1e-13, 1.0), Seq[Any](5e-13, 2.0))
    compare(rowsOf(tiny*), rowsOf(tiny.reverse*), unordered) shouldBe ContentsCheck(Match)
    // An exact column next to a float one
    val big = Seq(Seq[Any](JBigDecimal("1000000000000.01"), 1.0))
    val off = Seq(Seq[Any](JBigDecimal("1000000000000.02"), 1.0))
    compare(rowsOf(big*), rowsOf(off*), unordered).status shouldBe Mismatch
  }

  test("compare decimals by value and strings as text") {
    status(altered(0, 1, JBigDecimal("10.2500"))) shouldBe Match
    status(altered(4, 1, 0L)) shouldBe Match
    status(altered(2, 3, "1")) shouldBe Mismatch
    status(altered(2, 3, 1L)) shouldBe Mismatch
    status(altered(3, 3, "")) shouldBe Mismatch
  }

  test("pair close floats in any order") {
    val xs = (0 until 2000).map(i => Seq[Any](1.0 + (i / 2) * 1e-6, i.toDouble))
    compare(rowsOf(xs*), rowsOf(xs.reverse*), unordered).status shouldBe Match
    val one = xs.updated(1000, Seq[Any](1.0 + 500 * 1e-6, 1001.0))
    compare(rowsOf(xs*), rowsOf(one.reverse*), unordered).status shouldBe Mismatch
    val special =
      Seq(Double.NaN, Double.NegativeInfinity, Double.PositiveInfinity, -0.0, 1.0).map(d =>
        Seq[Any](d)
      ) :+ Seq[Any](null)
    compare(rowsOf(special*), rowsOf(special.reverse*), unordered).status shouldBe Match
  }

  test("check the order, and report ties") {
    // Rows 0 and 1 share the key
    val ties = Seq(base(1), base(0)) ++ base.drop(2)
    status(ties, byKey) shouldBe MatchTies
    status(base.reverse, byKey) shouldBe Mismatch
    status(ties, ResultOrder(ordered = true, None)) shouldBe OrderUnverified
    status(base, ResultOrder(ordered = true, None)) shouldBe Match
    // A value altered in a tied row is not a tie
    val c = compare(rowsOf(base*), rowsOf(altered(0, 3, "z")*), byKey)
    c.status shouldBe Mismatch
    c.detail shouldContain "check for ties"
  }

  test("report empty results apart from matches") {
    compare(rowsOf(), rowsOf(), byKey).status shouldBe Empty
  }

  test("find ORDER BY in the outermost query only") {
    hasOuterOrderBy("select * from t order by a limit 1") shouldBe true
    hasOuterOrderBy("with x as (select 1) select * from x ORDER\n BY a") shouldBe true
    hasOuterOrderBy("select * from (select * from t order by a) limit 1") shouldBe false
    hasOuterOrderBy("select rank() over (order by a) from t") shouldBe false
    hasOuterOrderBy("select 'order by ''(', \"order by (\" from t -- order by it's") shouldBe false
    hasOuterOrderBy("select '(' from t /* ( */ order by a") shouldBe true
  }

  test("fail the benchmark unless every comparison completed without a mismatch") {
    def check(s: ContentsStatus*): Unit = EngineBench.failOnContents(
      s.zipWithIndex.map((x, i) => s"q${i}" -> ContentsCheck(x))
    )
    check(Match, MatchTies, OrderUnverified, Empty)
    intercept[AssertionError](check(Match, Mismatch))
    intercept[AssertionError](check(Match, Error))
    intercept[AssertionError](check())
  }

  test("reject a contents check without DuckDB") {
    intercept[IllegalArgumentException] {
      EngineBench.BenchOptions(1, 1, None, None, 1, false, engineOnly = true, contents = true)
    }
  }

  private val specPath = "spec/tpch"

  // Benchmark units compiled as runBench does
  private def withQuery[A](name: String, sf: Double)(f: Context ?=> (Relation, String) => A): A =
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List(specPath), workEnv = WorkEnv(specPath))
    )
    val unit = EngineBench.benchUnit(
      compiler.localCompilationUnits.find(_.sourceFile.fileName == s"${name}.wv").get,
      specPath,
      sf
    )
    val compiled  = compiler.compileSingleUnit(unit)
    given Context = compiled.context
    val q         = EngineBench.queryOf(unit).get
    f(q, GenSQL.generateSQLFromRelation(q, addHeader = false).sql)

  private def withEngines[A](f: (WvletEngine, Connection) => A): A =
    Class.forName("org.duckdb.DuckDBDriver")
    val conn = DriverManager.getConnection("jdbc:duckdb:")
    try
      val engine = WvletEngine(baseDir = specPath)
      EngineBench
        .tables
        .foreach { t =>
          val path = s"${specPath}/data/${t}.parquet"
          EngineBench.execute(conn, s"create view ${t} as select * from '${path}'")
          engine.catalog.registerParquet(t, path)
        }
      f(engine, conn)
    finally
      conn.close()

  test("compare every recorded run of a real query with DuckDB") {
    withEngines { (engine, conn) =>
      withQuery("q1", 1) { (q, sql) =>
        val dir = Files.createTempDirectory(File("target").toPath, "bench-contents").toFile
        val c   = BenchContents(dir)
        def record(): Unit =
          val r = EngineBench.plannedRun(engine, q, keepResult = true).result.get
          c.record("q1", "engine", r.schema, r.batches)
        try
          c.start("q1")
          c.check("q1", q, conn, sql).status shouldBe Error
          record()
          record()
          c.check("q1", q, conn, sql).status shouldBe Match
          // One wrong run among right ones
          val f     = File(dir, "q1.engine.1.rows")
          val lines = Files.readAllLines(f.toPath)
          lines.set(1, lines.get(1).replaceFirst("\tn(\\d)", "\tn9$1"))
          Files.write(f.toPath, lines)
          val bad = c.check("q1", q, conn, sql)
          bad.status shouldBe Mismatch
          bad.detail shouldContain "q1.engine.1.rows"
          // A fresh start drops the old runs
          c.start("q1")
          dir.listFiles().toSeq shouldBe Nil
        finally
          Option(dir.listFiles()).toSeq.flatten.foreach(_.delete())
          dir.delete()
      }
    }
  }

  test("read the sort keys of the spec queries") {
    val columns = Seq("c_name", "c_custkey", "o_orderkey", "o_orderdate", "o_totalprice", "sum")
    withQuery("q18", 1)((q, sql) => orderOf(q, sql, columns)) shouldBe
      ResultOrder(ordered = true, Some(Seq(4, 3)))
    withQuery("q6", 1)((q, sql) => orderOf(q, sql, Seq("revenue"))) shouldBe
      ResultOrder(ordered = false)
  }

  test("read the sort keys that name renamed columns by their source") {
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List(specPath), workEnv = WorkEnv(specPath))
    )
    def order(sql: String, columns: String*): ResultOrder =
      val unit = CompilationUnit.fromSqlString(sql)
      compiler.compileSingleUnit(unit)
      orderOf(EngineBench.queryOf(unit).get, sql, columns)
    val t                           = "from (values (1, 2)) as t(a, b)"
    def keys(ks: Int*): ResultOrder = ResultOrder(ordered = true, Some(ks))
    val q71                         = Files.readString(Path.of("spec/sql/tpc-ds/71.sql"))
    order(q71, "brand_id", "brand", "t_hour", "t_minute", "ext_price") shouldBe keys(4, 0, 2)
    order(s"select a x, sum(b) b ${t} group by a order by b desc, a", "x", "b") shouldBe keys(1, 0)
    order(s"select a x, b y ${t} order by B, x", "x", "y") shouldBe keys(1, 0)
    // The output column a, not the input column
    order(s"select a x, b a ${t} order by a", "x", "a") shouldBe keys(1)
    val unknown = ResultOrder(ordered = true, None)
    order(s"select a + 1 x, b ${t} order by a", "x", "b") shouldBe unknown
    order(s"select a ${t} order by b", "a") shouldBe unknown
  }

  test("scale the q11 fraction by 1 / SF, in the benchmarks only") {
    def sqlAt(sf: Double): String = withQuery("q11", sf)((_, sql) => sql)
    sqlAt(1) shouldContain "0.0001000000"
    sqlAt(10) shouldContain "0.0000100000"
    sqlAt(100) shouldContain "0.0000010000"
    sqlAt(0.1) shouldContain "0.0010000000"
    sqlAt(30) shouldContain "0.00000333333"
    Seq(10.0, 100.0).foreach(sf => sqlAt(sf).contains("0.0001000000") shouldBe false)
    // Other queries are the spec's own
    val q1 = CompilationUnit.fromPath(specPath).find(_.sourceFile.fileName == "q1.wv").get
    EngineBench.benchUnit(q1, specPath, 100) shouldBeTheSameInstanceAs q1
  }

end BenchContentsTest
