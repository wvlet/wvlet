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
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.engine.generated.KnownDifferences
import wvlet.lang.engine.plan.ColumnNotFound
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.plan.UnsupportedCorrelation
import wvlet.uni.test.UniTest

import java.nio.file.Files
import scala.util.Using

/** Rare inputs of the planner give DuckDB's rows, or fail as DuckDB does */
class EnginePlannerEdgeCasesTest extends UniTest:
  private val runner = DifferentialRunner()

  override def afterAll: Unit = runner.close()

  private def results(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  private def same(queries: String*): Unit =
    val wrong = queries.flatMap { q =>
      val (d, e) = results(q)
      Option.when(d != e || d.startsWith("error:"))(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    wrong.mkString("\n") shouldBe ""

  /** The rows of a flow query */
  private def rows(engine: WvletEngine, query: String): List[Seq[Any]] = run(
    engine,
    CompilationUnit.fromWvletString(query)
  )

  private def runSql(query: String): List[Seq[Any]] = run(
    WvletEngine(),
    CompilationUnit.fromSqlString(query)
  )

  private def run(engine: WvletEngine, unit: CompilationUnit): List[Seq[Any]] =
    val compiler  = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
    val compiled  = compiler.compileSingleUnit(unit)
    given Context = compiled.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail("No query"))
    engine.execute(GenSQL.expand(q, compiled.context)).rows.toList

  test("should group by a select item only within their number") {
    same(
      "select a, count(*) as c from (values (1), (1), (2)) t(a) group by 1 order by 1",
      "select count(*) as c from (values (1), (2)) t(a) group by 'x'",
      "select count(*) as c from (values (1), (2)) t(a) group by (-1)::bigint",
      "select count(*) as c from (values (1), (2)) t(a) group by cast(-1 as bigint)"
    )
    val wrong = Seq("5", "0", "-1", "4294967297").flatMap { i =>
      val (d, e) = results(s"select count(*) as c from (values (1), (2)) t(a) group by ${i}")
      Option.unless(
        d.startsWith("error:") &&
          e.contains("GROUP BY term out of range - should be between 1 and 1")
      )(s"group by ${i}\n  duckdb: ${d}\n  engine: ${e}")
    }
    wrong.mkString("\n") shouldBe ""
  }

  test("should count the columns of a star as positions of group by") {
    val t = "from (values (1, 2), (1, 2), (3, 4)) t(a, b)"
    same(
      s"select * ${t} group by 1, 2",
      s"select b, * ${t} group by 1, 2, 3",
      s"select t.*, count(*) as c ${t} group by 1, 2",
      s"select u.*, t.b ${t} join (values (1), (3)) u(a) on t.a = u.a group by 1, 2"
    )
    results(s"select b, * ${t} group by 4") shouldBe (
      "error: Binder Error: GROUP BY term out of range - should be between",
      "error: GROUP BY term out of range - should be between 1 and 3"
    )
    // A column that isn't a key
    results(s"select * ${t} group by 1")._2 shouldContain "must appear in the GROUP BY"
  }

  test("should say why a correlated scalar subquery isn't supported") {
    val t                                = "from (values (1), (2)) t(id)"
    def value(q: String): String         = s"select id, (select ${q}) as v ${t}"
    def error(sql: String): Exception    = intercept[ColumnNotFound](runSql(sql))
    def unsupported(sql: String): String = intercept[UnsupportedCorrelation](runSql(sql)).getMessage

    val u = "from (values (1)) u(k)"
    unsupported(value(s"sum(u.k) ${u} where u.k < t.id")) shouldContain "only in equalities"
    unsupported(
      s"select count(*) as c, (select max(u.k) ${u} where u.k < t.id) as v ${t} group by id"
    ) shouldContain "only in equalities"
    unsupported(value("t.id from (select 1 as x) u")) shouldContain "Unsupported correlated"
    unsupported(value(s"sum(u.k) + t.id ${u} where u.k = t.id")) shouldContain "t.id"
    unsupported(value(s"sum(u.k) ${u} where u.k = t.id group by u.k")) shouldContain
      "GROUP BY or HAVING"
    // A column of neither query
    error(value(s"sum(u.k) ${u} where u.k < t.x")).getMessage shouldContain "not found: t.x"
    error(value(s"sum(u.k) ${u} where u.k = t.id and u.nope = 3")).getMessage shouldContain
      "not found: u.nope"
  }

  test("should read all columns of a star beside an IN subquery over the same table") {
    val dir    = Files.createTempDirectory("planner")
    val engine = WvletEngine(optimizer = OptimizerOptions().withValidatePlans(true))
    try
      Using.resource(DuckDB.connect()) { conn =>
        Seq(
          "o" -> "select * from (values (1), (2)) t(ok)",
          "l" -> "select * from (values (1, 10), (1, 20), (2, 3)) t(k, q)"
        ).foreach { (name, sql) =>
          val path = dir.resolve(s"${name}.parquet").toString
          DuckDB.execute(conn, s"copy (${sql}) to '${path}' (format parquet)")
          engine.catalog.registerParquet(name, path)
        }
      }
      run(
        engine,
        CompilationUnit.fromSqlString("""select l.*, sum(q) as s from o join l on ok = k
            |where ok in (select k from l group by k having sum(q) > 10)
            |group by 1, 2
            |order by 2""".stripMargin)
      ).map(_.map(_.toString)) shouldBe List(Seq("1", "10", "10"), Seq("1", "20", "20"))
    finally
      Using.resource(Files.list(dir))(_.forEach(Files.delete(_)))
      Files.delete(dir)
  }

  test("should keep a listed pivot value that the column can't hold as a column without rows") {
    rows(
      WvletEngine(),
      """from [[2, 1], [1, 3]] as t(x, v)
        |pivot on x in (1.5, 1)
        |agg v.sum
        |""".stripMargin
    ).map(_.map(String.valueOf)) shouldBe List(Seq("null", "3"))
  }

  test("should make one pivot column of the rows with NaN") {
    rows(
      WvletEngine(),
      """from [['nan', 1], ['nan', 3], ['0.5', 5]] as t(s, v)
        |select s::double as x, v
        |pivot on x
        |agg v.sum as s
        |""".stripMargin
    ).map(_.map(_.toString)) shouldBe List(Seq("5", "4"))
  }

  test("should tell whether a subquery has a row") {
    val rows = "from range(20000) t(i)"
    same(
      s"select exists(select 1 ${rows} where i > 19000) as e",
      s"select exists(select 1 ${rows} where i > 20000) as e",
      s"select count(*) as c ${rows} where exists (select 1 ${rows} where i > 19000)",
      s"select count(*) as c ${rows} where not exists (select 1 ${rows} where i > 19000)",
      s"select count(*) as c ${rows} where exists (select 1 ${rows} where i > 20000)"
    )
  }

  test("should reuse the groups of an IN subquery only for keys of the same type") {
    val dir    = Files.createTempDirectory("planner")
    val engine = WvletEngine(optimizer = OptimizerOptions().withValidatePlans(true))
    try
      Using.resource(DuckDB.connect()) { conn =>
        Seq(
          "od" -> "select 9007199254740992.0::double as ok",
          "lb" ->
            "select * from (values (9007199254740992::bigint, 10), (9007199254740993::bigint, 5)) t(k, v)"
        ).foreach { (name, sql) =>
          val path = dir.resolve(s"${name}.parquet").toString
          DuckDB.execute(conn, s"copy (${sql}) to '${path}' (format parquet)")
          engine.catalog.registerParquet(name, path)
        }
      }
      rows(
        engine,
        """from od, lb
          |where ok = k and ok in ({ from lb group by k where v.sum > 5 select k })
          |group by ok
          |select v.sum as s
          |""".stripMargin
      ).map(_.map(_.toString)) shouldBe List(Seq("15"))
    finally
      Using.resource(Files.list(dir))(_.forEach(Files.delete(_)))
      Files.delete(dir)
  }

end EnginePlannerEdgeCasesTest
