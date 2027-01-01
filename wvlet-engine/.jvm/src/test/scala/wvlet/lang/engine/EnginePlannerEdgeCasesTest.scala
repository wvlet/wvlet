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
import wvlet.lang.engine.plan.OptimizerOptions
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
  private def rows(engine: WvletEngine, query: String): List[Seq[Any]] =
    val unit      = CompilationUnit.fromWvletString(query)
    val compiler  = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
    val compiled  = compiler.compileSingleUnit(unit)
    given Context = compiled.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    engine.execute(GenSQL.expand(q, compiled.context)).rows.toList

  test("should group by a select item only within their number") {
    same(
      "select a, count(*) as c from (values (1), (1), (2)) t(a) group by 1 order by 1",
      "select count(*) as c from (values (1), (2)) t(a) group by 'x'"
    )
    val wrong = Seq("5", "0", "4294967297").flatMap { i =>
      val (d, e) = results(s"select count(*) as c from (values (1), (2)) t(a) group by ${i}")
      Option.unless(
        d.startsWith("error:") &&
          e.contains("GROUP BY term out of range - should be between 1 and 1")
      )(s"group by ${i}\n  duckdb: ${d}\n  engine: ${e}")
    }
    wrong.mkString("\n") shouldBe ""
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
