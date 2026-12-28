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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.engine.generated.Ran
import wvlet.lang.engine.generated.Rows
import wvlet.uni.test.UniTest

/**
  * Runs a SQL query on each route that Wvlet has for it: on the engine, as the SQL generated for
  * other engines, and converted to Wvlet
  */
trait SqlRoutesConformance:
  self: UniTest =>

  protected def show(r: Rows, ordered: Boolean): List[Seq[String]] =
    val rows = r.rows.map(_.map(v => String.valueOf(v))).toList
    if ordered then
      rows
    else
      rows.sortBy(_.mkString("\n"))

  private lazy val conn = DuckDB.connect()

  protected def closeDuckDB(): Unit = conn.close()

  protected def duckdb(sql: String): Rows =
    DifferentialRunner.duckdb(conn, sql, 10000) match
      case Ran.Ok(r) =>
        r
      case other =>
        throw IllegalStateException(s"${other}: ${sql}")

  private def compiled[A](unit: CompilationUnit, db: DBType)(body: Context => A): A =
    val r = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = db))
      .compileSingleUnit(unit)
    r.failureReport.headOption.foreach((_, e) => throw e)
    body(r.context)

  protected def onEngine(unit: CompilationUnit): Rows =
    compiled(unit, DBType.Wvlet) { ctx =>
      val rel = GenSQL.expand(EngineTPCHBench.queryOf(unit).get, ctx)
      DifferentialRunner.engineRows(WvletEngine().execute(rel)(using ctx))
    }

  protected def generated(unit: CompilationUnit, db: DBType): String =
    compiled(unit, db)(ctx => GenSQL.generateSQL(unit)(using ctx))

  /**
    * Check the rows of `sql` on each route against DuckDB's for it. `query` is what an error shows
    * for it, and `checkSql` sees the SQL generated for a target. Unless `isConvertible`, converting
    * it to Wvlet has to end in an error
    */
  protected def checkRoutes(
      sql: String,
      query: String,
      targets: Seq[DBType] = Seq(DBType.DuckDB, DBType.PostgreSQL),
      isConvertible: Boolean = true
  )(checkSql: (DBType, String) => Unit): Unit =
    val ordered  = "ORDER BY [^)]*$".r.findFirstIn(sql).isDefined
    val expected = show(duckdb(sql), ordered)
    def flow     = WvletGenerator(fromSQL = true).print(
      ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql))
    )
    def same(route: String, text: => String)(rows: => Rows): Unit =
      val actual =
        try
          show(rows, ordered)
        catch
          case e: Exception =>
            throw IllegalStateException(s"${route} failed: ${query}\n${text}\n${e.getMessage}", e)
      if actual != expected then
        fail(s"${route}: ${query}\n${text}\n${actual}\nexpected ${expected}")

    same("engine", sql)(onEngine(CompilationUnit.fromSqlString(sql)))
    targets.foreach { db =>
      val text = generated(CompilationUnit.fromSqlString(sql), db)
      checkSql(db, text)
      same(s"SQL for ${db}", text)(duckdb(text))
    }
    if isConvertible then
      same("flow on the engine", flow)(onEngine(CompilationUnit.fromWvletString(flow)))
      same("flow on DuckDB", flow)(
        duckdb(generated(CompilationUnit.fromWvletString(flow), DBType.DuckDB))
      )
    else
      intercept[WvletLangException](flow).statusCode shouldBe StatusCode.NOT_IMPLEMENTED

  end checkRoutes

end SqlRoutesConformance
