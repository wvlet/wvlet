/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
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
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.engine.generated.Ran
import wvlet.lang.model.plan.*

/** The rows of a flow query on the engine and as generated SQL on DuckDB, as sorted text */
object FlowRows:

  /** Bind the vals of a program, as the runner does before it runs a query */
  def defineVals(plan: ExecutionPlan)(using ctx: Context): Unit =
    plan match
      case ExecuteTasks(tasks) =>
        tasks.foreach(defineVals)
      case ExecuteValDef(v) =>
        GenSQL.bindVal(v)
      case _ =>

  /** The rows of a SQL query on DuckDB */
  def duckdb(sql: String): List[String] =
    val conn = DuckDB.connect()
    try
      DifferentialRunner.duckdb(conn, sql, 10000) match
        case Ran.Ok(r) =>
          r.rows.map(_.mkString(",")).sorted.toList
        case other =>
          throw IllegalStateException(s"${other}\n${sql}")
    finally conn.close()

  private[engine] def compiled[A](unit: CompilationUnit, db: DBType, library: String = "")(
      body: (CompilationUnit, Context) => A
  ): A =
    val libraries = Option.when(library.nonEmpty)(CompilationUnit.fromWvletString(library)).toList
    val r = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = db))
      .compileMultipleUnits(libraries, unit)
    r.failureReport.headOption.foreach((_, e) => throw e)
    body(unit, r.context)

  /** The rows of a flow query on the engine. `library` is a file of models and functions */
  def engine(flow: String, library: String = ""): List[String] = rows(
    CompilationUnit.fromWvletString(flow),
    library
  )

  /** The rows of a SQL query on the engine */
  def engineSql(sql: String): List[String] = rows(CompilationUnit.fromSqlString(sql))

  private def rows(query: CompilationUnit, library: String = ""): List[String] =
    compiled(query, DBType.Wvlet, library) { (unit, context) =>
      given Context = context
      defineVals(ExecutionPlanner.plan(unit, context))
      val q = EngineTPCHBench.queryOf(unit).get
      DifferentialRunner
        .engineRows(WvletEngine().execute(GenSQL.expand(q, context)))
        .rows
        .map(_.mkString(",").replaceAll("(\\d)L\\b", "$1"))
        .sorted
        .toList
    }

  /** The rows of the SQL that a flow query compiles to */
  def generated(flow: String, library: String = ""): List[String] = duckdb(sql(flow, library))

  /** The SQL of a target that a flow query compiles to */
  def sql(flow: String, library: String = "", db: DBType = DBType.DuckDB): String = sqlOf(
    CompilationUnit.fromWvletString(flow),
    db,
    library
  )

  /** The SQL of a target that a SQL query compiles to */
  def sqlFromSql(sql: String, db: DBType = DBType.DuckDB): String = sqlOf(
    CompilationUnit.fromSqlString(sql),
    db
  )

  private def sqlOf(unit: CompilationUnit, db: DBType, library: String = ""): String =
    compiled(unit, db, library)((u, c) => GenSQL.generateSQL(u)(using c))

end FlowRows
