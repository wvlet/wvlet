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
import wvlet.lang.compiler.transform.ExpressionEvaluator
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.model.plan.*
import wvlet.lang.engine.catalog.EngineCatalog
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.engine.generated.Ran
import wvlet.lang.engine.generated.Rows
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** A query of spec/corpus, and the SQL that says which rows it must return */
case class CorpusCase(file: String, line: Int, name: String, sql: String, flow: String)

object CorpusCase:
  val dir: Path = Path.of("spec/corpus")

  def parse(file: String, text: String): List[CorpusCase] =
    val lines  = text.linesIterator.toVector
    val starts = lines.indices.filter(lines(_).startsWith("-- case: ")).toList
    starts
      .zipAll(starts.drop(1), -1, lines.size)
      .map { (from, until) =>
        val (header, flow) = lines.slice(from + 1, until).span(_.startsWith("-- sql: "))
        if header.isEmpty || flow.forall(_.isBlank) then
          throw IllegalArgumentException(s"${file}:${from + 1}: a case needs -- sql: and a query")
        CorpusCase(
          file,
          from + 1,
          lines(from).stripPrefix("-- case: "),
          header.map(_.stripPrefix("-- sql: ")).mkString("\n"),
          flow.mkString("\n")
        )
      }

  lazy val all: List[CorpusCase] = Files
    .list(dir)
    .iterator
    .asScala
    .toList
    .sorted
    .filter(p => p.toString.endsWith(".wv") && p.getFileName.toString != "tables.wv")
    .flatMap(p => parse(p.getFileName.toString, Files.readString(p)))

end CorpusCase

/**
  * Runs spec/corpus (design/testing.md): DuckDB runs the hand-written SQL of a case over tables of
  * hand-written SQL, and the query must return its rows from inline values and from Parquet on the
  * engine, and as the SQL generated for DuckDB
  */
class WvletCorpusTest extends UniTest:
  private val stored = WvletEngine()
  private val inline = Files.readString(CorpusCase.dir.resolve("tables.wv"))

  private var conn: Connection = null

  // Without the tables, so that generated SQL can't read one in place of what the query defines
  private var empty: Connection = null
  private var tables            = Path.of(".")

  override def beforeAll: Unit =
    conn = DuckDB.connect()
    empty = DuckDB.connect()
    DuckDB.execute(conn, Files.readString(CorpusCase.dir.resolve("tables.sql")))
    tables = Files.createTempDirectory(Files.createDirectories(Path.of("target/corpus")), "t")
    List("t", "u").foreach { name =>
      val path = tables.resolve(s"${name}.parquet").toString
      DuckDB.execute(conn, s"copy ${name} to '${path}' (format parquet)")
      stored.catalog.registerParquet(name, path)
    }

  override def afterAll: Unit =
    conn.close()
    empty.close()
    Files.walk(tables).sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))

  private def compiled[A](text: String, db: DBType, engine: Option[WvletEngine] = None)(
      body: (CompilationUnit, Context) => A
  ): A =
    val unit     = CompilationUnit.fromWvletString(text)
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = db)
    )
    engine.foreach { e =>
      val sources = e.catalog.tableNames.map(e.catalog.get)
      compiler.setDefaultCatalog(EngineCatalog.toCompileCatalog(sources))
      compiler.setDefaultSchema(EngineCatalog.SchemaName)
    }
    val r = compiler.compileSingleUnit(unit)
    r.failureReport.headOption.foreach((_, e) => throw e)
    body(unit, r.context)

  private def onEngine(text: String, engine: WvletEngine): Rows =
    compiled(text, DBType.Wvlet, Some(engine)) { (unit, context) =>
      given Context = context
      defineVals(ExecutionPlanner.plan(unit, context))
      val query = EngineTPCHBench.queryOf(unit).getOrElse(fail("No query"))
      DifferentialRunner.engineRows(engine.execute(GenSQL.expand(query, context)))
    }

  /** As the runner does before it runs a query that names a val */
  private def defineVals(plan: ExecutionPlan)(using ctx: Context): Unit =
    plan match
      case ExecuteTasks(tasks) =>
        tasks.foreach(defineVals)
      case ExecuteValDef(v) =>
        val expr = ExpressionEvaluator.eval(v.expr)
        v.symbol.symbolInfo = ValSymbolInfo(
          ctx.owner,
          v.symbol,
          v.name,
          expr.dataType,
          expr,
          ctx.compilationUnit
        )
        ctx.enter(v.symbol)
      case _ =>

  private def onDuckDB(sql: String, conn: Connection): Rows =
    DifferentialRunner.duckdb(conn, sql, 10000) match
      case Ran.Ok(r) =>
        r
      case other =>
        fail(s"DuckDB: ${other}\n${sql}")

  private def routes(c: CorpusCase): List[(String, () => Rows)] = List(
    "engine, inline values" -> (() => onEngine(s"${inline}\n${c.flow}", WvletEngine())),
    "engine, Parquet"       -> (() => onEngine(c.flow, stored)),
    "generated SQL"         -> { () =>
      onDuckDB(
        compiled(s"${inline}\n${c.flow}", DBType.DuckDB)((u, x) => GenSQL.generateSQL(u)(using x)),
        empty
      )
    }
  )

  private def shown(r: Rows, ordered: Boolean): List[String] =
    val rows = r.rows.map(_.map(String.valueOf).mkString("[", ", ", "]")).toList
    if ordered then
      rows
    else
      rows.sorted

  CorpusCase
    .all
    .foreach { c =>
      test(s"${c.file}: ${c.name}") {
        val ordered  = "(?is)order by [^)]*$".r.findFirstIn(c.sql).isDefined
        val expected = onDuckDB(c.sql, conn)
        val problems = routes(c).flatMap { (route, run) =>
          try
            val r = run()
            if shown(r, ordered) != shown(expected, ordered) then
              Some(
                s"${route}:\n${shown(r, ordered).mkString("\n")}\nexpected:\n${shown(
                    expected,
                    ordered
                  ).mkString("\n")}"
              )
            else
              DifferentialRunner.typesDiffer(expected, r).map(m => s"${route}: ${m}")
          catch
            // Any error, as it would hide the cases after it
            case NonFatal(e) =>
              Some(s"${route}: ${e.getClass.getSimpleName}: ${e.getMessage}")
        }
        if problems.nonEmpty then
          fail(s"${CorpusCase.dir}/${c.file}:${c.line}: ${problems.mkString("\n")}")
      }
    }

  // Empty results say little: each is here because the empty result is the point
  private val empties = Set("group by over no rows", "not in a subquery with a null")

  test("compare rows, not empty results") {
    val found = CorpusCase.all.filter(c => onDuckDB(c.sql, conn).rows.isEmpty).map(_.name).toSet
    found shouldBe empties
  }

  test("notice rows that are lost, repeated, changed, or in another order") {
    CorpusCase
      .all
      .foreach { c =>
        val r = onDuckDB(c.sql, conn)
        if r.rows.nonEmpty then
          val row   = r.rows.head
          val wrong = List(
            r.copy(rows = r.rows.drop(1)),
            r.copy(rows = row +: r.rows),
            r.copy(rows = row.updated(0, "wrong") +: r.rows.drop(1))
          )
          wrong.foreach(w => (c.name, shown(w, false) == shown(r, false)) shouldBe (c.name, false))
      }
    val r = onDuckDB("select id from t order by id", conn)
    shown(r, true) == shown(r.copy(rows = r.rows.reverse), true) shouldBe false
  }

  test("have cases of different names") {
    val names = CorpusCase.all.map(c => (c.file, c.name))
    names.diff(names.distinct) shouldBe Nil
    (names.size >= 60) shouldBe true
  }

  test("reject a case without SQL or a query") {
    for text <- List("-- case: a\nfrom t", "-- case: a\n-- sql: select 1", "-- case: a") do
      intercept[IllegalArgumentException](CorpusCase.parse("x.wv", text))
  }

end WvletCorpusTest
