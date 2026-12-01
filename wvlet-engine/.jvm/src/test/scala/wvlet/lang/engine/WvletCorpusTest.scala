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

  private val CaseLine = "-- case: (\\S.*)".r
  private val SqlLine  = "-- sql: (\\S.*)".r

  // Anything that looks like a marker has to be one, or a case would be lost as a comment
  private val LikeMarker = "(?i)\\s*--\\s*(case|sql)\\b.*".r

  def parse(file: String, text: String): List[CorpusCase] =
    val lines                                = text.linesIterator.toVector
    def reject(i: Int, why: String): Nothing =
      throw IllegalArgumentException(s"${file}:${i + 1}: ${why}")

    lines
      .zipWithIndex
      .foreach { (l, i) =>
        if LikeMarker.matches(l) && !CaseLine.matches(l) && !SqlLine.matches(l) then
          reject(i, s"not a marker: ${l}")
      }
    val starts = lines.indices.filter(i => CaseLine.matches(lines(i))).toList
    lines
      .take(starts.headOption.getOrElse(lines.size))
      .zipWithIndex
      .find(!_._1.isBlank)
      .foreach((_, i) => reject(i, "text before the first case"))
    starts
      .zipAll(starts.drop(1), -1, lines.size)
      .map { (from, until) =>
        val (header, flow) = lines.slice(from + 1, until).span(SqlLine.matches(_))
        if header.isEmpty then
          reject(from, "a case needs -- sql: lines after its name")
        if flow.exists(SqlLine.matches(_)) then
          reject(from, "-- sql: lines come before the query")
        if flow.forall(l => l.isBlank || l.trim.startsWith("--")) then
          reject(from, "a case needs a query")
        CorpusCase(
          file,
          from + 1,
          lines(from).stripPrefix("-- case: "),
          header.map(_.stripPrefix("-- sql: ")).mkString("\n"),
          flow.mkString("\n")
        )
      }

  end parse

  /** Whether the SQL orders its result: an ORDER BY outside of every parenthesis */
  def isOrdered(sql: String): Boolean =
    val inner = "\\([^()]*\\)"
    val outer =
      Iterator
        .iterate(sql)(_.replaceAll(inner, ""))
        .sliding(2)
        .collectFirst {
          case Seq(a, b) if a == b =>
            a
        }
        .get
    "(?is)\\border\\s+by\\b".r.findFirstIn(outer).isDefined

  lazy val all: List[CorpusCase] =
    val files = Files.list(dir)
    try files
        .iterator
        .asScala
        .toList
        .sorted
        .filter(p => p.toString.endsWith(".wv") && p.getFileName.toString != "tables.wv")
        .flatMap(p => parse(p.getFileName.toString, Files.readString(p)))
    finally files.close()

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
  // Set only to a folder that this class made, which is deleted at the end
  private var tables = Option.empty[Path]

  override def beforeAll: Unit =
    conn = DuckDB.connect()
    empty = DuckDB.connect()
    DuckDB.execute(conn, Files.readString(CorpusCase.dir.resolve("tables.sql")))
    val dir = Files.createTempDirectory(Files.createDirectories(Path.of("target/corpus")), "t")
    tables = Some(dir)
    List("t", "u").foreach { name =>
      val path = dir.resolve(s"${name}.parquet").toString
      DuckDB.execute(conn, s"copy ${name} to '${path}' (format parquet)")
      stored.catalog.registerParquet(name, path)
    }

  override def afterAll: Unit =
    try List(conn, empty).filter(_ != null).foreach(_.close())
    finally
      // The files by name: nothing else is deleted, whatever the folder is
      tables.foreach { dir =>
        List("t", "u").foreach(name => Files.deleteIfExists(dir.resolve(s"${name}.parquet")))
        Files.deleteIfExists(dir)
      }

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
        val ordered  = CorpusCase.isOrdered(c.sql)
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
  private val empties = Set(
    "group.wv" -> "group by over no rows",
    "join.wv"  -> "not in a subquery with a null"
  )

  test("compare rows, not empty results") {
    val found =
      CorpusCase
        .all
        .filter(c => onDuckDB(c.sql, conn).rows.isEmpty)
        .map(c => (c.file, c.name))
        .toSet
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
    val sorted = CorpusCase.all.filter(c => CorpusCase.isOrdered(c.sql))
    (sorted.size >= 5) shouldBe true
    sorted.foreach { c =>
      val r = onDuckDB(c.sql, conn)
      (c.name, shown(r, true) == shown(r.copy(rows = r.rows.reverse), true)) shouldBe
        (c.name, false)
    }
  }

  test("tell an order of the result from one inside it") {
    for (sql, ordered) <- List(
        "select a from t order by a"                                             -> true,
        "select max(v) from t group by k order by max(v) desc, coalesce(k, 'z')" -> true,
        "select sum(v) over (order by id) from t"                                -> false,
        "select * from (select id from t order by id limit 4)"                   -> false
      )
    do
      (sql, CorpusCase.isOrdered(sql)) shouldBe (sql, ordered)
  }

  test("have cases of different names") {
    val names = CorpusCase.all.map(c => (c.file, c.name))
    names.diff(names.distinct) shouldBe Nil
    (names.size >= 60) shouldBe true
  }

  test("reject files with lost or incomplete cases") {
    val good = "-- case: a\n-- sql: select 1\nfrom t"
    CorpusCase.parse("x.wv", good).size shouldBe 1
    for text <- List(
        "-- case: a\nfrom t",
        "-- case: a\n-- sql: select 1",
        "-- case: a\n-- sql: select 1\n-- only a comment",
        "-- case: a",
        "-- case: a\n-- sql: \nfrom t",
        s"from t\n${good}",
        s"${good}\n-- sql: select 2",
        s"${good}\n-- case:b\n-- sql: select 1\nfrom t",
        s"${good}\n--case: b\n-- sql: select 1\nfrom t",
        s"${good}\n-- Case: b\n-- sql: select 1\nfrom t",
        "from t"
      )
    do
      intercept[IllegalArgumentException](CorpusCase.parse("x.wv", text))
  }

  test("have one query per case") {
    CorpusCase
      .all
      .foreach { c =>
        val n =
          compiled(s"${inline}\n${c.flow}", DBType.Wvlet) { (unit, _) =>
            unit.resolvedPlan match
              case p: PackageDef =>
                p.statements.count(_.isInstanceOf[Query])
              case _ =>
                0
          }
        (c.file, c.name, n) shouldBe (c.file, c.name, 1)
      }
  }

end WvletCorpusTest
