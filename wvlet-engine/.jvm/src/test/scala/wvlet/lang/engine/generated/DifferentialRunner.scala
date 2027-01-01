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
package wvlet.lang.engine.generated

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.engine.EngineConformance
import wvlet.lang.engine.EngineResult
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.FlowRows
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.fuzz.QuerySurvival
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.plan.UnsupportedCorrelation
import wvlet.lang.engine.vector.PType
import wvlet.uni.test.fuzz.Reduce
import wvlet.uni.test.check.Shrink
import wvlet.uni.test.result.ResultCompare
import wvlet.uni.test.result.ResultCompareConfig

import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import java.util.concurrent.atomic.AtomicReference

/** A column's type class (None when the engine doesn't type it) and the rows, in order */
case class Rows(types: Seq[Option[String]], rows: Seq[Seq[Any]])

/** What running a query gave */
enum Ran:
  case Ok(rows: Rows)
  case Failed(message: String, error: Throwable)
  case TimedOut

  /** The language has no form for the query */
  case NotExpressible(reason: String)

/** What a comparison established. Only [[Compared]] is evidence */
enum Outcome(val label: String):
  case Compared                                    extends Outcome("compared")
  case OnlyNulls                                   extends Outcome("compared, only NULLs")
  case Empty                                       extends Outcome("compared, empty")
  case BothFail                                    extends Outcome("both fail")
  case Unsupported(reason: String)                 extends Outcome("unsupported")
  case TimedOut(side: String)                      extends Outcome("timed out")
  case OneSideFails(side: String, message: String) extends Outcome("one side fails")
  case Differs(message: String)                    extends Outcome("rows differ")

  /** DuckDB returns other rows with its optimizer off, and those are Wvlet's: not evidence */
  case OracleDisagrees extends Outcome("DuckDB disagrees with itself")

  def isFailure: Boolean =
    this match
      case _: OneSideFails | _: Differs | _: TimedOut =>
        true
      case _ =>
        false

  /** Reduction keeps to failures of one signature */
  def signature: String =
    this match
      case OneSideFails(side, m) =>
        s"${side} ${m.replaceAll("[0-9]+|'[^']*'", "#").take(60)}"
      case Differs(m) if m.startsWith("column") =>
        "types differ"
      case o =>
        o.label

enum DamagedOutcome(val label: String):
  case SameRows                     extends DamagedOutcome("same rows")
  case Empty                        extends DamagedOutcome("same, empty")
  case BothReject                   extends DamagedOutcome("both reject")
  case OnlyWvletRejects             extends DamagedOutcome("only Wvlet rejects")
  case OnlyDuckDBRejects(m: String) extends DamagedOutcome("only DuckDB rejects")
  case OtherRows(m: String)         extends DamagedOutcome("other rows")
  case KnownShape                   extends DamagedOutcome("accepted, a known difference")
  case TimedOut                     extends DamagedOutcome("timed out")

  def isFailure: Boolean =
    this match
      case SameRows | Empty | BothReject | OnlyWvletRejects | KnownShape =>
        false
      case _ =>
        true

/** A way from a generated query to rows */
enum Route(val label: String):
  case Flow   extends Route("flow")
  case Sql    extends Route("sql")
  case GenSql extends Route("gensql")

enum Storage(val label: String):
  case Inline  extends Storage("inline")
  case Parquet extends Storage("parquet")

/** The tables of one set of rows, in DuckDB and in Parquet files */
class Database(conn: Connection, dir: Path, id: String, val tables: Map[String, Vector[EdgeRow]]):
  def tableName(table: String): String = s"${id}_${table}"

  val parquet: Map[String, String] = tables.map { (name, rows) =>
    val cols = EdgeTables.columns
    DuckDB.execute(
      conn,
      s"create or replace table ${name} (${cols.map(c => s"${c.name} ${c.t.sql}").mkString(", ")})"
    )
    if rows.nonEmpty then
      val values = rows.map(r =>
        cols.zip(r.values).map((c, v) => OracleSql.literal(Lit(v, c.t))).mkString("(", ", ", ")")
      )
      DuckDB.execute(conn, s"insert into ${name} values ${values.mkString(", ")}")
    val path = dir.resolve(s"${id}_${name}.parquet").toString
    DuckDB.execute(conn, s"copy ${name} to '${path}' (format parquet)")
    name -> path
  }

object DuckDB:
  def execute(conn: Connection, sql: String): Unit =
    val st = conn.createStatement()
    try st.execute(sql)
    finally st.close()

  def connect(): Connection =
    Class.forName("org.duckdb.DuckDBDriver")
    val conn = DriverManager.getConnection("jdbc:duckdb:")
    execute(conn, "set TimeZone = 'UTC'")
    execute(conn, "set threads = 1")
    conn

/**
  * Runs a generated query on DuckDB (the oracle) and on each route and storage, and compares the
  * rows. A seeded `fault` changes the query that Wvlet gets, which the comparison must notice
  */
class DifferentialRunner(
    oracle: Query => String = OracleSql.print,
    fault: Query => Query = identity,
    timeoutMillis: Long = 10000
) extends AutoCloseable:
  import DifferentialRunner.*

  private val conn = DuckDB.connect()
  private val dir  = Files.createTempDirectory(
    Files.createDirectories(Path.of("target/generated-queries")),
    "tables"
  )

  private val defaultEngine = WvletEngine()
  private var engine        = defaultEngine
  // Engines with other optimizer options, over the same tables
  private val otherEngines = collection.mutable.LinkedHashMap.empty[OptimizerOptions, WvletEngine]
  private def newCompiler  = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  private var databases = 0
  // DuckDB's rows per oracle SQL of the current tables
  private var oracleRows                   = Option.empty[(String, Ran)]
  private var db                           = database(EdgeTables.tables)
  def tables: Map[String, Vector[EdgeRow]] = db.tables

  private def database(tables: Map[String, Vector[EdgeRow]]): Database =
    databases += 1
    oracleRows = None
    val d = Database(conn, dir.toAbsolutePath, s"db${databases}", tables)
    d.parquet.foreach((name, path) => engine.catalog.registerParquet(d.tableName(name), path))
    d

  /** The optimizer options of the engine's default runs */
  def defaultOptimizer: OptimizerOptions = defaultEngine.optimizer

  /** Run `body` with the engine planning by `options` instead of the default ones */
  def withOptimizer[A](options: OptimizerOptions)(body: => A): A =
    val e = otherEngines.getOrElseUpdate(
      options, {
        if otherEngines.size >= 64 then
          otherEngines.remove(otherEngines.head._1)
        // Shares the default engine's catalog, so it reads the same tables
        defaultEngine.withOptimizer(options)
      }
    )
    engine = e
    try body
    finally engine = defaultEngine

  /** The optimizer rules that fire when the engine plans `q` by `route` (flow or sql) */
  def firedRules(q: Query, route: Route, storage: Storage): Either[String, Map[String, Int]] =
    val unit = text(fault(q), route, storage).map(t =>
      route match
        case Route.Flow =>
          CompilationUnit.fromWvletString(t)
        case _ =>
          CompilationUnit.fromSqlString(t)
    )
    unit match
      case None =>
        Left("no form")
      case Some(u) =>
        try
          compiled(u) { rel =>
            val stages = engine.planStages(rel)
            stages.close()
            Right(stages.firedRules)
          }
        catch
          case e: Exception =>
            Left(messageOf(e))

  def withTables[A](tables: Map[String, Vector[EdgeRow]])(body: => A): A =
    val saved = db.tables
    db = database(tables)
    try body
    finally db = database(saved)

  override def close(): Unit =
    conn.close()
    Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))

  private def timed(onTimeout: () => Unit)(body: => Ran): Ran =
    DifferentialRunner.timed(timeoutMillis)(onTimeout)(body)

  def duckdb(sql: String): Ran = DifferentialRunner.duckdb(conn, sql, timeoutMillis)

  /** The rows of `q` on DuckDB, not cached */
  def onDuckDB(q: Query): Ran = duckdb(oracle(q))

  def expected(q: Query): Ran =
    val sql = oracle(q)
    oracleRows match
      case Some((s, r)) if s == sql =>
        r
      case _ =>
        val r = duckdb(sql)
        oracleRows = Some((sql, r))
        r

  private def compiled[A](unit: CompilationUnit)(
      body: Context ?=> wvlet.lang.model.plan.Relation => A
  ): A =
    val text     = unit.sourceFile.getContentAsString
    val (rel, c) =
      lastCompiled match
        case Some((t, rel, c)) if t == text =>
          (rel, c)
        case _ =>
          // A compiler keeps every unit it compiled: 20,000 seeds would fill a CI runner's heap
          if compiles % 2000 == 1999 then
            compiler = newCompiler
          compiles += 1
          val r = compiler.compileSingleUnit(unit)
          r.failureReport.headOption.foreach((_, e) => throw e)
          val rel = GenSQL.expand(
            EngineTPCHBench.queryOf(unit).getOrElse(throw IllegalStateException("No query")),
            r.context
          )
          lastCompiled = Some((text, rel, r.context))
          (rel, r.context)
    body(using c)(rel)

  private var compiler = newCompiler
  private var compiles = 0

  // The flow and the GenSQL routes read one text
  @volatile
  private var lastCompiled = Option.empty[(String, wvlet.lang.model.plan.Relation, Context)]

  private def runEngine(unit: CompilationUnit): Ran =
    timed(() => ()) {
      compiled(unit) { rel =>
        Ran.Ok(engineRows(engine.execute(rel)))
      }
    }

  /** The text of the query for a route, or None when the language has no form for it */
  def text(q: Query, route: Route, storage: Storage): Option[String] =
    // The inline rows hold only the columns the query reads
    val read = collection.mutable.Set.empty[(String, String)]
    q.allExprs
      .foreach(
        _.foreach {
          case E.Col(rel, n, _, _) =>
            read += rel -> n
          case _ =>
        }
      )
    def columnsOf(alias: String): List[EdgeColumn] =
      EdgeTables.columns.filter(c => read((alias, c.name))) match
        case Nil =>
          List(EdgeTables.column("k"))
        case cs =>
          cs
    def columnNames(alias: String) = columnsOf(alias).map(_.name).mkString(", ")
    lazy val flow                  = WvletFlow((t, a) =>
      storage match
        case Storage.Parquet =>
          Some(s"'${db.parquet(t)}' as ${a}")
        case Storage.Inline =>
          inlineFlow(t, columnsOf(a)).map(v => s"${v} as ${a}(${columnNames(a)})")
    )
    route match
      case Route.Sql =>
        if storage == Storage.Inline && usesEmpty(q) then
          None
        else
          val sql = PlainSql((t, a) =>
            storage match
              case Storage.Parquet =>
                // SqlParser has no file references: the files are tables of the catalog
                s"${db.tableName(t)} as ${a}"
              case Storage.Inline =>
                s"(values ${inlineRows(
                    t,
                    columnsOf(a),
                    l => s"cast(${sqlText(l)} as ${l.t.sql})",
                    "(",
                    ")"
                  )}) as ${a}(${columnNames(a)})"
          )
          Some(sql.print(q))
      case _ =>
        flow.print(q)

  end text

  private def sqlText(l: Lit): String = l
    .text
    .map(v => s"'${v.replace("'", "''")}'")
    .getOrElse("null")

  private def inlineRows(
      t: String,
      columns: List[EdgeColumn],
      f: Lit => String,
      open: String,
      close: String
  ): String = db
    .tables(t)
    .map(r =>
      EdgeTables
        .columns
        .zip(r.values)
        .collect {
          case (c, v) if columns.contains(c) =>
            f(Lit(v, c.t))
        }
        .mkString(open, ", ", close)
    )
    .mkString(", ")

  private def inlineFlow(t: String, columns: List[EdgeColumn]): Option[String] =
    val w = WvletFlow((_, _) => None)
    Option.when(db.tables(t).nonEmpty)(s"[${inlineRows(t, columns, l => w.cell(l), "[", "]")}]")

  private def usesEmpty(q: Query): Boolean =
    def go(s: Source): Boolean =
      s match
        case Source.Empty =>
          false
        case Source.Table(n, _) =>
          db.tables(n).isEmpty
        case Source.Derived(x, _) =>
          usesEmpty(x)
        case Source.Shared(_, x, _) =>
          usesEmpty(x)
        case Source.Join(_, l, r, _) =>
          go(l) || go(r)
    go(q.from) || q.operands.exists(usesEmpty) || q.exprs.flatMap(_.subqueries).exists(usesEmpty)

  def run(q: Query, route: Route, storage: Storage): Ran = runText(
    text(fault(q), route, storage),
    route
  )

  /** The program as text. An empty table has no inline form */
  def text(p: FlowProgram, storage: Storage): Option[String] =
    val vals   = collection.mutable.LinkedHashMap.empty[String, String]
    var inline = true
    val body   = FlowPrinter { t =>
      storage match
        case Storage.Parquet =>
          s"'${db.parquet(t)}'"
        case Storage.Inline =>
          inlineFlow(t, EdgeTables.columns) match
            case Some(rows) =>
              vals(t) = s"val ${t}(${EdgeTables.columns.map(_.name).mkString(", ")}) = ${rows}\n"
            case None =>
              inline = false
          t
    }.print(p)
    Option.when(inline)(s"${vals.values.mkString}${body}")

  private def runText(text: Option[String], route: Route): Ran =
    text match
      case None =>
        Ran.NotExpressible("no form")
      case Some(t) =>
        route match
          case Route.Sql =>
            runEngine(CompilationUnit.fromSqlString(t))
          case Route.Flow =>
            runEngine(CompilationUnit.fromWvletString(t))
          case Route.GenSql =>
            // The SQL is generated on a thread of its own too
            val sql = AtomicReference[String]()
            timed(() => ()) {
              compiled(CompilationUnit.fromWvletString(t)) { rel =>
                sql.set(GenSQL.generateSQLFromRelation(rel, addHeader = false).sql)
              }
              Ran.Ok(Rows(Nil, Nil))
            } match
              case Ran.Ok(_) =>
                duckdb(sql.get())
              case Ran.Failed(m, e) =>
                Ran.Failed(s"GenSQL: ${m}", e)
              case other =>
                other

  def compare(q: Query, route: Route, storage: Storage): Outcome =
    compare(q, route)(run(q, route, storage))

  /** Compares what `written` returns with the meaning of `p`: they differ only by a seeded fault */
  def compare(
      p: FlowProgram,
      route: Route,
      storage: Storage,
      written: Option[FlowProgram] = None
  ): Outcome =
    val program = written.getOrElse(p)
    compare(p.meaning, route)(runProgram(text(program, storage), route)) match
      case Outcome.OneSideFails("Wvlet", m)
          if columnClash.findFirstMatchIn(m).exists(x => program.namesOfColumnsToo(x.group(1))) ||
            modelClash.findFirstMatchIn(m).exists(x => program.namesOfModelParamsToo(x.group(1))) =>
        Outcome.Unsupported("a name of two things")
      case other =>
        other

  /** As a user's program runs: a compiler of its own for the route's database, and its vals */
  private def runProgram(text: Option[String], route: Route): Ran =
    text match
      case None =>
        Ran.NotExpressible("no form")
      case Some(t) if route == Route.GenSql =>
        val sql = AtomicReference[String]()
        timed(() => ()) {
          sql.set(FlowRows.sql(t))
          Ran.Ok(Rows(Nil, Nil))
        } match
          case Ran.Ok(_) =>
            duckdb(sql.get())
          case Ran.Failed(m, e) =>
            Ran.Failed(s"GenSQL: ${m}", e)
          case other =>
            other
      case Some(t) =>
        timed(() => ()) {
          FlowRows.compiled(CompilationUnit.fromWvletString(t), DBType.Wvlet) { (unit, context) =>
            given Context = context
            FlowRows.defineVals(ExecutionPlanner.plan(unit, context))
            val query = EngineTPCHBench
              .queryOf(unit)
              .getOrElse(throw IllegalStateException("No query"))
            Ran.Ok(engineRows(engine.execute(GenSQL.expand(query, context))))
          }
        }

  end runProgram

  private def compare(q: Query, route: Route)(run: => Ran): Outcome =
    def once: (Ran, Ran) = (expected(q), run)
    val first            = once
    val (exp, actual)    =
      outcome(q, first._1, first._2, Some(route)) match
        case Outcome.TimedOut(_) =>
          // A stall of the machine: alone, the query gets another chance
          oracleRows = None
          once
        case _ =>
          first
    outcome(q, exp, actual, Some(route)) match
      case o @ (Outcome.Differs(_) | Outcome.OneSideFails(_, _)) =>
        // The same result of Wvlet, against DuckDB's two
        val unoptimized         = withoutOptimizer(duckdb(oracle(q)))
        def matches(o: Outcome) =
          o == Outcome.Compared || o == Outcome.Empty || o == Outcome.OnlyNulls
        if !matches(outcome(q, exp, unoptimized)) && matches(outcome(q, unoptimized, actual)) then
          Outcome.OracleDisagrees
        else if failsOnOptimizedValue(route, actual) &&
          matches(outcome(q, exp, withoutOptimizer(run), Some(route)))
        then
          // DuckDB also runs the generated SQL. Its optimizer may evaluate an expression on rows the
          // query drops (a join key's condition on the other side), and fail there
          Outcome.OracleDisagrees
        else
          o
      case o =>
        o

  /** Whether DuckDB failed on a value while running SQL that Wvlet generated */
  private def failsOnOptimizedValue(route: Route, actual: Ran): Boolean =
    (route, actual) match
      case (Route.GenSql, Ran.Failed(_, e: java.sql.SQLException)) =>
        isValueError(e)
      case _ =>
        false

  private def withoutOptimizer[A](body: => A): A =
    DuckDB.execute(conn, "pragma disable_optimizer")
    try body
    finally DuckDB.execute(conn, "pragma enable_optimizer")

  /** The query as SQL over tables that have the same names on DuckDB and on the engine */
  def sharedText(q: Query): String =
    db.parquet.foreach((name, path) => engine.catalog.registerParquet(name, path))
    PlainSql((t, a) => s"${t} as ${a}").print(q)

  /**
    * Damaged SQL on both: Wvlet must reject what DuckDB rejects, and return DuckDB's rows
    * otherwise. What only Wvlet rejects is counted, since the parsers' syntax differs
    */
  def compareDamaged(sql: String, run: String = ""): DamagedOutcome =
    val onEngine =
      if run.isEmpty then
        sql
      else
        run
    (duckdb(sql), runEngine(CompilationUnit.fromSqlString(onEngine))) match
      case (Ran.TimedOut, _) | (_, Ran.TimedOut) =>
        DamagedOutcome.TimedOut
      case (_, Ran.Failed(m, e)) if QuerySurvival.isCrash(e) =>
        DamagedOutcome.OtherRows(s"Wvlet crashes: ${m}")
      case (Ran.Failed(_, _), Ran.Failed(_, _)) =>
        DamagedOutcome.BothReject
      case (Ran.Failed(m, _), Ran.Ok(_)) =>
        DamagedOutcome.OnlyDuckDBRejects(m)
      case (Ran.Ok(_), Ran.Failed(m, e)) if !e.isInstanceOf[WvletLangException] =>
        // A crash isn't a rejection
        DamagedOutcome.OtherRows(s"Wvlet crashes: ${m}")
      case (Ran.Ok(_), Ran.Failed(_, _)) =>
        DamagedOutcome.OnlyWvletRejects
      case (Ran.Ok(e), Ran.Ok(a)) if typesDiffer(e, a).isDefined =>
        DamagedOutcome.OtherRows(typesDiffer(e, a).getOrElse(""))
      case (Ran.Ok(Rows(_, Nil)), Ran.Ok(Rows(_, Nil))) =>
        DamagedOutcome.Empty
      case (Ran.Ok(e), Ran.Ok(a)) =>
        val sameRows = ResultCompare.same(
          a.rows,
          e.rows,
          ResultCompareConfig().withAbsTolerance(0.0).withRelTolerance(1e-9)
        )
        if sameRows then
          DamagedOutcome.SameRows
        else
          DamagedOutcome.OtherRows(s"expected ${e.rows.take(3)}, but got ${a.rows.take(3)}")
      case (e, a) =>
        DamagedOutcome.OtherRows(s"${e}, ${a}")
    end match

  end compareDamaged

  /**
    * The results of a known difference's query on DuckDB and on the engine, as text. The rows are
    * sorted, so a wrong ORDER BY doesn't show
    */
  def results(e: KnownDifferences.Entry): (String, String) =
    val unit =
      e.language match
        case KnownDifferences.Language.Sql =>
          CompilationUnit.fromSqlString(e.query)
        case KnownDifferences.Language.Flow =>
          CompilationUnit.fromWvletString(e.query)
    (show(duckdb(e.oracleSql)), show(runEngine(unit)))

  private def show(r: Ran): String =
    r match
      case Ran.Ok(Rows(types, rows)) =>
        val ts = types.map(_.getOrElse("untyped")).mkString(", ")
        s"${ts}: ${rows.map(_.map(showValue).mkString("(", ", ", ")")).sorted.mkString(" ")}"
      case Ran.Failed(m, e) if !e.isInstanceOf[java.sql.SQLException] && QuerySurvival.isCrash(e) =>
        s"crash: ${m.take(60)}"
      case Ran.Failed(m, _) =>
        // The JVM leaves the detail out once it has thrown many overflows
        val stable = m.stripSuffix(": long overflow")
        s"error: ${stable.takeWhile(_ != '(').trim.take(60)}"
      case other =>
        other.toString

  private def showValue(v: Any): String =
    v match
      case null =>
        "NULL"
      case p: Product =>
        p.productElement(
            if p.productElement(0) == "exact" then
              1
            else
              p.productArity - 1
          )
          .toString
      case other =>
        other.toString

  /** Whether DuckDB gives other rows for the oracle's SQL with its optimizer off */
  def oracleDisagreesWithItself(q: Query): Option[String] =
    val before = duckdb(oracle(q))
    val after  = withoutOptimizer(duckdb(oracle(q)))
    outcome(q, before, after) match
      case o if o.isFailure =>
        Some(o.toString)
      case _ =>
        None

  /** The program with fewer operators, definitions, and expressions that fails alike */
  def reduce(p: FlowProgram, route: Route, storage: Storage): FlowProgram =
    val signature = compare(p, route, storage).signature
    Reduce.shrink(
      p,
      x =>
        x.isValid && {
          val o = compare(x, route, storage)
          o.isFailure && o.signature == signature
        },
      1000
    )(using FlowShrink.program)

  def reduce(q: Query, route: Route, storage: Storage): (Query, Map[String, Vector[EdgeRow]]) =
    val signature                = compare(q, route, storage).signature
    def fails(x: Query): Boolean =
      x.isValid && {
        val o = compare(x, route, storage)
        o.isFailure && o.signature == signature
      }
    val small = Reduce.shrink(q, fails, 2000)(using QueryShrink.query)
    // Then the rows, one table at a time. An empty table has no inline form
    val rows =
      db.tables
        .keys
        .toSeq
        .sorted
        .foldLeft(db.tables) { (ts, name) =>
          val kept = Reduce.ddmin[EdgeRow](
            ts(name),
            rs => withTables(ts.updated(name, rs.toVector))(fails(small)),
            200
          )
          ts.updated(name, kept.toVector)
        }
    val again = withTables(rows)(Reduce.shrink(small, fails, 500)(using QueryShrink.query))
    (again, rows)

end DifferentialRunner

object DifferentialRunner:
  /**
    * The ORDER BY key of a row at the `order` columns. A double that exactDoubles wrote as text is
    * read back, so that ResultCompare compares it as a number: -0.0 and 0.0 are one key, as in SQL
    */
  def orderKey(order: Seq[Int]): Seq[Any] => Seq[Any] = r => order.map(i => numeric(r(i)))

  private def numeric(v: Any): Any =
    v match
      case s: String if s.startsWith("double ") =>
        s.stripPrefix("double ").toDoubleOption.getOrElse(s)
      case other =>
        other

  /** Run `body` on a thread that is interrupted at the deadline */
  def timed(timeoutMillis: Long)(onTimeout: () => Unit)(body: => Ran): Ran =
    val result = AtomicReference[Ran](Ran.TimedOut)
    val t      = Thread(() =>
      try
        result.set(body)
      catch
        case e: Throwable =>
          result.set(Ran.Failed(messageOf(e), e))
    )
    t.setDaemon(true)
    t.start()
    t.join(timeoutMillis)
    if t.isAlive then
      onTimeout()
      t.interrupt()
      t.join(5000)
      if t.isAlive then
        // It still uses the engine or the connection: later results couldn't be trusted
        throw IllegalStateException("A timed-out query doesn't stop")
      Ran.TimedOut
    else
      result.get()

  def duckdb(conn: Connection, sql: String, timeoutMillis: Long): Ran =
    val st = conn.createStatement()
    try
      timed(timeoutMillis)(() => st.cancel()) {
        val rs    = st.executeQuery(sql)
        val md    = rs.getMetaData
        val n     = md.getColumnCount
        val types = (1 to n).map(i => duckdbClass(md.getColumnTypeName(i)))
        val rows  = Seq.newBuilder[Seq[Any]]
        while rs.next() do
          rows += (1 to n).map(i => canonical(EngineConformance.readJdbc(rs, i)))
        Ran.Ok(Rows(types, rows.result()))
      }
    finally st.close()

  def engineRows(res: EngineResult): Rows = Rows(
    res.schema.types.map(engineClass).toSeq,
    res
      .rows
      .map(r =>
        r.indices.map(i => canonical(EngineConformance.normalizeEngine(r(i), res.schema(i).ptype)))
      )
      .toSeq
  )

  def messageOf(e: Throwable): String = Option(e.getMessage)
    .getOrElse(e.getClass.getName)
    .linesIterator
    .take(1)
    .mkString
    // Not shorter: the paths in a message differ in length by machine
    .take(2000)

  private val ListSuffix = "(.*)\\[\\d*\\]".r

  /** A fixed-size ARRAY (`INTEGER[3]`) is of the class of a list */
  private def duckdbClass(name: String): Option[String] =
    name match
      case ListSuffix(element) =>
        duckdbClass(element).map(e => s"${e}[]")
      case _ =>
        scalarClass(name)

  private def scalarClass(name: String): Option[String] =
    name.takeWhile(_ != '(').toUpperCase match
      case "TINYINT" | "SMALLINT" | "INTEGER" | "BIGINT" =>
        Some("integer")
      case "HUGEINT" =>
        Some("hugeint")
      case "DOUBLE" | "FLOAT" =>
        Some("double")
      case "DECIMAL" =>
        Some("decimal")
      case "VARCHAR" =>
        Some("string")
      case other =>
        Some(other.toLowerCase)

  private def engineClass(t: PType): Option[String] =
    t match
      case PType.Int32 | PType.Int64 =>
        Some("integer")
      case PType.Float64 =>
        Some("double")
      case PType.Decimal(_, _) =>
        Some("decimal")
      case PType.ListT(e) =>
        engineClass(e).map(c => s"${c}[]")
      case _: PType.StructT =>
        Some("struct")
      case _: PType.MapT =>
        Some("map")
      case PType.Null | PType.AnyT =>
        None
      case other =>
        Some(other.name)

  /** A value tagged with its class, so that only doubles compare as numbers */
  def canonical(v: Any): Any =
    v match
      case null =>
        null
      case l: Long =>
        ("exact", java.math.BigDecimal.valueOf(l).stripTrailingZeros.toPlainString, "integer")
      case b: java.math.BigInteger =>
        ("exact", java.math.BigDecimal(b).stripTrailingZeros.toPlainString, "integer")
      case b: java.math.BigDecimal =>
        ("exact", b.stripTrailingZeros.toPlainString, "decimal")
      case d: Double =>
        d
      case b: Boolean =>
        s"boolean ${b}"
      case s: String =>
        ("string", s)
      case EngineConformance.Tagged(cls, text) =>
        (cls, text)
      case other =>
        (other.getClass.getSimpleName, other.toString)

  /** Doubles by their bits (NaN equals itself), unless the column's value is approximate */
  private def exactDoubles(approximate: Seq[Boolean])(row: Seq[Any]): Seq[Any] = row
    .zip(approximate)
    .map {
      case (d: Double, false) =>
        s"double ${d}"
      case (v, _) =>
        v
    }

  def typesDiffer(e: Rows, a: Rows): Option[String] =
    if e.types.size != a.types.size then
      Some(s"${e.types.size} columns expected, but got ${a.types.size}")
    else
      e.types
        .zip(a.types)
        .zipWithIndex
        .collectFirst {
          case ((Some(x), None), i) =>
            s"column ${i + 1} is of type ${x}, but the engine doesn't type it"
          case ((Some(x), Some(y)), i) if !sameClass(x, y) =>
            s"column ${i + 1} is of type ${x}, but got ${y}"
        }

  /** A hugeint, also in a list, may come back as an integer or decimal: the engine has none */
  private def sameClass(duckdb: String, engine: String): Boolean =
    duckdb == engine ||
      duckdb == "hugeint" &&
      (engine == "integer" || engine == "decimal") ||
      duckdb.endsWith("[]") &&
      engine.endsWith("[]") && sameClass(duckdb.stripSuffix("[]"), engine.stripSuffix("[]"))

  /** Integers and decimals of one value are equal only where the engine stands in for a hugeint */
  private def widen(r: Seq[Any], other: Seq[Option[String]], mine: Seq[Option[String]]): Seq[Any] =
    r.indices
      .map(i =>
        r(i) match
          case ("exact", text, cls) =>
            if other(i).contains("decimal") && mine(i).contains("hugeint") then
              ("exact", text, "decimal")
            else
              ("exact", text, cls)
          case v =>
            v
      )

  def outcome(q: Query, expected: Ran, actual: Ran, route: Option[Route] = None): Outcome =
    (expected, actual) match
      case (_, Ran.NotExpressible(reason)) =>
        Outcome.Unsupported(reason)
      case (Ran.TimedOut, _) =>
        Outcome.TimedOut("DuckDB")
      case (_, Ran.TimedOut) =>
        Outcome.TimedOut("engine")
      case (Ran.Failed(m, e), _) if !q.mayFail || !isValueError(e) =>
        Outcome.OneSideFails("DuckDB", m)
      case (Ran.Failed(_, _), Ran.Failed(m, e)) if !isValueError(e) =>
        // DuckDB fails on a value, but Wvlet on the query itself
        Outcome.OneSideFails("Wvlet", m)
      case (Ran.Failed(_, _), Ran.Failed(_, _)) =>
        Outcome.BothFail
      case (Ran.Ok(_), Ran.Failed(_, e))
          if isNotImplemented(e) &&
            unsupported.exists((routes, m, _) =>
              route.forall(routes) && messageOf(e).contains(m)
            ) =>
        Outcome.Unsupported(messageOf(e))
      case (Ran.Ok(_), Ran.Failed(m, _)) =>
        Outcome.OneSideFails("Wvlet", m)
      case (Ran.Failed(m, _), Ran.Ok(_)) =>
        Outcome.OneSideFails("DuckDB", m)
      case (Ran.Ok(e), Ran.Ok(a)) =>
        typesDiffer(e, a) match
          case Some(m) =>
            Outcome.Differs(m)
          case None =>
            val approximate = q.outputs.map(_.approximate)
            val er          = e.rows.map(r => exactDoubles(approximate)(widen(r, a.types, e.types)))
            val ar          = a.rows.map(r => exactDoubles(approximate)(r))
            val config      = ResultCompareConfig().withAbsTolerance(0.0).withRelTolerance(1e-9)
            val order       = q.order.map(k => q.outputs.indexWhere(_.name == k.column))
            val diff        = ResultCompare.diff(
              ar,
              er,
              if order.isEmpty then
                config
              else
                config.withOrderedBy[Seq[Any]](orderKey(order))
            )
            diff match
              case Some(m) =>
                Outcome.Differs(m)
              case None if er.isEmpty =>
                Outcome.Empty
              case None if er.forall(_.forall(_ == null)) =>
                Outcome.OnlyNulls
              case None =>
                Outcome.Compared
      case (Ran.NotExpressible(reason), _) =>
        Outcome.Unsupported(reason)

  /** True if the query was valid and failed on a value */
  private def isValueError(e: Throwable): Boolean =
    val m = messageOf(e)
    e match
      case w: WvletLangException =>
        w.statusCode == StatusCode.INVALID_ARGUMENT && engineValueErrors.exists(m.contains)
      case _: java.sql.SQLException =>
        duckdbValueErrors.exists(m.startsWith)
      case _ =>
        false

  private val engineValueErrors = List(
    "out of the range",
    "Could not convert",
    "Integer overflow",
    "long overflow"
  )

  private val duckdbValueErrors = List("Conversion Error", "Out of Range Error")

  private def isNotImplemented(e: Throwable): Boolean =
    e match
      case w: WvletLangException =>
        w.statusCode == StatusCode.NOT_IMPLEMENTED
      case _ =>
        e.isInstanceOf[UnsupportedCorrelation]

  /** Wvlet asks to rename a column or an alias with the name of a val or a model parameter */
  private val columnClash = "'(\\w+)' is also the name of a val or a model parameter".r

  /** Wvlet asks to rename a val that a function reads in a model with a parameter of its name */
  private val modelClash = "'(\\w+)', which is also the name of a parameter of the model".r

  /** The NOT_IMPLEMENTED messages that count as unsupported, with the reason */
  val unsupported: List[(Set[Route], String, String)] = List(
    (
      Set(Route.Flow),
      "Unsupported correlated subquery shape: Agg",
      "An aggregate over a correlated filter, written in flow. The SQL form runs"
    ),
    (
      Set(Route.Sql),
      "Unsupported correlated scalar subquery: its filter can read the outer row only",
      "A correlation other than an equality in a scalar subquery"
    )
  )

end DifferentialRunner
