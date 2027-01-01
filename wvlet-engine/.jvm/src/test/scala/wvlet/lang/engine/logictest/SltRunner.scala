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
package wvlet.lang.engine.logictest

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.fuzz.QuerySurvival
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.engine.generated.Ran
import wvlet.lang.engine.generated.Rows
import wvlet.uni.test.result.ResultCompare
import wvlet.uni.test.result.ResultCompareConfig

import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import scala.collection.mutable
import scala.util.matching.Regex

/** What running one query of a file gave. Only [[Compared]] is evidence */
enum SltOutcome(val label: String):
  case Compared                 extends SltOutcome("compared")
  case Empty                    extends SltOutcome("compared, empty")
  case OnlyNulls                extends SltOutcome("compared, only NULLs")
  case Rejected(reason: String) extends SltOutcome("rejected")
  case Crashed(message: String) extends SltOutcome("exception")
  case Skipped(reason: String)  extends SltOutcome("skipped")
  case TimedOut                 extends SltOutcome("timed out")

  /** An error that is a bug of the compiler or the engine, also for a query that must fail */
  case InternalError(message: String) extends SltOutcome("internal error")

  /** The file's values, in a column of another type class */
  case OtherClass(message: String) extends SltOutcome("same values, other class")

  /** A query that must fail. Any error for its author counts, so this is weak evidence */
  case BothFail extends SltOutcome("both fail")

  /** DuckDB rejects the query, as its file says, and the engine returns rows */
  case Accepted(message: String) extends SltOutcome("the engine accepts what must fail")

  /**
    * DuckDB returns the engine's rows, and the file has others. `rule` is the rule of the file's
    * database under which DuckDB returns the file's rows, too
    */
  case OnlyFileDiffers(message: String, rule: Option[String] = None)
      extends SltOutcome("only the file differs")

  case Differs(message: String) extends SltOutcome("rows differ")

  def detail: String =
    this match
      case Rejected(m) =>
        m
      case Crashed(m) =>
        m
      case InternalError(m) =>
        m
      case Skipped(m) =>
        m
      case OtherClass(m) =>
        m
      case OnlyFileDiffers(m, rule) =>
        rule.map(r => s"${r}: ").getOrElse("") + m
      case Differs(m) =>
        m
      case Accepted(m) =>
        m
      case _ =>
        ""

end SltOutcome

/** A query and its outcome */
case class SltResult(file: String, line: Int, sql: String, outcome: SltOutcome)

/** How a corpus writes values, and what its files mean on DuckDB */
trait SltDialect:
  def name: String

  /** How the names of the corpus's files end */
  def suffixes: Seq[String]

  /** The names that skipif and onlyif know this run by */
  def databases: Set[String]

  def format: SltFormat

  /** Whether the files are of the DuckDB that runs the statements */
  def fileIsDuckDBs: Boolean = false

  /** How long a query may take. The corpus's heavy queries must not depend on the machine */
  def timeoutMillis: Long = 10000

  /** The text of a canonical value ([[DifferentialRunner.canonical]]) */
  def render(value: Any): String

  /** The type classes a letter of the query's types stands for. Empty: any */
  def classes(letter: Char): Set[String]

  /** The text of a statement or query, for DuckDB and the engine */
  def rewrite(sql: String): String

  /** What the engine compiles for a query */
  def engineUnit(sql: String): CompilationUnit = CompilationUnit.fromSqlString(sql)

  /** Why a query isn't compared, whatever it returns */
  def skip(q: SltRecord.Query): Option[String]

  /** Whether the file's errors are those of the database under test */
  def skipErrors: Option[String]

  /** Rules of the file's database, and the DuckDB settings that follow and drop them */
  def rules: List[(String, String, String)]

  /**
    * A rule of the file's database for the type class of a column: the letter, and DuckDB's class
    */
  def typeRule(sql: String): Option[(String, (Char, Option[String]) => Boolean)]

  /**
    * Rules of the file's database for values that no DuckDB setting follows: their names, and the
    * query rewritten for DuckDB to follow them
    */
  def valueRules(sql: String): List[(String, String)] = Nil

  /** Whether the session that DuckDB needs has what a file requires */
  def provides(requirement: String): Boolean

end SltDialect

/**
  * Runs one sqllogictest file: DuckDB runs the statements, and the engine runs the queries over
  * Parquet files that DuckDB wrote of the tables. The expected rows are the file's. A seeded
  * `fault` changes the text that the engine gets, which the comparison must notice
  */
class SltRunner(
    dialect: SltDialect,
    timeoutMillis: Long = 10000,
    fault: String => String = identity
):
  import SltRecord.*

  /**
    * Run a file's records, and give each query's outcome to `report`. With `only`, the queries of
    * other lines are not run
    */
  def run(file: String, text: String, only: Option[Int] = None)(report: SltResult => Unit): Unit =
    val conn = DuckDB.connect()
    val dir  = Files.createTempDirectory(
      Files.createDirectories(Path.of("target/logic-tests/tables")),
      "slt"
    )
    try
      if dialect.fileIsDuckDBs then
        // Statements of others: they read and write this folder only
        DuckDB.execute(conn, "set autoinstall_known_extensions = false")
        DuckDB.execute(conn, s"set allowed_directories = ['${dir.toAbsolutePath}']")
        DuckDB.execute(conn, "set enable_external_access = false")
      Session(conn, dir.toAbsolutePath, file, only, report).run(
        SltParser.parse(text, dialect.format)
      )
    finally
      conn.close()
      Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))

  private class Session(
      conn: Connection,
      dir: Path,
      file: String,
      only: Option[Int],
      report: SltResult => Unit
  ):
    private val engine      = WvletEngine()
    private def newCompiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
    )

    private var compiler = newCompiler
    private var compiles = 0

    // Why the rest of the file can't be run
    private var stopped = Option.empty[String]

    // Why a relation can't be read, by lower-case name: the engine can't get what DuckDB has
    private val unreadable = mutable.Map.empty[String, String]

    // Why DuckDB may not have what the file says
    private val distrusted = mutable.Map.empty[String, String]

    private var inTransaction = false

    // A statement may have changed the tables since they were handed to the engine
    private var changed = true
    private var version = 0

    // DuckDB's answers to queries of its catalog, until a statement, a failure, or a query that
    // creates something
    private val listings = mutable.Map.empty[String, Seq[String]]

    private var valuewise = true

    // Settings under which a query means something else, with the reason
    private val settings = mutable.Map.empty[String, String]

    // Sections between `mode skip` and `mode unskip`
    private var skipping = 0

    // How to put back the time limit that the file set. It holds for the file's statements only:
    // the runner's own queries would fail depending on the machine
    private var limit = Option.empty[String]

    // Whether the file may have set another limit than that
    private var limitUnread = false

    // Tables handed to the engine since the last change
    private val handed = mutable.Set.empty[String]

    if dialect.fileIsDuckDBs then
      stopped = DuckDBDialect.excluded.get(file)

    def run(records: Seq[SltRecord]): Unit = records.foreach { r =>
      r match
        // DuckDB reads nothing but mode there
        case Control(_, "mode", "unskip") if dialect.fileIsDuckDBs && skipping > 0 =>
          skipping -= 1
        case Control(_, "mode", "skip") if dialect.fileIsDuckDBs =>
          skipping += 1
        case _ if skipping > 0 && stopped.isEmpty =>
          SltRunner
            .queries(List(r))
            .foreach((line, sql) => done(line, sql, SltOutcome.Skipped("mode skip")))
        case s: Statement if stopped.isDefined =>
          if failsAsQuery(s) then
            done(s.line, s.sql, SltOutcome.Skipped(stopped.get))
        case l: Loop if dialect.fileIsDuckDBs =>
          // DuckDB reads modes once, not per round
          val before = skipping
          l.values
            .foreach { v =>
              skipping = before
              run(l.body.map(substitute(_, l.variable, v)))
            }
        case l: Loop =>
          l.values.foreach(v => run(l.body.map(substitute(_, l.variable, v))))
        case q: Query if stopped.isDefined =>
          done(q.line, q.sql, SltOutcome.Skipped(stopped.get))
        case q: QueryError if stopped.isDefined =>
          done(q.line, q.sql, SltOutcome.Skipped(stopped.get))
        case u: Unknown if stopped.isDefined =>
          run(u.inside)
        case Control(_, "ignored", _) if dialect.fileIsDuckDBs =>
          ()
        case _ if stopped.isDefined =>
          ()
        case s: Statement =>
          if excluded(s.conditions) then
            if failsAsQuery(s) then
              done(s.line, s.sql, SltOutcome.Skipped(excludedBy(s.conditions).get))
          else if failsAsQuery(s) then
            if only.forall(_ == s.line) then
              done(s.line, s.sql, stoppable(mustFail(s.line, dialect.rewrite(replaced(s.sql)))))
          else if !DuckDBDialect.logs(s.sql) then
            stoppable {
              statement(s.copy(sql = replaced(s.sql)))
              SltOutcome.Compared
            }
          else
            // It would fill the output, and the files ask for its lines
            stopped = Some("after a statement that logs")
        case q: Query if dialect.fileIsDuckDBs =>
          if excluded(q.conditions) then
            done(q.line, q.sql, SltOutcome.Skipped(excludedBy(q.conditions).get))
          else
            val sql  = replaced(q.sql)
            val read = DuckDBDialect.isRead(sql)
            // The others may change what later queries read
            if !read && DuckDBDialect.logs(sql) then
              stopped = Some("after a statement that logs")
              done(q.line, q.sql, SltOutcome.Skipped(stopped.get))
            else if !read then
              stoppable {
                statement(Statement(q.line, StatementResult.Ok, sql))
                SltOutcome.Compared
              }
              done(
                q.line,
                q.sql,
                SltOutcome.Skipped(s"not a query: ${sql.trim.takeWhile(_.isLetter).toUpperCase}")
              )
            else if only.forall(_ == q.line) || Session.Volatile.findFirstIn(sql).isDefined then
              done(
                q.line,
                q.sql,
                stoppable(
                  ownQuery(
                    q.copy(expected =
                      q.expected match
                        case Expected.Lines(ls) =>
                          Expected.Lines(ls.map(replaced))
                        case h =>
                          h
                    ),
                    sql
                  )
                )
              )
            end if
        case q: Query =>
          if only.forall(_ == q.line) then
            val o =
              excludedBy(q.conditions).orElse(dialect.skip(q)) match
                case Some(reason) =>
                  SltOutcome.Skipped(reason)
                case None =>
                  stoppable(query(q))
            done(q.line, q.sql, o)
        case q: QueryError =>
          val reason = excludedBy(q.conditions)
            .orElse(dialect.skipErrors)
            .getOrElse("expects an error")
          done(q.line, q.sql, SltOutcome.Skipped(reason))
        case h: Halt =>
          if !excluded(h.conditions) then
            stopped = Some("after halt")
        case Require(_, what) =>
          if !dialect.provides(what) then
            stopped = Some(s"require ${what}")
        case Control(_, "resultmode", mode) if mode == "valuewise" || mode == "rowwise" =>
          valuewise = mode == "valuewise"
        case Control(_, name, value) =>
          stopped = Some(s"unknown control ${name} ${value}")
        case HashThreshold(_, _) =>
          // Only writers of files need it: a hash says how many values it is of
          ()
        case Unknown(_, text, inside) =>
          stopped = Some(s"unknown directive: ${text.takeWhile(_ != ' ')}")
          run(inside)
    }

    private def failsAsQuery(s: Statement): Boolean =
      dialect.fileIsDuckDBs && s.result == StatementResult.Error && DuckDBDialect.isRead(s.sql)

    private def stoppable(body: => SltOutcome): SltOutcome =
      try
        body
      catch
        case e: IllegalStateException =>
          // Its thread still uses the engine: later results couldn't be trusted
          stopped = Some("after a query that doesn't stop")
          SltOutcome.TimedOut
        case e: java.sql.SQLException =>
          // After the engine answered: what it answered may be wrong
          stopped = Some("after an error of DuckDB")
          SltOutcome.Differs(s"not known: ${DifferentialRunner.messageOf(e)}")

    private def replaced(sql: String): String = sql
      .replace("${TEST_DIR}", dir.toString)
      .replace("{TEST_DIR}", dir.toString)
      .replace("__TEST_DIR__", dir.toString)

    private def done(line: Int, sql: String, o: SltOutcome): Unit =
      if only.forall(_ == line) then
        report(SltResult(file, line, sql, o))

    private def excludedBy(conditions: Seq[(String, String)]): Option[String] = conditions
      .collectFirst {
        case ("skipif", db) if dialect.databases(db) =>
          s"skipif ${db}"
        case ("onlyif", db) if !dialect.databases(db) =>
          s"onlyif ${db}"
      }

    private def excluded(conditions: Seq[(String, String)]) = excludedBy(conditions).isDefined

    private def runStatement(sql: String): Ran =
      val st = conn.createStatement()
      try checked(
          sql,
          underLimit(sql) {
            DifferentialRunner.timed(math.max(timeoutMillis, 10000))(() => st.cancel()) {
              st.execute(sql)
              Ran.Ok(Rows(Nil, Nil))
            }
          }
        )
      finally st.close()

    /** Run a statement of the file, with the time limit that the file set */
    private def underLimit(sql: String)(body: => Ran): Ran =
      val asSet = limit.forall(setLimit)
      // If it doesn't end, the connection can't be used any more
      val ran = body
      if Session.Limit.findFirstIn(sql).isDefined && dialect.fileIsDuckDBs then
        limitUnread = true
      if asSet && limitUnread then
        // A transaction that failed answers nothing: DuckDB keeps the limit, and is asked later
        val read = unlessLimited(
          rowsOf("select value, scope from duckdb_settings() where name = 'max_execution_time'")
            .head
        )
        limitUnread = read.isEmpty
        limit = read
          .filter(_.head != "0")
          .map {
            case Seq(value, "LOCAL") =>
              s"set session max_execution_time = ${value}"
            case _ =>
              "reset session max_execution_time"
          }
      if limit.isDefined then
        setLimit("set session max_execution_time = 0")
      ran

    private def setLimit(sql: String): Boolean = unlessLimited(DuckDB.execute(conn, sql)).isDefined

    /** These take no time, but are still under the limit, which may be short */
    @scala.annotation.tailrec
    private def unlessLimited[A](body: => A, tries: Int = 10): Option[A] =
      val result =
        try
          Right(body)
        catch
          case e: java.sql.SQLException =>
            Left(e)
      result match
        case Right(a) =>
          Some(a)
        case Left(e) if tries > 1 && e.getMessage.contains("maximum execution time") =>
          unlessLimited(body, tries - 1)
        case _ =>
          None

    private def duckdb(sql: String): Ran = checked(
      sql,
      DifferentialRunner.duckdb(conn, sql, timeoutMillis)
    )

    /**
      * What didn't succeed may have ended a transaction, in which DuckDB lists nothing any more. A
      * query that keeps what a CSV reader rejects creates tables, and a pivot a type
      */
    private def checked(sql: String, ran: Ran): Ran =
      ran match
        case _: Ran.Ok if Session.Creates.findFirstIn(sql).isEmpty =>
          ()
        case _ =>
          listings.clear()
      ran

    private def statement(s: Statement): Unit =
      val sql = dialect.rewrite(s.sql)
      // The message of an expected error is the writer's database's
      val unchecked = s.result == StatementResult.Error && dialect.skipErrors.isDefined
      if unchecked then
        // The file's database may have run it later. An index changes no rows
        if Session.CreateIndex.findFirstIn(sql).isEmpty then
          distrust(sql, "a statement with an error of the file's database")
      else
        val before =
          try
            relations()
          catch
            case e: java.sql.SQLException =>
              Set.empty[String]
        // A statement that fails in a transaction, or ends one, is still of it
        if Session.Begin.findFirstIn(sql).isDefined then
          inTransaction = true
        if Session.Insert.findFirstIn(sql).isEmpty then
          listings.clear()
        val failed =
          runStatement(sql) match
            case Ran.Failed(m, _) =>
              Some(m)
            case Ran.TimedOut =>
              Some("timed out")
            case _ =>
              None
        changed = true
        if dialect.fileIsDuckDBs && failed.isEmpty then
          DuckDBDialect
            .settings(sql)
            .foreach { (name, reset) =>
              if reset then
                settings -= name
              else
                settings(name) =
                  s"after ${
                      if name == "use" then
                        "USE"
                      else
                        s"setting ${name}"
                    }"
            }
        val unexpected =
          (s.result, failed) match
            case (StatementResult.Ok, Some(_)) =>
              Some("a statement that DuckDB rejects")
            case (StatementResult.Error, None) =>
              Some("a statement that DuckDB accepts")
            case _ =>
              None
        // What the tables hold isn't what the file says. Nor is what is written from such a table
        unexpected
          .orElse((Session.words(sql) & distrusted.keySet).toSeq.sorted.headOption.map(distrusted))
          .foreach(reason => distrust(sql, reason, before))
        if Session.End.findFirstIn(sql).isDefined then
          inTransaction = false
      end if

    end statement

    /**
      * The queries that name a relation of this statement, or a view, which may read one, are
      * skipped from here on. Without such a relation, or in a transaction, anything may have
      * changed
      */
    private def distrust(sql: String, reason: String, before: Set[String] = Set.empty): Unit =
      try
        // DuckDB lists nothing in a transaction that failed
        val named =
          if inTransaction then
            Set.empty
          else
            (Session.words(sql) & (before ++ relations())) ++ Session.targets(sql)
        if named.isEmpty then
          stopped = Some(s"${reason}, which may have changed anything")
        else
          (named ++ views()).foreach(r => distrusted.getOrElseUpdate(r, reason))
      catch
        case e: java.sql.SQLException =>
          stopped = Some(s"${reason}, and DuckDB doesn't list its tables")

    /** What DuckDB lists, asked once until it may list something else */
    private def listed(sql: String): Seq[String] = listings.getOrElseUpdate(sql, names(sql))

    private def views(): Set[String] =
      listed("select view_name from duckdb_views() where not internal").map(_.toLowerCase).toSet

    private def relations(): Set[String] =
      listed("select table_name from duckdb_tables() where not internal")
        .map(_.toLowerCase)
        .toSet ++ views()

    /** Hand DuckDB's tables that a query may name to the engine */
    private def refresh(words: Set[String]): Unit =
      if changed then
        version += 1
        engine.catalog.tableNames.foreach(engine.catalog.drop)
        unreadable.clear()
        handed.clear()
        // The engine would read the main schema's table of the same name
        listed(
          "select table_name from duckdb_tables() where not internal and not (schema_name = " +
            "'main' and database_name in (current_database(), 'temp'))"
        ).foreach(t => unreadable(t.toLowerCase) = "a table outside the main schema")
        // The engine has no views. Giving it the rows of one would hide the view's body
        views().foreach(v => unreadable(v) = "reads a view")
        if dialect.fileIsDuckDBs then
          listed("select function_name from duckdb_functions() where not internal").foreach(f =>
            unreadable(f.toLowerCase) = "calls a macro"
          )
          listed("select type_name from duckdb_types() where not internal").foreach(t =>
            unreadable(t.toLowerCase) = "names a type of the file"
          )
          // Parquet doesn't keep it, and text would compare otherwise
          listed("select table_name from duckdb_tables() where sql ilike '% collate %'").foreach(
            t => unreadable(t.toLowerCase) = "a table with a collation"
          )
        changed = false
      listed(
        "select table_name from duckdb_tables() where not internal and schema_name = 'main' " +
          "and database_name in (current_database(), 'temp')"
      ).filter(t => words(t.toLowerCase) && !handed(t))
        .foreach { t =>
          // The size names the file: added one by one, so that no two tables share a file
          handed += t
          val quoted = s"\"${t.replace("\"", "\"\"")}\""
          val path   = dir.resolve(s"v${version}_${handed.size}.parquet")
          try
            DuckDB.execute(conn, s"copy ${quoted} to '${path}' (format parquet)")
            // Parquet has no form for some types, and the writer changes them
            val columns = describe(s"from ${quoted}")
            if columns != describe(s"from read_parquet('${path}')") then
              unreadable.getOrElseUpdate(t.toLowerCase, "a table with types that Parquet lacks")
            else if finerThanMillis(quoted, columns) then
              unreadable.getOrElseUpdate(
                t.toLowerCase,
                "intervals finer than Parquet's milliseconds"
              )
            else
              engine.catalog.registerParquet(t, path.toString)
          catch
            case e: java.sql.SQLException =>
              listings.clear()
              unreadable.getOrElseUpdate(t.toLowerCase, "a table that can't be exported")
        }

    end refresh

    private def rowsOf(sql: String): Seq[Seq[String]] =
      val st = conn.createStatement()
      try
        val rs  = st.executeQuery(sql)
        val n   = rs.getMetaData.getColumnCount
        val out = mutable.ArrayBuffer.empty[Seq[String]]
        while rs.next() do
          out += (1 to n).map(rs.getString)
        out.toSeq
      finally
        st.close()

    private def names(sql: String): Seq[String]       = rowsOf(sql).map(_.head)
    private def describe(from: String): Seq[Seq[Any]] = rowsOf(s"describe ${from}").map(_.take(2))

    private def finerThanMillis(table: String, columns: Seq[Seq[Any]]): Boolean =
      val parts = columns.collect { case Seq(name, "INTERVAL") =>
        val c = s"\"${name.toString.replace("\"", "\"\"")}\""
        s"date_part('microseconds', ${c}) % 1000 <> 0"
      }
      parts.nonEmpty &&
      rowsOf(s"select count(*) from ${table} where ${parts.mkString(" or ")}").head.head != "0"

    private def runEngine(sql: String): Ran =
      DifferentialRunner.timed(timeoutMillis)(() => ()) {
        // A compiler keeps every unit it compiled
        if compiles % 2000 == 1999 then
          compiler = newCompiler
        compiles += 1
        val unit = dialect.engineUnit(sql)
        val r    = compiler.compileSingleUnit(unit)
        r.failureReport.headOption.foreach((_, e) => throw e)
        given Context = r.context
        val rel       = GenSQL.expand(
          EngineTPCHBench.queryOf(unit).getOrElse(throw IllegalStateException("No query")),
          r.context
        )
        val result = engine.execute(rel)
        val rows   = DifferentialRunner.engineRows(result)
        Ran.Ok(
          if dialect.fileIsDuckDBs then
            DuckDBDialect.withEngineValues(rows, result.rows.map(_.toSeq).toSeq)
          else
            rows
        )
      }

    /** Hand the tables to the engine, or say why it can't read what the query does */
    private def unreadableFor(sql: String): Option[String] =
      try
        val words = Session.words(sql)
        refresh(words)
        words.toSeq.sorted.flatMap(w => distrusted.get(w).orElse(unreadable.get(w))).headOption
      catch
        case e: java.sql.SQLException =>
          stopped = Some("DuckDB doesn't list its tables")
          stopped

    private def notComparable(sql: String): Option[String] = settings
      .values
      .toSeq
      .sorted
      .headOption
      .orElse(
        Session
          .Volatile
          .findFirstMatchIn(DuckDBDialect.bare(sql))
          .map(v =>
            s"calls ${Option(v.group(1)).getOrElse(v.group(2)).toLowerCase}, which isn't repeatable"
          )
      )
      .orElse(unreadableFor(sql))

    /** A query that DuckDB's file says is rejected, and that DuckDB rejects */
    private def mustFail(line: Int, sql: String): SltOutcome =
      val place = s"${file}:${line}"
      DuckDBDialect.unstableReason(place, sql) match
        case Some(reason) =>
          if DuckDBDialect.endsFile(place) then
            stopped = Some("after a query that expects DuckDB's time limit")
          SltOutcome.Skipped(reason)
        case None =>
          mustFail(sql)

    private def mustFail(sql: String): SltOutcome =
      val reason = notComparable(sql)
      underLimit(sql)(duckdb(sql)) match
        case _ if reason.isDefined =>
          SltOutcome.Skipped(reason.get)
        case Ran.Failed(m, _) if m.startsWith("Out of Memory") =>
          SltOutcome.Skipped("DuckDB runs out of memory")
        // debug_verify_progress fails a query whose operators don't report progress
        case Ran.Failed(m, _) if m.contains("Progress verification failed") =>
          SltOutcome.Skipped("DuckDB's progress check fails it, which isn't about the query")
        case Ran.Failed(m, _) =>
          runEngine(fault(sql)) match
            case Ran.Ok(rows) =>
              SltOutcome.Accepted(
                s"${SltRunner.normalized(m)}; the engine has ${shownWhole(sql, rows)}"
              )
            case Ran.TimedOut =>
              SltOutcome.TimedOut
            case f: Ran.Failed if QuerySurvival.isCrash(f.error) =>
              SltRunner.failure(f)
            case _ =>
              SltOutcome.BothFail
        case Ran.Ok(_) =>
          SltOutcome.Skipped("DuckDB accepts what its file says fails")
        case _ =>
          SltOutcome.Skipped("DuckDB times out")

    /**
      * A query of a file of the DuckDB that runs here. The file's values have no types, so DuckDB's
      * rows are first compared with the file as its own runner does, and then with the engine's. A
      * table keeps the rows: the query runs once, and gives both the values and their text
      */
    private def ownQuery(q: Query, sql: String): SltOutcome =
      val reason = dialect
        .skip(q)
        .orElse(DuckDBDialect.unstableReason(s"${file}:${q.line}", sql))
        .orElse(notComparable(sql))
      val table = "temp.main.__slt_rows"
      val kept  = runStatement(s"create or replace temp table ${table} as\n${sql}")
      try
        kept match
          case _ if reason.isDefined =>
            SltOutcome.Skipped(reason.get)
          case Ran.Failed(m, _) =>
            SltOutcome.Skipped(s"DuckDB rejects what its file runs: ${SltRunner.normalized(m)}")
          case Ran.Ok(_) =>
            val types = rowsOf(s"describe ${table}").map(_(1))
            val text  = rowsOf(s"select cast(columns(*) as varchar) from ${table}")
            duckdb(s"from ${table}") match
              case Ran.Ok(duckdb) =>
                ownOutcome(
                  q,
                  sql,
                  types,
                  DuckDBDialect.typed(duckdb, types, text),
                  DuckDBDialect.compare(q, types, text)
                )
              case other =>
                SltOutcome.Skipped(s"DuckDB's rows can't be read: ${other.toString.take(60)}")
          case _ =>
            SltOutcome.Skipped("DuckDB times out")
      finally
        try
          DuckDB.execute(conn, s"drop table if exists ${table}")
        catch
          case e: java.sql.SQLException =>
            stopped = Some("in a transaction that failed")

    end ownQuery

    private def ownOutcome(
        q: Query,
        sql: String,
        types: Seq[String],
        duckdb: Rows,
        notTheFiles: Option[String]
    ): SltOutcome =
      runEngine(fault(sql)) match
        case Ran.TimedOut =>
          SltOutcome.TimedOut
        case f: Ran.Failed =>
          SltRunner.failure(f)
        case Ran.NotExpressible(m) =>
          SltOutcome.Crashed(m)
        case Ran.Ok(result) =>
          val rows = DuckDBDialect.widened(result)
          val same = sameRows(q, duckdb, rows)
          notTheFiles match
            case Some(m) if same =>
              classUnlikeDuckDB(duckdb, rows) match
                case Some(d) =>
                  SltOutcome.OtherClass(s"${m}. Unlike DuckDB: ${d}")
                case None =>
                  SltOutcome.OnlyFileDiffers(m)
            case Some(m) =>
              SltOutcome.Differs(
                s"${m}; DuckDB has ${shownWhole(sql, duckdb)}, the engine ${shownWhole(sql, rows)}"
              )
            case _
                if !same && types.exists(DuckDBDialect.unreadableInside) &&
                  classUnlikeDuckDB(duckdb, rows).isEmpty &&
                  sameRows(q, masked(duckdb, types), masked(rows, types)) =>
              // The other columns and the number of rows are right
              SltOutcome.Skipped("values in lists or structs that JDBC gives no text for")
            case None if !same =>
              val order =
                if sameRows(q.copy(sql = ""), duckdb, rows) then
                  "in another order: "
                else
                  ""
              SltOutcome.Differs(
                s"${order}expected ${shownWhole(sql, duckdb)}, but got ${shownWhole(sql, rows)}"
              )
            case None =>
              classUnlikeDuckDB(duckdb, rows) match
                case Some(d) =>
                  SltOutcome.OtherClass(d)
                case None if rows.rows.isEmpty =>
                  SltOutcome.Empty
                case None if rows.rows.forall(_.forall(_ == null)) =>
                  SltOutcome.OnlyNulls
                case None =>
                  SltOutcome.Compared
          end match

    private def query(q: Query): SltOutcome =
      val sql = dialect.rewrite(q.sql)
      unreadableFor(sql) match
        case Some(r) =>
          SltOutcome.Skipped(r)
        case None =>
          runEngine(fault(sql)) match
            case Ran.TimedOut =>
              SltOutcome.TimedOut
            case f: Ran.Failed =>
              SltRunner.failure(f)
            case Ran.Ok(rows) =>
              compare(q, rows) match
                case None =>
                  classDiffers(q, rows) match
                    case Some(m) =>
                      classOpinion(q, sql, rows, m)
                    case None if rows.rows.isEmpty =>
                      SltOutcome.Empty
                    case None if rows.rows.forall(_.forall(_ == null)) =>
                      SltOutcome.OnlyNulls
                    case None =>
                      SltOutcome.Compared
                case Some(m) =>
                  secondOpinion(q, sql, rows, m)
            case Ran.NotExpressible(m) =>
              SltOutcome.Crashed(m)

    end query

    /** A column whose class isn't DuckDB's. An untyped column without values is of any class */
    private def classUnlikeDuckDB(duckdb: Rows, rows: Rows): Option[String] =
      if duckdb.types.size != rows.types.size then
        DifferentialRunner.typesDiffer(duckdb, rows)
      else
        // Every column that differs: an accepted difference must match all of them
        val differing =
          for
            (t, i) <- rows.types.zipWithIndex
            if t.isDefined || rows.rows.exists(_(i) != null)
            // An untyped list, of a table's column, has elements of unknown class
            if !(dialect.fileIsDuckDBs && t.isEmpty && DuckDBDialect.isNested(duckdb.types(i)))
            if DifferentialRunner
              .typesDiffer(Rows(Seq(duckdb.types(i)), Nil), Rows(Seq(t), Nil))
              .isDefined
          yield s"${duckdb.types(i).getOrElse("untyped")} is ${t.getOrElse("untyped")}"
        Option.when(differing.nonEmpty)(differing.distinct.mkString(", "))

    /** The values are the file's, but a column's type class isn't */
    private def classOpinion(q: Query, sql: String, rows: Rows, m: String): SltOutcome =
      duckdb(sql) match
        case Ran.Ok(duckdb) =>
          classUnlikeDuckDB(duckdb, rows) match
            case _ if !sameRows(q, duckdb, rows) =>
              SltOutcome.Differs(s"${m}; DuckDB has other rows: ${show(duckdb)}")
            case Some(d) =>
              SltOutcome.OtherClass(s"${m}. Unlike DuckDB: ${d}")
            case None if classDiffers(q, duckdb).isDefined =>
              SltOutcome.OnlyFileDiffers(s"class: ${m}", ruleOf(q, sql))
            case None =>
              // DuckDB's class is the file's, e.g. a hugeint, and the engine has another for it
              SltOutcome.OtherClass(s"${m}. DuckDB's class is the file's")
        case other =>
          SltOutcome.OtherClass(s"${m}. DuckDB: ${other}")

    /**
      * The engine's rows aren't the file's. Only if DuckDB's aren't either, and are the engine's,
      * it is the file that differs
      */
    private def secondOpinion(q: Query, sql: String, rows: Rows, m: String): SltOutcome =
      duckdb(sql) match
        case Ran.Ok(duckdb) if compare(q, duckdb).isEmpty =>
          SltOutcome.Differs(s"${m}; DuckDB agrees with the file")
        case Ran.Ok(duckdb) if !sameRows(q, duckdb, rows) =>
          SltOutcome.Differs(s"${m}; DuckDB has other rows: ${show(duckdb)}")
        case Ran.Ok(duckdb) =>
          classUnlikeDuckDB(duckdb, rows) match
            case Some(d) =>
              SltOutcome.OtherClass(s"${m}. Unlike DuckDB: ${d}")
            case None =>
              SltOutcome.OnlyFileDiffers(m, ruleOf(q, sql))
        case Ran.Failed(e, _) =>
          SltOutcome.Differs(s"${m}; DuckDB fails: ${e}")
        case other =>
          SltOutcome.Differs(s"${m}; DuckDB: ${other}")

    /**
      * The values are the same, whatever their classes: [[classUnlikeDuckDB]] compares these.
      * Columns of one class compare by class and value, the others by their text
      */
    private def sameRows(q: Query, duckdb: Rows, rows: Rows): Boolean =
      val config = ResultCompareConfig().withAbsTolerance(0.0).withRelTolerance(1e-9)
      val asText = duckdb.types.zipAll(rows.types, None, None).map(_ != _)
      def values(r: Rows): Seq[Seq[Any]] = r
        .rows
        .map(
          _.zip(asText)
            .map {
              case (v, true) if v != null =>
                dialect.render(v)
              case (v, _) =>
                v
            }
        )
      val (a, d) = (values(rows), values(duckdb))
      if rows.types.size != duckdb.types.size then
        false
      else if if dialect.fileIsDuckDBs then
          DuckDBDialect.ordered(q.sql)
        else
          q.sort == SortMode.NoSort && Session.OrderBy.findFirstIn(q.sql).isDefined
      then
        a.size == d.size && a.zip(d).forall((x, y) => ResultCompare.same(Seq(x), Seq(y), config))
      else
        ResultCompare.same(a, d, config)

    /**
      * The rules of the file's database under which DuckDB returns the file's rows and types, as
      * few as possible
      */
    private def ruleOf(q: Query, sql: String): Option[String] =
      val types   = dialect.typeRule(q.sql).toList
      val choices = Nil :: dialect.rules.map(List(_))
      val values  = dialect.valueRules(sql)
      val tried   =
        for
          value    <- (None :: values.map(Some(_))).iterator
          typed    <- List(Nil, types).distinct
          settings <- choices
          if typed.nonEmpty || settings.nonEmpty || value.nonEmpty
        yield
          settings.foreach((_, on, _) => DuckDB.execute(conn, on))
          val explains =
            try
              duckdb(value.map(_._2).getOrElse(sql)) match
                case Ran.Ok(rows) =>
                  compare(q, rows).isEmpty &&
                  classDiffers(q, rows, (l, c) => typed.exists(_._2(l, c))).isEmpty
                case _ =>
                  false
            finally settings.foreach((_, _, off) => DuckDB.execute(conn, off))
          Option.when(explains)(
            (settings.map(_._1) ++ value.map(_._1) ++ typed.map(_._1)).distinct.mkString(", ")
          )
      tried.flatten.nextOption()

    /** Columns whose values JDBC gives no text for, left out */
    private def masked(r: Rows, types: Seq[String]): Rows = r.copy(rows =
      r.rows
        .map(
          _.zipWithIndex
            .map {
              case (("nested", _), i) if types.lift(i).exists(DuckDBDialect.unreadableInside) =>
                "a list or struct"
              case (v, _) =>
                v
            }
        )
    )

    /** The first rows, and a hash of all: the result is another one if any row is */
    private def shownWhole(q: String, r: Rows): String =
      val all = r
        .rows
        .map(
          _.map {
              case d: Double if !d.isNaN && !d.isInfinite =>
                // The last digits are of the machine
                java.math.BigDecimal(d).round(java.math.MathContext(9)).stripTrailingZeros.toString
              case null =>
                "NULL"
              case v =>
                s"${v}"
            }
            .mkString("\t")
        )
      val sorted =
        if DuckDBDialect.ordered(q) then
          all
        else
          all.sorted
      s"${show(r)} (${r.rows.size} rows, ${SltRunner
          .md5(r.types.map(_.toString) ++ sorted)
          .take(8)})"

    private def show(r: Rows): String = r.rows.take(3).map(_.map(dialect.render)).mkString(" ")

    /**
      * A column of another type class than its letter. An untyped column passes only if it holds no
      * value: a NULL literal has no type
      */
    private def classDiffers(
        q: Query,
        rows: Rows,
        excused: (Char, Option[String]) => Boolean = (_, _) => false
    ): Option[String] = q
      .types
      .zip(rows.types)
      .zipWithIndex
      .collectFirst {
        case ((letter, c), i)
            if dialect.classes(letter).nonEmpty && !c.exists(dialect.classes(letter).contains) &&
              (c.isDefined || rows.rows.exists(_(i) != null)) && !excused(letter, c) =>
          s"${letter}, but got ${c.getOrElse("untyped")}"
      }

    /** What differs from the file's rows, or None */
    private def compare(q: Query, r: Rows): Option[String] =
      val width = q.types.length
      if r.types.size != width then
        Some(s"${width} columns expected, but got ${r.types.size}")
      else
        val actual  = r.rows.map(_.map(dialect.render))
        val ordered =
          q.sort match
            case SortMode.NoSort =>
              actual
            case SortMode.RowSort =>
              actual.sorted(using SltRunner.rowOrder)
            case SortMode.ValueSort =>
              actual.flatten.sorted.map(Seq(_))
        val values = ordered.flatten
        q.expected match
          case Expected.Hash(n, _) if n != values.size =>
            Some(s"${n} values expected, but got ${values.size}")
          case Expected.Hash(_, md5) =>
            Option.when(SltRunner.md5(values) != md5)("the hash of the values differs")
          case Expected.Lines(lines) =>
            val expected =
              if valuewise then
                lines.map(_.trim)
              else
                lines.flatMap(_.trim.split("\\s+"))
            val numeric =
              (i: Int) => q.sort != SortMode.ValueSort && r.types(i % width).contains("double")
            def same(e: Seq[String], a: Seq[String]) = e
              .indices
              .forall(i => e(i) == a(i) || (numeric(i) && Session.close(e(i), a(i))))
            if expected.size != values.size then
              Some(s"${expected.size} values expected, but got ${values.size}: ${shorten(values)}")
            else if same(expected, values) then
              None
            else if q.sort == SortMode.NoSort && Session.OrderBy.findFirstIn(q.sql).isEmpty &&
              same(
                expected.grouped(width).toSeq.sorted(using SltRunner.rowOrder).flatten,
                actual.sorted(using SltRunner.rowOrder).flatten
              )
            then
              // No order was asked for
              None
            else
              Some(s"expected ${shorten(expected)}, but got ${shorten(values)}")
        end match
      end if

    end compare

    private def shorten(values: Seq[String]) = values.take(20).mkString("[", " ", "]").take(300)

  end Session

  private object Session:
    // DuckDB's files run these, also when the query isn't compared. current_* are keywords, too
    val Volatile: Regex = (
      "(?i)\\b(?:(nextval|currval|random|setseed|uuid|gen_random_uuid|uuidv\\d|now|today)\\s*\\(" +
        "|(current_(?:date|time|timestamp)|localtime|localtimestamp)\\b)"
    ).r

    // One statement that adds rows, and so no table or view
    val Insert: Regex = "(?i)^\\s*insert\\s+into\\b[^;]*;?\\s*$".r

    val OrderBy: Regex = "(?i)\\border\\s+by\\b".r
    private val Word   = "[\\p{L}_][\\p{L}\\p{N}_$]*".r
    private val Quoted = "\"((?:[^\"]++|\"\")+)\"".r

    /** The identifiers of a text, in lower case: more than the relations it names */
    def words(sql: String): Set[String] =
      (Word.findAllIn(sql) ++ Quoted.findAllMatchIn(sql).map(_.group(1).replace("\"\"", "\"")))
        .map(_.toLowerCase)
        .toSet

    val Begin: Regex       = "(?i)^\\s*(begin|start\\s+transaction)\\b".r
    val End: Regex         = "(?i)^\\s*(commit|rollback|abort|end)\\b".r
    val CreateIndex: Regex = "(?i)^\\s*create\\s+(unique\\s+)?index\\b".r

    // Queries that create tables (options of read_csv) or types (a pivot's enum)
    val Creates: Regex = "(?i)(store_rejects|rejects_(table|scan)|pivot)".r

    val Limit: Regex = "(?i)max_execution_time".r

    private val Target = (
      "(?i)\\b(?:table|view|into|update|from)\\s+(?:if\\s+(?:not\\s+)?exists\\s+)?" +
        "(\"[^\"]+\"|[\\p{L}_][\\p{L}\\p{N}_$]*)"
    ).r

    /** The relations a statement names by the word before them, which may not exist */
    def targets(sql: String): Set[String] =
      Target.findAllMatchIn(sql).map(_.group(1).replace("\"", "").toLowerCase).toSet

    def close(a: String, b: String): Boolean =
      (a.toDoubleOption, b.toDoubleOption) match
        case (Some(x), Some(y)) if java.lang.Double.isFinite(x) && java.lang.Double.isFinite(y) =>
          math.abs(x - y) <= 1e-9 * math.max(math.abs(x), math.abs(y))
        case _ =>
          false

  end Session

end SltRunner

object SltRunner:
  /** Messages that differ only in names and numbers count together */
  private[logictest] def normalized(m: String): String = m
    .replaceAll("'[^']*'|\"[^\"]*\"|`[^`]*`", "#")
    .replaceAll("-?[0-9]+", "N")
    .take(80)

  /** The outcome of a query that the engine fails */
  private[logictest] def failure(f: Ran.Failed): SltOutcome =
    f.error match
      case e if QuerySurvival.isCrash(e) =>
        SltOutcome.InternalError(s"${e.getClass.getSimpleName}: ${f.message}".take(300))
      case _: WvletLangException =>
        SltOutcome.Rejected(normalized(f.message))
      case e =>
        SltOutcome.Crashed(normalized(s"${e.getClass.getSimpleName}: ${f.message}"))

  /** Lines and texts of the queries of records that aren't run */
  def queries(records: Seq[SltRecord]): Seq[(Int, String)] = records.flatMap {
    case q: SltRecord.Query =>
      Seq(q.line -> q.sql)
    case q: SltRecord.QueryError =>
      Seq(q.line -> q.sql)
    case s: SltRecord.Statement
        if s.result == StatementResult.Error && DuckDBDialect.isRead(s.sql) =>
      Seq(s.line -> s.sql)
    case l: SltRecord.Loop =>
      queries(l.body)
    case u: SltRecord.Unknown =>
      queries(u.inside)
    case _ =>
      Nil
  }

  val rowOrder: Ordering[Seq[String]] = scala.math.Ordering.Implicits.seqOrdering[Seq, String]

  def md5(values: Seq[String]): String =
    val d = java.security.MessageDigest.getInstance("MD5")
    values.foreach { v =>
      d.update(v.getBytes("UTF-8"))
      d.update('\n'.toByte)
    }
    d.digest().map(b => f"${b & 0xff}%02x").mkString

end SltRunner

object SltDialect:
  /** The compiler's warnings about each query would drown the report */
  def silence(): Unit =
    import wvlet.uni.log.*
    List("wvlet.lang.compiler", "wvlet.lang.runner").foreach(Logger(_).setLogLevel(LogLevel.ERROR))

  def of(name: String): SltDialect = List(SqliteDialect, SqliteFlowDialect, DuckDBDialect)
    .find(_.name == name)
    .getOrElse(throw IllegalArgumentException(s"Unknown dialect: ${name}"))

/** The sqllogictest files of SQLite as DataFusion keeps them */
object SqliteDialect extends SqliteFiles("sqlite")

/**
  * The same files, with each query converted to Wvlet first. The rows are still the file's, so they
  * check the converter and the parser and typer of flow queries. DuckDB, the second opinion, gets
  * the file's SQL
  */
object SqliteFlowDialect extends SqliteFiles("sqlite-flow"):
  override def engineUnit(sql: String): CompilationUnit = CompilationUnit.fromWvletString(
    toFlow(sql)
  )

  def toFlow(sql: String): String = WvletGenerator(fromSQL = true).print(
    ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql))
  )

object SqliteFiles:
  private val NullIfCall = "(?i)\\bNULLIF\\s*\\(".r

  // An integer literal next to an arithmetic operator, so ORDER BY 1 stays a position
  val ArithmeticInt =
    "(?<=[-+*/]\\s{0,8})(?<![\\w.])\\d+(?![\\w.])|(?<![\\w.])\\d+(?![\\w.])(?=\\s*[-+*/])".r

  /** Integer literals of arithmetic outside quotes, as BIGINT */
  def bigintLiterals(sql: String): String = sql
    .split("'", -1)
    .zipWithIndex
    .map((part, i) =>
      if i % 2 == 1 then
        part
      else
        ArithmeticInt.replaceAllIn(part, m => s"CAST(${m.matched} AS BIGINT)")
    )
    .mkString("'")

  /** `NULLIF(a, b)` rewritten as `NULLIF(a + COALESCE(0 * b, 0), b)`, inner calls first */
  def commonTypeNullIf(sql: String): String =
    NullIfCall.findFirstMatchIn(sql) match
      case None =>
        sql
      case Some(m) =>
        val open = m.end - 1
        argsOf(sql, open) match
          case Some((List(a, b), close)) =>
            val (x, y) = (commonTypeNullIf(a), commonTypeNullIf(b))
            sql.substring(0, m.start) + s"NULLIF((${x}) + COALESCE(0 * (${y}), 0), ${y})" +
              commonTypeNullIf(sql.substring(close + 1))
          case _ =>
            sql.substring(0, m.end) + commonTypeNullIf(sql.substring(m.end))

  // The top-level arguments of the call whose parenthesis is at `open`, and its closing one
  private def argsOf(sql: String, open: Int): Option[(List[String], Int)] =
    val args  = List.newBuilder[String]
    var depth = 0
    var start = open + 1
    var i     = open
    var quote = false
    while i < sql.length do
      val c = sql.charAt(i)
      if quote then
        if c == '\'' then
          quote = false
      else
        c match
          case '\'' =>
            quote = true
          case '(' =>
            depth += 1
          case ')' =>
            depth -= 1
            if depth == 0 then
              args += sql.substring(start, i)
              return Some((args.result(), i))
          case ',' if depth == 1 =>
            args += sql.substring(start, i)
            start = i + 1
          case _ =>
      i += 1
    None

end SqliteFiles

sealed abstract class SqliteFiles(val name: String) extends SltDialect:
  def suffixes: Seq[String] = Seq(".slt")
  def format: SltFormat     = SltFormat.Sqlite

  // FLOAT has 8 bytes in SQLite, and 4 in DuckDB
  private val Float = "(?i)\\bFLOAT\\b".r

  def databases: Set[String]       = Set.empty
  def rewrite(sql: String): String =
    if sql.trim.take(12).toLowerCase == "create table" then
      Float.replaceAllIn(sql, "DOUBLE")
    else
      sql

  def skip(q: SltRecord.Query): Option[String] = None
  def skipErrors: Option[String]               = Some("expects an error of DataFusion")
  def provides(requirement: String): Boolean   = false

  private val NullIf = "(?i)\\bNULLIF\\b".r

  // NULLIF(a, b) is CASE WHEN a = b THEN NULL ELSE a END, so it has a's type
  def typeRule(sql: String): Option[(String, (Char, Option[String]) => Boolean)] =
    Option.when(NullIf.findFirstIn(sql).isDefined)(
      (
        "NULLIF has the common type of its arguments",
        (l, c) => l == 'R' && c.exists(Set("integer", "hugeint"))
      )
    )

  def rules: List[(String, String, String)] = List(
    (
      "integers divide as integers, and by zero give NULL",
      "set integer_division = true; set error_on_division_by_zero = false",
      "set integer_division = false; set error_on_division_by_zero = true"
    )
  )

  // NULLIF(a, b) as a + COALESCE(0 * b, 0): a's value, of the common type of a and b. SQLite's
  // integers have 64 bits, where DuckDB's integer literals overflow past 32
  override def valueRules(sql: String): List[(String, String)] =
    val nullIf =
      Option.when(NullIf.findFirstIn(sql).isDefined)(
        ("NULLIF has the common type of its arguments", SqliteFiles.commonTypeNullIf)
      )
    val wide =
      Option.when(SqliteFiles.ArithmeticInt.findFirstIn(sql).isDefined)(
        ("integers have 64 bits", SqliteFiles.bigintLiterals)
      )
    List(nullIf.toList, wide.toList, nullIf.toList ++ wide.toList)
      .filter(_.nonEmpty)
      .distinct
      .map(rs => (rs.map(_._1).mkString(", "), rs.foldLeft(sql)((q, r) => r._2(q))))
      .filter(_._2 != sql)

  def classes(letter: Char): Set[String] =
    letter match
      case 'I' =>
        Set("integer", "hugeint")
      case 'R' =>
        Set("double", "decimal")
      case 'T' =>
        Set("string")
      case 'B' =>
        Set("boolean")
      case _ =>
        Set.empty

  def render(value: Any): String =
    value match
      case null =>
        "NULL"
      case d: Double if d.isNaN || d.isInfinite =>
        d.toString
      case d: Double =>
        // DataFusion keeps 12 decimals
        plain(java.math.BigDecimal(d.toString).setScale(12, java.math.RoundingMode.HALF_EVEN))
      case ("exact", text: String, _) =>
        text
      case ("string", "") =>
        "(empty)"
      case ("string", s: String) =>
        s
      case (_, s: String) =>
        s
      case s: String =>
        s.stripPrefix("boolean ")
      case other =>
        other.toString

  private def plain(d: java.math.BigDecimal): String =
    if d.signum == 0 then
      "0"
    else
      d.stripTrailingZeros.toPlainString

end SqliteFiles
