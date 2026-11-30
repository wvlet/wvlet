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
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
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

  /** The file's values, in a column of another type class */
  case OtherClass(message: String) extends SltOutcome("same values, other class")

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
      case Skipped(m) =>
        m
      case OtherClass(m) =>
        m
      case OnlyFileDiffers(m, rule) =>
        rule.map(r => s"${r}: ").getOrElse("") + m
      case Differs(m) =>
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

  /** The text of a canonical value ([[DifferentialRunner.canonical]]) */
  def render(value: Any): String

  /** The type classes a letter of the query's types stands for. Empty: any */
  def classes(letter: Char): Set[String]

  /** The text of a statement or query, for DuckDB and the engine */
  def rewrite(sql: String): String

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
      Session(conn, dir.toAbsolutePath, file, only, report).run(SltParser.parse(text))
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

    private var valuewise = true

    def run(records: Seq[SltRecord]): Unit = records.foreach { r =>
      r match
        case l: Loop =>
          l.values.foreach(v => run(l.body.map(substitute(_, l.variable, v))))
        case q: Query if stopped.isDefined =>
          done(q.line, q.sql, SltOutcome.Skipped(stopped.get))
        case q: QueryError if stopped.isDefined =>
          done(q.line, q.sql, SltOutcome.Skipped(stopped.get))
        case u: Unknown if stopped.isDefined =>
          run(u.inside)
        case _ if stopped.isDefined =>
          ()
        case s: Statement =>
          if !excluded(s.conditions) then
            statement(s)
        case q: Query =>
          if only.forall(_ == q.line) then
            val o =
              excludedBy(q.conditions).orElse(dialect.skip(q)) match
                case Some(reason) =>
                  SltOutcome.Skipped(reason)
                case None =>
                  try
                    query(q)
                  catch
                    case e: IllegalStateException =>
                      // Its thread still uses the engine: later results couldn't be trusted
                      stopped = Some("after a query that doesn't stop")
                      SltOutcome.TimedOut
                    case e: java.sql.SQLException =>
                      // After the engine answered: what it answered may be wrong
                      stopped = Some("after an error of DuckDB")
                      SltOutcome.Differs(s"not known: ${DifferentialRunner.messageOf(e)}")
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
        val failed =
          try
            DuckDB.execute(conn, sql)
            None
          catch
            case e: java.sql.SQLException =>
              Some(DifferentialRunner.messageOf(e))
        changed = true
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

    private def views(): Set[String] =
      names("select view_name from duckdb_views() where not internal").map(_.toLowerCase).toSet

    private def relations(): Set[String] =
      names("select table_name from duckdb_tables() where not internal").map(_.toLowerCase).toSet ++
        views()

    /** Hand DuckDB's tables to the engine */
    private def refresh(): Unit =
      if changed then
        version += 1
        engine.catalog.tableNames.foreach(engine.catalog.drop)
        unreadable.clear()
        // The engine would read the main schema's table of the same name
        names("select table_name from duckdb_tables() where not internal and schema_name <> 'main'")
          .foreach(t => unreadable(t.toLowerCase) = "a table outside the main schema")
        names("select table_name from duckdb_tables() where not internal and schema_name = 'main'")
          .zipWithIndex
          .foreach { (t, i) =>
            val quoted = s"\"${t.replace("\"", "\"\"")}\""
            val path   = dir.resolve(s"v${version}_${i}.parquet")
            try
              DuckDB.execute(conn, s"copy ${quoted} to '${path}' (format parquet)")
              // Parquet has no form for some types, and the writer changes them
              if describe(s"from ${quoted}") == describe(s"from read_parquet('${path}')") then
                engine.catalog.registerParquet(t, path.toString)
              else
                unreadable.getOrElseUpdate(t.toLowerCase, "a table with types that Parquet lacks")
            catch
              case e: java.sql.SQLException =>
                unreadable.getOrElseUpdate(t.toLowerCase, "a table that can't be exported")
          }
        // The engine has no views. Giving it the rows of one would hide the view's body
        views().foreach(v => unreadable(v) = "reads a view")
        changed = false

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

    private def names(sql: String): Seq[String]  = rowsOf(sql).map(_.head)
    private def describe(from: String): Seq[Any] = rowsOf(s"describe ${from}").map(_.take(2))

    private def runEngine(sql: String): Ran =
      DifferentialRunner.timed(timeoutMillis)(() => ()) {
        // A compiler keeps every unit it compiled
        if compiles % 2000 == 1999 then
          compiler = newCompiler
        compiles += 1
        val unit = CompilationUnit.fromSqlString(sql)
        val r    = compiler.compileSingleUnit(unit)
        r.failureReport.headOption.foreach((_, e) => throw e)
        given Context = r.context
        val rel       = GenSQL.expand(
          EngineTPCHBench.queryOf(unit).getOrElse(throw IllegalStateException("No query")),
          r.context
        )
        Ran.Ok(DifferentialRunner.engineRows(engine.execute(rel)))
      }

    private def query(q: Query): SltOutcome =
      val sql    = dialect.rewrite(q.sql)
      val reason =
        try
          refresh()
          val words = Session.words(sql).toSeq.sorted
          words.flatMap(w => distrusted.get(w).orElse(unreadable.get(w))).headOption
        catch
          case e: java.sql.SQLException =>
            stopped = Some("DuckDB doesn't list its tables")
            stopped
      reason match
        case Some(r) =>
          SltOutcome.Skipped(r)
        case None =>
          runEngine(fault(sql)) match
            case Ran.TimedOut =>
              SltOutcome.TimedOut
            case Ran.Failed(m, _: WvletLangException) =>
              SltOutcome.Rejected(Session.normalized(m))
            case Ran.Failed(m, e) =>
              SltOutcome.Crashed(Session.normalized(s"${e.getClass.getSimpleName}: ${m}"))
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
            if DifferentialRunner
              .typesDiffer(Rows(Seq(duckdb.types(i)), Nil), Rows(Seq(t), Nil))
              .isDefined
          yield s"${duckdb.types(i).getOrElse("untyped")} is ${t.getOrElse("untyped")}"
        Option.when(differing.nonEmpty)(differing.distinct.mkString(", "))

    /** The values are the file's, but a column's type class isn't */
    private def classOpinion(q: Query, sql: String, rows: Rows, m: String): SltOutcome =
      DifferentialRunner.duckdb(conn, sql, timeoutMillis) match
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
      DifferentialRunner.duckdb(conn, sql, timeoutMillis) match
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
      else if q.sort == SortMode.NoSort && Session.OrderBy.findFirstIn(q.sql).isDefined then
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
      val tried   =
        for
          typed    <- List(Nil, types).distinct
          settings <- choices
          if typed.nonEmpty || settings.nonEmpty
        yield
          settings.foreach((_, on, _) => DuckDB.execute(conn, on))
          val explains =
            try
              DifferentialRunner.duckdb(conn, sql, timeoutMillis) match
                case Ran.Ok(rows) =>
                  compare(q, rows).isEmpty &&
                  classDiffers(q, rows, (l, c) => typed.exists(_._2(l, c))).isEmpty
                case _ =>
                  false
            finally settings.foreach((_, _, off) => DuckDB.execute(conn, off))
          Option.when(explains)((settings.map(_._1) ++ typed.map(_._1)).mkString(", "))
      tried.flatten.headOption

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
              actual.sorted(using Session.rowOrder)
            case SortMode.ValueSort =>
              actual.flatten.sorted.map(Seq(_))
        val values = ordered.flatten
        q.expected match
          case Expected.Hash(n, _) if n != values.size =>
            Some(s"${n} values expected, but got ${values.size}")
          case Expected.Hash(_, md5) =>
            Option.when(Session.md5(values) != md5)("the hash of the values differs")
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
                expected.grouped(width).toSeq.sorted(using Session.rowOrder).flatten,
                actual.sorted(using Session.rowOrder).flatten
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
    val OrderBy: Regex = "(?i)\\border\\s+by\\b".r
    private val Word   = "[\\p{L}_][\\p{L}\\p{N}_$]*".r
    private val Quoted = "\"((?:[^\"]|\"\")+)\"".r

    /** The identifiers of a text, in lower case: more than the relations it names */
    def words(sql: String): Set[String] =
      (Word.findAllIn(sql) ++ Quoted.findAllMatchIn(sql).map(_.group(1).replace("\"\"", "\"")))
        .map(_.toLowerCase)
        .toSet

    val Begin: Regex       = "(?i)^\\s*(begin|start\\s+transaction)\\b".r
    val End: Regex         = "(?i)^\\s*(commit|rollback|abort|end)\\b".r
    val CreateIndex: Regex = "(?i)^\\s*create\\s+(unique\\s+)?index\\b".r

    private val Target = (
      "(?i)\\b(?:table|view|into|update|from)\\s+(?:if\\s+(?:not\\s+)?exists\\s+)?" +
        "(\"[^\"]+\"|[\\p{L}_][\\p{L}\\p{N}_$]*)"
    ).r

    /** The relations a statement names by the word before them, which may not exist */
    def targets(sql: String): Set[String] =
      Target.findAllMatchIn(sql).map(_.group(1).replace("\"", "").toLowerCase).toSet

    val rowOrder: Ordering[Seq[String]] = scala.math.Ordering.Implicits.seqOrdering[Seq, String]

    def close(a: String, b: String): Boolean =
      (a.toDoubleOption, b.toDoubleOption) match
        case (Some(x), Some(y)) if java.lang.Double.isFinite(x) && java.lang.Double.isFinite(y) =>
          math.abs(x - y) <= 1e-9 * math.max(math.abs(x), math.abs(y))
        case _ =>
          false

    def md5(values: Seq[String]): String =
      val d = java.security.MessageDigest.getInstance("MD5")
      values.foreach { v =>
        d.update(v.getBytes("UTF-8"))
        d.update('\n'.toByte)
      }
      d.digest().map(b => f"${b & 0xff}%02x").mkString

    /** Messages that differ only in names and numbers count together */
    def normalized(m: String): String = m
      .replaceAll("'[^']*'|\"[^\"]*\"|`[^`]*`", "#")
      .replaceAll("-?[0-9]+", "N")
      .take(80)

  end Session

end SltRunner

object SltDialect:
  /** The compiler's warnings about each query would drown the report */
  def silence(): Unit =
    import wvlet.uni.log.*
    List("wvlet.lang.compiler", "wvlet.lang.runner").foreach(Logger(_).setLogLevel(LogLevel.ERROR))

  def of(name: String): SltDialect = List(SqliteDialect)
    .find(_.name == name)
    .getOrElse(throw IllegalArgumentException(s"Unknown dialect: ${name}"))

/** The sqllogictest files of SQLite as DataFusion keeps them */
object SqliteDialect extends SltDialect:
  def name: String          = "sqlite"
  def suffixes: Seq[String] = Seq(".slt")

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
    ("integers divide as integers", "set integer_division = true", "set integer_division = false")
  )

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

end SqliteDialect
