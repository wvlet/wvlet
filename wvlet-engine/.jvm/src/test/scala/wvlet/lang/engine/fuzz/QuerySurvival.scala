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
package wvlet.lang.engine.fuzz

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.engine.BenchmarkQueries
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.exec.MemoryPool
import wvlet.lang.engine.plan.Binder
import wvlet.lang.engine.generated.Database
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.engine.generated.EdgeTables
import wvlet.lang.engine.plan.ColumnNotFound
import wvlet.lang.model.plan.Relation
import wvlet.uni.cloud.parquet.ParquetException
import wvlet.uni.json.JSONParseException

import java.io.IOException
import java.nio.file.Files
import java.nio.file.InvalidPathException
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.sql.SQLException
import java.util.concurrent.atomic.AtomicReference
import scala.jdk.CollectionConverters.*

/** How a query ended */
enum Ending:
  /** Not run: it may do more than read and compute */
  case Refused(reason: String)
  case DoesNotCompile(e: Throwable)
  case Rows(count: Int)

  /** Stopped with an error for the author of the query */
  case Rejected(e: Throwable)

  /** Still running at the deadline, and stopped then */
  case Stopped
  case Crashed(kind: String, e: Throwable)

/**
  * Runs any query text on the engine, over small tables of edge values in a folder of its own, and
  * tells whether the engine survived it: it ends in rows or a clear error, stops when asked, and
  * leaves no memory or file behind. Queries that may do more than read are never run
  * ([[ReadOnlyPlan]])
  */
class QuerySurvival(deadlineMillis: Long = 3000) extends AutoCloseable:
  private val folder = Files.createTempDirectory("wvlet-query-fuzz").toRealPath()
  private val spills = Files.createDirectory(folder.resolve("spills"))
  private val filter = ReadOnlyPlan(folder)
  private val pool   = MemoryPool()

  private val engine = WvletEngine(
    baseDir = folder.toString,
    memoryPool = pool,
    queryMemoryLimit = Some(256L << 20),
    spillThreshold = Some(1L << 20),
    spillDirectory = Some(spills.toString)
  )

  writeTables()

  private def writeTables(): Unit =
    val data = Files.list(Path.of("spec/basic"))
    try data
        .iterator()
        .asScala
        .filter(p => p.toString.matches(".*\\.(json|jsonl|csv|tsv)(\\.gz)?"))
        .foreach(p =>
          Files.copy(p, folder.resolve(p.getFileName), StandardCopyOption.REPLACE_EXISTING)
        )
    finally data.close()
    val conn = DuckDB.connect()
    try
      Database(conn, folder, "raw", EdgeTables.tables)
      Seq("t1" -> "edge", "none" -> "none").foreach { (table, name) =>
        val path = folder.resolve(s"${name}.parquet").toString
        DuckDB.execute(
          conn,
          s"""copy (
             |  select *,
             |    [k, null, i] as ks,
             |    case when k = 0 then [] else [s, null] end as ss,
             |    map([coalesce(s, 'x')], [l]) as mp,
             |    {'a': k, 'b': s, 'c': [d]} as st,
             |    [[k], null, []] as kss,
             |    encode(s) as bin,
             |    null::int as nil
             |  from ${table}
             |) to '${path}' (format parquet)""".stripMargin
        )
        engine.catalog.registerParquet(name, path)
      }
    finally
      conn.close()

  end writeTables

  private var compiler    = newCompiler
  private var compiles    = 0
  private def newCompiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(folder.toString), dbType = DBType.Wvlet)
  )

  /** Forgets what earlier queries defined: a `def` of a changed query may hide a function */
  def newSession(): Unit = compiler = newCompiler

  /** Compile, check, and run the first query of `text`, stopping it after `stopAfterMillis` */
  def run(text: String, isSQL: Boolean, stopAfterMillis: Long = deadlineMillis): Ending =
    def newUnit =
      if isSQL then
        CompilationUnit.fromSqlString(text)
      else
        CompilationUnit.fromWvletString(text)
    val compiled: Either[Ending, (Relation, Context)] =
      try
        // Compiling reads the files of the query, so what it names is checked before
        filter.problemOf(ParserPhase.parseOnly(newUnit)) match
          case Some(reason) =>
            Left(Ending.Refused(reason))
          case None =>
            // A compiler keeps every unit it compiled
            compiles += 1
            if compiles % 1000 == 0 then
              compiler = newCompiler
            val unit = newUnit
            val r    = compiler.compileSingleUnit(unit)
            r.failureReport.headOption.foreach((_, e) => throw e)
            BenchmarkQueries.queryOf(unit) match
              case None =>
                Left(Ending.Refused("no query"))
              case Some(q) =>
                val rel = GenSQL.expand(q, r.context)
                // The engine parses the sql"..." templates of the standard library when it binds
                filter
                  .problemOf(Binder.expandTemplatesIn(rel))
                  .map(Ending.Refused(_))
                  .toLeft((rel, r.context))
      catch
        case e: Throwable =>
          QuerySurvival.endingOf(e) match
            case Ending.Rejected(_) =>
              Left(Ending.DoesNotCompile(e))
            case crash =>
              Left(crash)
    compiled.fold(identity, (rel, ctx) => execute(rel, stopAfterMillis)(using ctx))

  end run

  private def execute(q: Relation, stopAfterMillis: Long)(using Context): Ending =
    val result = AtomicReference[Ending]()
    // As small a stack as Linux gives threads
    val t = Thread(
      null,
      () =>
        result.set(
          try
            val r = engine.execute(q)
            r.toExternalRows(100)
            Ending.Rows(r.numRows)
          catch
            case e: Throwable =>
              QuerySurvival.endingOf(e)
        ),
      "fuzz-query",
      1L << 20
    )
    t.setDaemon(true)
    t.start()
    t.join(stopAfterMillis)
    val isLate = t.isAlive
    if isLate then
      t.interrupt()
      t.join(20000)
    if t.isAlive then
      val stack = Exception("The query doesn't stop")
      stack.setStackTrace(t.getStackTrace)
      Ending.Crashed("doesn't stop", stack)
    else
      result.get() match
        case c: Ending.Crashed =>
          c
        case other =>
          leftovers match
            case Some(left) =>
              Ending.Crashed(s"leaves ${left}", Exception(left))
            case None if isLate =>
              Ending.Stopped
            case None =>
              other

  end execute

  private def leftovers: Option[String] =
    val files = Files.list(spills)
    try
      if pool.openQueries > 0 || pool.reservedBytes != 0 then
        Some("reserved memory")
      else if files.findAny().isPresent then
        Some("a spill file")
      else
        None
    finally files.close()

  override def close(): Unit =
    val files = Files.walk(folder)
    try files.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
    finally files.close()

end QuerySurvival

object QuerySurvival:
  private def causes(e: Throwable): List[Throwable] =
    Iterator.iterate(e)(_.getCause).takeWhile(_ != null).take(20).toList

  // What a query may fail with by its names and values. Callers report a ColumnNotFound themselves
  private def isExpectedCause(e: Throwable): Boolean =
    e match
      case _: WvletLangException | _: ArithmeticException | _: IOException | _: ParquetException |
          _: JSONParseException | _: InterruptedException | _: ColumnNotFound |
          // DuckDB reads what the engine hands over, and may refuse it
          _: SQLException =>
        true
      case _ =>
        // Of a damaged page, whose class is private in uni
        e.getClass.getSimpleName == "CodecException"

  /** An error of damaged metadata, such as a type that doesn't exist or a value of another type */
  private def isUnreadableTable(e: Throwable): Boolean = causes(e).exists {
    case w: WvletLangException =>
      w.getMessage.contains("can't read the Iceberg table")
    case _ =>
      false
  }

  /** Whether `e` is a bug of the engine or compiler, not an error for the author of a query */
  def isCrash(e: Throwable): Boolean = endingOf(e).isInstanceOf[Ending.Crashed]

  def endingOf(e: Throwable): Ending =
    val unexpected = causes(e).find {
      // An IllegalArgumentException of its own, for a damaged path in a file
      case _: InvalidPathException =>
        false
      case _: IllegalArgumentException =>
        // The reason why an argument is refused, or a bug when no error says so
        !isUnreadableTable(e) &&
        !causes(e).exists {
          case w: WvletLangException =>
            w.statusCode == StatusCode.INVALID_ARGUMENT
          case _ =>
            false
        }
      case _: ClassCastException =>
        !isUnreadableTable(e)
      case other =>
        !isExpectedCause(other)
    }
    e match
      case w: WvletLangException if w.statusCode.isBug =>
        Ending.Crashed(kindOf(unexpected.getOrElse(e)), e)
      case _: WvletLangException | _: ColumnNotFound if unexpected.isEmpty =>
        Ending.Rejected(e)
      case _ =>
        Ending.Crashed(kindOf(unexpected.getOrElse(e)), e)

  /** The exception and the first place of Wvlet's code in its stack */
  def kindOf(e: Throwable): String =
    val frame = e
      .getStackTrace
      .find(f => f.getClassName.startsWith("wvlet.lang."))
      .map(f =>
        s" at ${f.getClassName.stripPrefix("wvlet.lang.")}.${f.getMethodName}:${f.getLineNumber}"
      )
    s"${e.getClass.getSimpleName}${frame.getOrElse("")}"

end QuerySurvival
