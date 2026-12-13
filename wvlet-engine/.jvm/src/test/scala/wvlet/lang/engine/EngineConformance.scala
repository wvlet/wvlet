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
import wvlet.lang.engine.vector.*
import wvlet.lang.model.plan.*
import wvlet.uni.log.LogSupport

import java.math.BigDecimal as JBigDecimal
import java.math.BigInteger
import java.sql.Connection
import java.sql.DriverManager

/** One query compared between DuckDB and the engine */
case class ConformanceResult(name: String, matched: Boolean, message: String)

/**
  * Runs the queries of .wv files on both DuckDB (via generated SQL) and the engine, and compares
  * the results as multisets of rows (row order is compared only through the values: ties in ORDER
  * BY keys may legitimately differ). `optimizer` selects the engine's planner optimizations
  */
class EngineConformance(
    specPath: String,
    setupSQL: Seq[String],
    setupEngine: WvletEngine => Unit,
    optimizer: plan.OptimizerOptions = plan.OptimizerOptions(),
    accelerator: Option[runtime.PlanAccelerator] = None
) extends LogSupport
    with AutoCloseable:
  import EngineConformance.*

  Class.forName("org.duckdb.DuckDBDriver")
  private val conn: Connection = DriverManager.getConnection("jdbc:duckdb:")
  // The engine's session time zone is UTC; DuckDB's defaults to the machine's
  (Seq("SET TimeZone = 'UTC'") ++ setupSQL).foreach { sql =>
    val st = conn.createStatement()
    try st.execute(sql)
    finally st.close()
  }

  val engine = WvletEngine(baseDir = specPath, optimizer = optimizer, accelerator = accelerator)
  setupEngine(engine)

  // Compile for the engine's own dialect, so that its compile-time function check runs on every
  // conformance query; the `in duckdb` stdlib variants it inherits keep the SQL DuckDB runs the same
  private val compiler = Compiler(
    CompilerOptions(
      sourceFolders = List(specPath),
      workEnv = WorkEnv(specPath),
      dbType = DBType.Wvlet
    )
  )

  def units: Seq[CompilationUnit] = compiler.localCompilationUnits.sortBy(_.sourceFile.fileName)

  override def close(): Unit = conn.close()

  def run(unit: CompilationUnit): Seq[ConformanceResult] = queries(unit)((n, q) => compare(n, q))

  /**
    * Fail unless the query returns the same rows on `target` as on DuckDB, which must accept its
    * SQL (see [[compare]])
    */
  def assertMatches(
      name: String,
      q: Relation,
      target: WvletEngine = engine,
      ordered: Boolean = false
  )(using Context): Unit =
    val r = compare(name, q, target, ordered)
    debug(r.message)
    if !r.matched || r.message.startsWith("skipped") then
      throw AssertionError(s"${r.message}\n${name}")

  /** The engine's physical plan of each query in the unit, or the planning error */
  def explain(unit: CompilationUnit): Seq[String] =
    queries(unit)((_, q) => EngineConformance.explain(engine, q))

  /** Apply f to each query of the unit, named `<file name>#<query number>` */
  private[engine] def queries[A](unit: CompilationUnit)(
      f: Context ?=> (String, Relation) => A
  ): Seq[A] =
    val r = compiler.compileSingleUnit(unit)
    // A function the engine binds must never be rejected at compile time
    r.failureReport
      .values
      .collect {
        case e: WvletLangException if e.statusCode == StatusCode.FUNCTION_NOT_FOUND =>
          e
      }
      .foreach(e => throw e)
    given ctx: Context               = r.context
    val results                      = Seq.newBuilder[A]
    var idx                          = 0
    def walk(e: ExecutionPlan): Unit =
      e match
        case ExecuteQuery(q: Relation) =>
          idx += 1
          results += f(s"${unit.sourceFile.fileName}#${idx}", q)
        case ExecuteTasks(ts) =>
          ts.foreach(walk)
        case ExecuteSave(_, q) =>
          walk(q)
        case _ =>
    walk(unit.executionPlan)
    results.result()

  /** How much of a nondeterministic query's result can be compared */
  private[engine] enum Determinism:
    case Full,
      RowCountOnly,
      SchemaOnly

  private[engine] def determinism(q: Relation): Determinism =
    var d                            = Determinism.Full
    def weaken(x: Determinism): Unit =
      if x.ordinal > d.ordinal then
        d = x
    q.traverse { case s: Sample =>
      s.size match
        case _ if s.method.contains(SamplingMethod.rendezvous) =>
        // A rendezvous sample depends on the key values only: the rows must match
        case SamplingSize.Rows(_) =>
          weaken(Determinism.RowCountOnly)
        case _ =>
          weaken(Determinism.SchemaOnly)
    }
    q.traverseExpressions { case _: wvlet.lang.model.expr.NativeExpression =>
      // e.g., ulid_string returns a new value for every evaluation
      weaken(Determinism.RowCountOnly)
    }
    d

  private lazy val queryCompiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(specPath), dbType = DBType.Wvlet)
  )

  /**
    * Compile one Wvlet query string and compare its rows on the engine with DuckDB's, as
    * [[compare]] does. A query that does not compile is reported as unmatched, with a message
    * starting with "compile error"
    */
  def compareQuery(query: String, ordered: Boolean = false): ConformanceResult =
    val unit = CompilationUnit.fromWvletString(query)
    val r    = queryCompiler.compileSingleUnit(unit)
    if r.hasFailures then
      ConformanceResult(
        query,
        matched = false,
        s"compile error: ${r.failureReport.map(_._2).mkString.take(200)}"
      )
    else
      given Context = r.context
      EngineTPCHBench.queryOf(unit) match
        case None =>
          ConformanceResult(query, matched = false, "compile error: no query")
        case Some(rel) =>
          compare(query, GenSQL.expand(rel, summon[Context]), ordered = ordered)

  /** The rows of a single-query Wvlet source on this conformance's engine */
  def engineRows(query: String): Seq[IndexedSeq[Any]] =
    val unit = CompilationUnit.fromWvletString(query)
    val r    = queryCompiler.compileSingleUnit(unit)
    if r.hasFailures then
      throw IllegalArgumentException(r.failureReport.map(_._2).mkString)
    given Context = r.context
    val rel       = EngineTPCHBench.queryOf(unit).get
    engine.execute(GenSQL.expand(rel, summon[Context])).rows.map(_.toIndexedSeq).toSeq

  /**
    * Compare one query's rows on `target` (this conformance's engine by default) with DuckDB's, as
    * multisets, or in order with `ordered` (for queries whose ORDER BY keys are a total order). A
    * query DuckDB rejects is reported as matched, with a message starting with "skipped". With
    * `WVLET_ENGINE_VERIFY=all`, the query must also return the same rows in every
    * [[VerificationMode]]
    */
  def compare(name: String, q: Relation, target: WvletEngine = engine, ordered: Boolean = false)(
      using ctx: Context
  ): ConformanceResult =
    val r = compareResult(name, q, ordered)(target.execute(q))
    if r.matched && VerificationMode.runAll then
      ModeVerifier(this).failures(q, target, ordered) match
        case Seq() =>
          r
        case failures =>
          ConformanceResult(name, matched = false, failures.mkString("\n"))
    else
      r

  /** Compare the rows `run` returns for the query with DuckDB's, as [[compare]] does */
  private[engine] def compareResult(name: String, q: Relation, ordered: Boolean = false)(
      run: => EngineResult
  )(using ctx: Context): ConformanceResult = compareTo(referenceOf(q), name, ordered)(run)

  /** Compare the rows `run` returns with those of `reference`, as [[compare]] does */
  private[engine] def compareTo(reference: Reference, name: String, ordered: Boolean = false)(
      run: => EngineResult
  ): ConformanceResult =
    val mode     = reference.mode
    val expected = reference.rows
    expected match
      case Left(e) =>
        // Queries DuckDB itself rejects are not conformance targets
        ConformanceResult(
          name,
          matched = true,
          s"skipped (DuckDB error: ${e.getMessage.take(120)})"
        )
      case Right(expectedResult) =>
        val cols         = expectedResult.columns
        val expectedRows = expectedResult.rows
        val actual       =
          try
            val res = run
            Right(
              (
                res.schema.names,
                res
                  .rows
                  .map(r => r.indices.map(i => normalizeEngine(r(i), res.schema(i).ptype)))
                  .toSeq
              )
            )
          catch
            case e: Throwable =>
              Left(e)
        actual match
          case Left(e) =>
            ConformanceResult(name, matched = false, s"engine error: ${e}")
          case Right((actualCols, actualRows)) =>
            if actualCols.size != cols.size then
              ConformanceResult(
                name,
                false,
                s"column count: expected ${cols.mkString(",")} but got ${actualCols.mkString(",")}"
              )
            else if mode == Determinism.SchemaOnly then
              ConformanceResult(
                name,
                true,
                s"${actualRows.size} rows (nondeterministic: schema only)"
              )
            else if actualRows.size != expectedRows.size then
              ConformanceResult(
                name,
                false,
                s"row count: expected ${expectedRows.size} but got ${actualRows
                    .size}\nexpected: ${expectedRows.take(3)}\nactual:   ${actualRows.take(3)}"
              )
            else if mode == Determinism.RowCountOnly then
              ConformanceResult(
                name,
                true,
                s"${actualRows.size} rows (nondeterministic: row count only)"
              )
            else
              val e =
                if ordered then
                  expectedRows
                else
                  expectedResult.sorted
              val a =
                if ordered then
                  actualRows
                else
                  sortByKey(actualRows)
              val diff = e.zip(a).find((x, y) => !rowEquals(x, y))
              diff match
                case Some((x, y)) =>
                  ConformanceResult(name, false, s"row mismatch:\nexpected: ${x}\nactual:   ${y}")
                case None =>
                  val nameNote =
                    if actualCols.map(_.toLowerCase) != cols.map(_.toLowerCase) then
                      s" (column names differ: ${cols.mkString(",")} vs ${actualCols.mkString(
                          ","
                        )})"
                    else
                      ""
                  ConformanceResult(name, true, s"${a.size} rows${nameNote}")
        end match
    end match

  end compareTo

  /** What a query's rows are compared with: DuckDB's, or the error DuckDB rejects the query with */
  private[engine] case class Reference(mode: Determinism, rows: Either[Throwable, ExpectedRows])

  private[engine] def referenceOf(q: Relation)(using ctx: Context): Reference =
    val rows =
      try
        val sql = GenSQL.generateSQLFromRelation(q, addHeader = false).sql
        Right(duckdbResults.getOrElseUpdate(sql, runDuckDB(sql)))
      catch
        case e: Throwable =>
          Left(e)
    Reference(determinism(q), rows)

  /**
    * DuckDB's rows per SQL text: the expected rows do not depend on the engine, so comparing the
    * same query on several engines (e.g., one per optimizer setting) runs it once. Errors are not
    * cached
    */
  private val duckdbResults = scala.collection.mutable.Map.empty[String, ExpectedRows]

  /** DuckDB's columns and rows of a query. Several engines' rows are compared with `sorted` */
  private[engine] case class ExpectedRows(columns: Seq[String], rows: Seq[Seq[Any]]):
    lazy val sorted: Seq[Seq[Any]] = sortByKey(rows)

  /** Rows in the order of [[rowKey]], formatted once per row: `sortBy` would per comparison */
  private def sortByKey(rows: Seq[Seq[Any]]): Seq[Seq[Any]] = rows
    .map(r => rowKey(r) -> r)
    .sortBy(_._1)
    .map(_._2)

  private def runDuckDB(sql: String): ExpectedRows =
    debug(s"DuckDB SQL:\n${sql}")
    val st = conn.createStatement()
    try
      val rs   = st.executeQuery(sql)
      val md   = rs.getMetaData
      val n    = md.getColumnCount
      val cols = (1 to n).map(md.getColumnLabel)
      val rows = Seq.newBuilder[Seq[Any]]
      while rs.next() do
        rows += (1 to n).map(i => readJdbc(rs, i))
      ExpectedRows(cols, rows.result())
    finally
      st.close()

  private def numeric(v: Any): Option[Double] =
    v match
      case l: Long =>
        Some(l.toDouble)
      case d: Double =>
        Some(d)
      case b: JBigDecimal =>
        Some(b.doubleValue())
      case b: BigInteger =>
        Some(b.doubleValue())
      case _ =>
        None

  private def rowKey(r: Seq[Any]): String = r
    .map { v =>
      numeric(v) match
        case Some(d) =>
          f"${d}%.6e"
        case None =>
          String.valueOf(v)
    }
    .mkString("\u0001")

  private def valueEquals(x: Any, y: Any): Boolean =
    (x, y) match
      case (null, null) =>
        true
      case (null, _) | (_, null) =>
        false
      case _ if !sameClass(x, y) =>
        false
      case _ =>
        (numeric(x), numeric(y)) match
          case (Some(a), Some(b)) =>
            a == b ||
            (a.isNaN && b.isNaN) || math.abs(a - b) <= 1e-9 * math.max(math.abs(a), math.abs(b)) ||
            math.abs(a - b) < 1e-12
          case _ =>
            x.toString == y.toString

  private def rowEquals(x: Seq[Any], y: Seq[Any]): Boolean =
    x.size == y.size && x.zip(y).forall(valueEquals)

end EngineConformance

object EngineConformance:
  /** The engine's physical plan of the query, or the planning error */
  def explain(engine: WvletEngine, q: Relation)(using Context): String =
    try
      engine.explain(q)
    catch
      case e: Exception =>
        s"error: ${e.getMessage}"

  /** One JDBC value, normalized to compare with [[normalizeEngine]]'s */
  private[engine] def readJdbc(rs: java.sql.ResultSet, i: Int): Any =
    // java.sql.Timestamp renders in the JVM's zone, which shifts wall-clock times inside
    // its DST gaps: read plain timestamps as LocalDateTime
    if rs.getMetaData.getColumnType(i) == java.sql.Types.TIMESTAMP then
      normalizeJdbc(rs.getObject(i, classOf[java.time.LocalDateTime]))
    // Intervals compare by DuckDB's text, which the engine's intervals print alike
    else if rs.getMetaData.getColumnTypeName(i) == "INTERVAL" then
      Option(rs.getString(i)).map(Tagged("interval", _)).orNull
    // The engine has no JSON type: its JSON values are text
    else if rs.getMetaData.getColumnTypeName(i) == "JSON" then
      rs.getString(i)
    else
      normalizeJdbc(rs.getObject(i))

  private def normalizeJdbc(v: Any): Any =
    v match
      case null =>
        null
      case i: java.lang.Integer =>
        i.longValue()
      case s: java.lang.Short =>
        s.longValue()
      case b: java.lang.Byte =>
        b.longValue()
      case l: java.lang.Long =>
        l.longValue()
      case b: BigInteger =>
        b
      case f: java.lang.Float =>
        f.doubleValue()
      case d: java.lang.Double =>
        d.doubleValue()
      case b: JBigDecimal =>
        b
      case d: java.sql.Date =>
        Tagged("date", d.toString)
      case d: java.time.LocalDate =>
        Tagged("date", d.toString)
      case t: java.sql.Timestamp =>
        Tagged("timestamp", t.toString.stripSuffix(".0"))
      case t: java.time.LocalDateTime =>
        Tagged(
          "timestamp",
          ValueOps.formatTimestamp(
            Math.addExact(
              Math.multiplyExact(t.toEpochSecond(java.time.ZoneOffset.UTC), 1000000L),
              t.getNano / 1000L
            )
          )
        )
      case t: java.time.OffsetDateTime =>
        // JDBC shows TIMESTAMPTZ in the JVM's zone: render the instant in UTC, as the engine does
        val i = t.toInstant
        Tagged(
          "timestamptz",
          ValueOps.formatTimestampTz(
            Math.addExact(Math.multiplyExact(i.getEpochSecond, 1000000L), i.getNano / 1000L)
          )
        )
      case b: java.lang.Boolean =>
        b.booleanValue()
      case s: String =>
        s
      case _: java.sql.Array | _: org.duckdb.DuckDBStruct | _: java.util.Map[?, ?] =>
        Tagged("nested", nested(v))
      case other =>
        Tagged(other.getClass.getSimpleName, other.toString)

  /** A value compared by its class and text. Prints the text, which sorts rows */
  private[engine] case class Tagged(cls: String, text: String):
    override def toString: String = text

  /**
    * True if normalized values are of one class. Integers of any width are (both sides are Long, or
    * DuckDB's hugeint), and the engine, which has no hugeint, may return one as a decimal
    */
  private def sameClass(x: Any, y: Any): Boolean =
    def cls(v: Any): String =
      v match
        case _: Long | _: BigInteger =>
          "integer"
        case Tagged(c, _) =>
          c
        case other =>
          other.getClass.getName
    (x, y) match
      case (_: BigInteger, _: JBigDecimal) | (_: JBigDecimal, _: BigInteger) =>
        true
      case _ =>
        cls(x) == cls(y)

  /**
    * A canonical text of a list, map, or struct (a map of field names, as the engine keeps it) of
    * DuckDB or the engine, with the class of each element: equal texts mean equal classes, also in
    * the width of integers
    */
  private def nested(v: Any): String =
    import scala.jdk.CollectionConverters.*
    def entries(kvs: Iterable[(Any, Any)]): String = kvs
      .toSeq
      .map((k, x) => (nested(k), nested(x)))
      .sorted
      .map((k, x) => s"${k}=${x}")
      .mkString("{", ", ", "}")
    v match
      case null =>
        "NULL"
      case a: java.sql.Array =>
        nested(a.getArray.asInstanceOf[Array[AnyRef]].toSeq)
      case s: org.duckdb.DuckDBStruct =>
        entries(s.getMap.asScala)
      case m: java.util.Map[?, ?] =>
        entries(m.asScala)
      case s: Seq[?] =>
        s.map(nested).mkString("[", ", ", "]")
      case m: scala.collection.Map[?, ?] =>
        entries(m)
      case i: (Int | Short | Byte) =>
        i.toString
      case l: Long =>
        s"${l}L"
      case d: Double =>
        s"${ValueOps.formatDouble(d)}:double"
      case f: Float =>
        s"${ValueOps.formatDouble(f.toDouble)}:double"
      case b: JBigDecimal =>
        s"${b.stripTrailingZeros().toPlainString}:decimal"
      case b: BigInteger =>
        s"${b}:hugeint"
      case b: Boolean =>
        b.toString
      case s: String =>
        s"'${s.replace("'", "''")}'"
      case other =>
        s"${normalizeJdbc(other)}:${other.getClass.getSimpleName}"
    end match

  end nested

  private[engine] def normalizeEngine(v: Any, t: PType): Any =
    if v == null then
      null
    else
      t match
        case PType.Int32 =>
          v.asInstanceOf[Int].toLong
        case PType.Date =>
          Tagged("date", ValueOps.formatDate(v.asInstanceOf[Int]))
        case PType.Timestamp =>
          Tagged("timestamp", ValueOps.formatTimestamp(v.asInstanceOf[Long]))
        case PType.TimestampTz =>
          Tagged("timestamptz", ValueOps.formatTimestampTz(v.asInstanceOf[Long]))
        case PType.IntervalT =>
          Tagged("interval", v.toString)
        case l: PType.ListT =>
          // Dates and timestamps in a typed list as the classes DuckDB's driver gives them
          def element(x: Any, e: PType): Any =
            (e, x) match
              case (PType.Date, d: Int) =>
                java.time.LocalDate.ofEpochDay(d.toLong)
              case (PType.Timestamp, t: Long) =>
                java
                  .sql
                  .Timestamp
                  .valueOf(
                    java
                      .time
                      .LocalDateTime
                      .ofEpochSecond(
                        Math.floorDiv(t, 1000000L),
                        (Math.floorMod(t, 1000000L) * 1000).toInt,
                        java.time.ZoneOffset.UTC
                      )
                  )
              case (PType.ListT(inner), xs: Seq[?]) =>
                xs.map(element(_, inner))
              case _ =>
                x
          Tagged("nested", nested(element(v, l)))
        case PType.AnyT =>
          v match
            // Dynamically typed values (e.g., unnested list elements)
            case i: Int =>
              i.toLong
            case l: Long =>
              l
            case d: Double =>
              d
            case b: JBigDecimal =>
              b
            case b: Boolean =>
              b
            case s: String =>
              s
            case _: Seq[?] | _: scala.collection.Map[?, ?] =>
              Tagged("nested", nested(v))
            case other =>
              Tagged(other.getClass.getSimpleName, other.toString)
        case _ =>
          v

  /**
    * A conformance over the TPC-H sample tables (spec/tpch/data), on DuckDB and the engine. With
    * `declaredKeys`, the engine's tables declare TPC-H's primary keys
    * ([[wvlet.lang.engine.catalog.BenchmarkKeys]]). The engine reads the tables of `enginePaths`
    * from their paths there, copies of the sample tables
    */
  def tpch(
      optimizer: plan.OptimizerOptions,
      declaredKeys: Boolean = false,
      accelerator: Option[runtime.PlanAccelerator] = None,
      enginePaths: Map[String, String] = Map.empty
  ): EngineConformance =
    val tables = EngineTPCHBench.tables
    EngineConformance(
      "spec/tpch",
      tables.map(t => s"create view ${t} as select * from 'spec/tpch/data/${t}.parquet'"),
      e =>
        tables.foreach(t =>
          e.catalog
            .registerParquet(
              t,
              enginePaths.getOrElse(t, s"spec/tpch/data/${t}.parquet"),
              if declaredKeys then
                wvlet.lang.engine.catalog.BenchmarkKeys.tpch(t)
              else
                Nil
            )
        ),
      optimizer,
      accelerator
    )

  /**
    * A conformance over the TPC-DS tables of [[EngineTPCDSTest.scaleFactor]] that DuckDB's tpcds
    * extension generates, for the queries in `specPath`
    */
  def tpcds(
      specPath: String,
      accelerator: Option[runtime.PlanAccelerator] = None
  ): EngineConformance =
    val (dataDir, tables) = EngineTPCDSTest.prepareData(EngineTPCDSTest.scaleFactor)
    EngineConformance(
      specPath,
      tables.map(t => s"create view ${t} as select * from '${dataDir}/${t}.parquet'"),
      engine =>
        tables.foreach(t =>
          engine
            .catalog
            .registerParquet(
              t,
              s"${dataDir}/${t}.parquet",
              wvlet.lang.engine.catalog.BenchmarkKeys.tpcds(t)
            )
        ),
      accelerator = accelerator
    )

end EngineConformance
