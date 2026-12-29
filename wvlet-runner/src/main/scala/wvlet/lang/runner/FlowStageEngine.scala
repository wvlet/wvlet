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
package wvlet.lang.runner

import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.analyzer.TableBindings
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.connector.CancellableStatement
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.DoubleQuotedIdentifier
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.Save
import wvlet.lang.model.plan.TableRef
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.log.LogSupport
import wvlet.uni.weaver.Weaver
import wvlet.uni.weaver.codec.PrimitiveWeaver.given

import scala.collection.immutable.ListMap
import scala.util.control.NonFatal

/**
  * Hooks registering the running statement of a stage attempt, so that the scheduler can cancel it
  * on a timeout and count it as alive for heartbeats
  *
  * @param request
  *   The request id of the stage: of the attempts that pass it, one adds the rows
  * @param beforeSave
  *   Called right before a save writes, by the in-process engine in the lock of the write. Fails
  *   when the stage may not change the target
  */
private[runner] case class StatementHooks(
    register: CancellableStatement => Unit,
    deregister: () => Unit,
    request: Option[String] = None,
    beforeSave: () => Unit = () => ()
)

/**
  * The engine a flow stage runs on: the operations a flow run needs to materialize stage results,
  * independent of whether the engine runs SQL text or Wvlet plans (the in-process wvlet engine)
  */
private[runner] trait FlowStageEngine:
  def dbType: DBType

  /** Read access to this engine's tables, for activation sinks */
  def activationSource(using Context): ActivationSource

  /** Create or replace the table with the rows of the query */
  def createTableAs(table: String, query: Relation, hooks: StatementHooks)(using Context): Unit

  /** Run a save statement (`save to`, `append to`, `save as view`, ...) */
  def save(save: Save, hooks: StatementHooks)(using Context): Unit

  /** Whether writes with a request id ([[StatementHooks.request]]) commit at most once here */
  def supportsRequests: Boolean = false

  /** Whether an attempt with this request id has written table `table` */
  def hasCommitted(table: String, request: String): Boolean = false

  /** Drop the table if it exists */
  def dropTable(table: String): Unit

  /**
    * Create or replace the table with the given columns and rows. Values are String, Int, Long,
    * Instant, or null; columns are StringType, IntType, LongType, or a timestamp
    */
  def replaceTableWithRows(table: String, columns: List[(String, DataType)], rows: List[List[Any]])(
      using Context
  ): Unit

  /** At most `rowLimit` rows of the query, with the count of all */
  def query(query: Relation, rowLimit: Int)(using Context): TableRows

  /** Whether the query returns at least one row */
  def hasRows(query: Relation)(using Context): Boolean

  /** The values of some columns of each row, as strings (None for NULL) */
  def rowValues(table: String, columns: List[String])(using Context): List[List[Option[String]]]

  /** Whether the table exists and is readable */
  def tableExists(table: String): Boolean

  /**
    * Whether the table that a save statement names exists now, for the access check. Unlike
    * [[tableExists]], fails when the engine can't tell
    */
  def targetExists(target: String)(using Context): Boolean

  /**
    * The rows of the table when the engine can tell them without scanning it (table metadata), or
    * None. Flow runs record it as the stage's row count
    */
  def rowCount(table: String): Option[Long]

  /** As [[rowCount]], of the table that a `save to` statement names */
  def savedRowCount(target: String): Option[Long] = rowCount(target)

end FlowStageEngine

private[runner] object FlowStageEngine:

  /** File writer options of an `activate('file')` format */
  def fileWriterOptions(format: String): Map[String, Any] =
    format match
      case "csv" =>
        Map("format" -> "csv", "header" -> true)
      case other =>
        Map("format" -> other)

  /** DuckDB's statement that writes a table to a local file */
  def copyToFileSQL(table: String, path: String, format: String): String =
    val formatClause =
      format match
        case "csv" =>
          "(format csv, header)"
        case "parquet" | "json" =>
          s"(format ${format})"
        case other =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Unsupported export format '${other}' (csv, parquet, or json)")
    s"""copy (select * from "${table}") to '${path.replace("'", "''")}' ${formatClause}"""

end FlowStageEngine

/** Stages as SQL statements. Subclasses send them to the engine */
private[runner] abstract class SqlStageEngine extends FlowStageEngine with LogSupport:

  protected def execute(sql: String): Unit

  /** Run a statement that `hooks` can cancel, on a session of its own where the engine has them */
  protected def executeCancellable(sql: String, hooks: StatementHooks): Unit

  /** The column names of a query's result, without reading its rows */
  protected def queryColumns(sql: String, hooks: StatementHooks): List[String]

  /** The rows of a query as JSON object strings */
  protected def queryJsonRows(sql: String): List[String]

  private def quoted(table: String): String = s""""${table}""""

  // Engines without `create or replace table` (e.g. Trino) get an explicit drop first
  private def createOrReplaceDDL(table: String, select: String): String =
    if dbType.supportCreateOrReplace then
      s"create or replace table ${quoted(table)} as\n${select}"
    else
      execute(s"drop table if exists ${quoted(table)}")
      s"create table ${quoted(table)} as\n${select}"

  override def createTableAs(table: String, query: Relation, hooks: StatementHooks)(using
      Context
  ): Unit =
    val sql = GenSQL.generateSQLFromRelation(query, addHeader = false).sql
    val ddl = createOrReplaceDDL(table, sql)
    debug(summon[Context].hideSecrets(s"Materializing ${table}:\n${ddl}"))
    executeCancellable(ddl, hooks)

  override def save(save: Save, hooks: StatementHooks)(using ctx: Context): Unit =
    val statements = GenSQL.generateSaveSQL(save, ctx, Some(queryColumns(_, hooks)))
    hooks.beforeSave()
    statements.foreach { stmt =>
      debug(ctx.hideSecrets(s"Saving:\n${stmt}"))
      executeCancellable(stmt, hooks)
    }

  override def dropTable(table: String): Unit = execute(s"drop table if exists ${quoted(table)}")

  private def sqlTypeOf(t: DataType): String =
    t match
      case DataType.IntType =>
        "integer"
      case DataType.LongType =>
        "bigint"
      case t: DataType.TimestampType if t.withTimeZone && dbType != DBType.Hive =>
        "timestamp with time zone"
      case _: DataType.TimestampType =>
        "timestamp"
      case _ =>
        "varchar"

  override def replaceTableWithRows(
      table: String,
      columns: List[(String, DataType)],
      rows: List[List[Any]]
  )(using Context): Unit =
    def lit(v: Any): String =
      v match
        case null =>
          "null"
        case n: (Int | Long) =>
          n.toString
        case other =>
          dbType.stringLiteral(other.toString)
    // Quoted: names such as state and error are reserved words on some engines
    val names = columns.map((n, _) => s"\"${n}\"")
    // An empty table still produces the schema
    val values =
      if rows.isEmpty then
        List(names.map(_ => "null").mkString("(", ", ", ")"))
      else
        rows.map(_.map(lit).mkString("(", ", ", ")"))
    val emptyFilter =
      if rows.isEmpty then
        "\nwhere 1 = 0"
      else
        ""
    // Built without stripMargin: values may contain margin characters
    val select = List(
      "select " +
        names
          .zip(columns)
          .map { case (n, (_, t)) =>
            s"cast(${n} as ${sqlTypeOf(t)}) as ${n}"
          }
          .mkString(", "),
      s"from (values\n  ${values.mkString(",\n  ")}\n) as t(${names.mkString(", ")})${emptyFilter}"
    ).mkString("\n")
    execute(createOrReplaceDDL(table, select))

  end replaceTableWithRows

  override def rowCount(table: String): Option[Long] = countRowsOf(quoted(table))

  // `save to` quotes only a name that needs it, as some engines store the others in upper case
  override def savedRowCount(target: String): Option[Long] = countRowsOf(
    dbType.qualifiedName(target)
  )

  private def countRowsOf(relation: String): Option[Long] =
    dbType match
      // These engines answer count(*) of a table from its metadata
      case DBType.DuckDB | DBType.Snowflake =>
        queryJsonRows(s"""select count(*) as "n" from ${relation}""")
          .headOption
          .flatMap { row =>
            JSON.parse(row) match
              case o: JSONObject =>
                o.get("n").flatMap(_.toJSON.toLongOption)
              case _ =>
                None
          }
      case _ =>
        // A count could scan the whole table on other engines (e.g. Trino, Hive)
        None

  override def hasRows(query: Relation)(using Context): Boolean =
    val sql  = GenSQL.generateSQLFromRelation(query, addHeader = false).sql
    val poll = s"""select 1 from (\n${sql}\n) as "__wv_sensor" limit 1"""
    debug(summon[Context].hideSecrets(s"Sensor poll:\n${poll}"))
    queryJsonRows(poll).nonEmpty

  override def rowValues(table: String, columns: List[String])(using
      Context
  ): List[List[Option[String]]] = queryJsonRows(
    s"""select ${columns.map(c => s"\"${c}\"").mkString(", ")} from ${quoted(table)}"""
  ).map { row =>
    val json = JSON.parse(row)
    columns.map { column =>
      json match
        case o: JSONObject =>
          o.get(column) match
            case Some(JSONString(s)) =>
              Some(s)
            case Some(_: JSONNull) | None =>
              None
            case Some(other) =>
              Some(other.toJSON)
        case _ =>
          None
    }
  }

  override def tableExists(table: String): Boolean =
    try
      execute(s"select 1 from ${dbType.qualifiedName(table)} limit 0")
      true
    catch
      case NonFatal(e) =>
        debug(s"${table} is not readable: ${e.getMessage}")
        false

  // `append to t` writes the default schema's t, and `save to t` that of the engine's session
  override def targetExists(target: String)(using ctx: Context): Boolean =
    val names =
      TableBindings.declarationFor(target).flatMap(_.boundName).map(_.fullName) match
        case Some(bound) =>
          List(bound)
        case None if target.contains('.') =>
          List(target)
        case None =>
          List(target, s"${ctx.defaultSchema}.${target}")
    names.exists { name =>
      try
        execute(s"select 1 from ${dbType.qualifiedName(name)} limit 0")
        true
      catch
        case NonFatal(e) if SqlStageEngine.isMissing(e) =>
          // A view whose own tables are missing fails in the same way
          isListed(name)
    }

  // Whether the engine lists a table or view of this name, readable or not
  private def isListed(name: String): Boolean =
    def text(part: String) = dbType.stringLiteral(part.stripPrefix("\"").stripSuffix("\""))
    val parts              = name.split("\\.").toList
    val schema             =
      parts.dropRight(1).lastOption match
        case Some(s) =>
          text(s)
        case None if dbType == DBType.Trino =>
          "current_schema"
        case None =>
          "current_schema()"
    val catalog = parts.dropRight(2).map(p => s"${dbType.namePart(p)}.").mkString
    try
      queryJsonRows(s"""select 1 as "n" from ${catalog}information_schema.tables
           |where lower(table_name) = lower(${text(parts.last)})
           |and lower(table_schema) = lower(${schema}) limit 1""".stripMargin).nonEmpty
    catch
      case NonFatal(e) if SqlStageEngine.isMissing(e) =>
        false

end SqlStageEngine

private[runner] object SqlStageEngine:
  // Not any "not found", which may be of a host or an HTTP path
  private val missing =
    "(?is)does not exist|\\b(table|view|schema|catalog)\\b.*not found|not found: (table|dataset)".r

  /** Whether a statement failed because a table, or its schema or catalog, doesn't exist */
  def isMissing(e: Throwable): Boolean = Iterator
    .iterate(e)(_.getCause)
    .takeWhile(_ != null)
    .take(10)
    .flatMap(t => Option(t.getMessage))
    .exists(missing.findFirstIn(_).isDefined)

/**
  * Stages as Wvlet plans on the in-process wvlet engine. Statements run one at a time on the
  * session, and can't be cancelled mid-statement
  */
private[runner] class WvletStageEngine(session: WvletEngineSession) extends FlowStageEngine:

  override def dbType: DBType = DBType.Wvlet

  // Parallel stages share one session; its catalog and writer aren't made for concurrent writes
  private def locked[A](body: => A): A = StatementClock.locked(session.lock)(body)

  // A no-op handle keeps the attempt counted as alive while the statement runs
  private def withHooks[A](hooks: StatementHooks)(body: => A): A =
    hooks.register(() => ())
    try body
    finally hooks.deregister()

  private def tableRef(table: String): Relation = TableRef(
    DoubleQuotedIdentifier(table, Span.NoSpan),
    Span.NoSpan
  )

  override def createTableAs(table: String, query: Relation, hooks: StatementHooks)(using
      Context
  ): Unit = locked(
    withHooks(hooks)(session.scratch(session.createTableAs(table, query, hooks.request)))
  )

  override def save(save: Save, hooks: StatementHooks)(using Context): Unit = locked(
    withHooks(hooks) {
      hooks.beforeSave()
      session.save(save, hooks.request)
    }
  )

  override def supportsRequests: Boolean = session.hasLogStore

  override def hasCommitted(table: String, request: String): Boolean =
    session.committedRequest(table, request).isDefined

  override def dropTable(table: String): Unit = locked(session.scratch(session.dropTable(table)))

  override def replaceTableWithRows(
      table: String,
      columns: List[(String, DataType)],
      rows: List[List[Any]]
  )(using Context): Unit = locked(
    session.scratch(session.replaceTableWithRows(table, columns, rows))
  )

  override def query(query: Relation, rowLimit: Int)(using Context): TableRows = locked(
    session.execute(query, rowLimit)
  )

  override def hasRows(query: Relation)(using Context): Boolean = locked(
    session.execute(query, rowLimit = 1).rows.nonEmpty
  )

  override def rowValues(table: String, columns: List[String])(using
      Context
  ): List[List[Option[String]]] = locked(
    session
      .execute(tableRef(table), rowLimit = Int.MaxValue)
      .rows
      .map(row => columns.map(c => row.get(c).flatMap(Option(_)).map(_.toString)))
      .toList
  )

  override def tableExists(table: String): Boolean = locked(session.hasTable(table))

  override def targetExists(target: String)(using Context): Boolean = locked(
    session.hasTableNow(target)
  )

  // Without the session lock: the catalog guards its own lookups, and waiting for another stage's
  // statement here would delay a finished stage, possibly past its timeout
  override def rowCount(table: String): Option[Long] = session.rowCount(table)

  override def activationSource(using ctx: Context): ActivationSource =
    new ActivationSource:
      // The same JSON codec as SQL engines use, so sinks get the same rows on every
      // engine
      override def jsonRows(table: String, limit: Int): List[String] =
        val codec = summon[Weaver[ListMap[String, Any]]]
        locked(session.execute(tableRef(table), rowLimit = limit))
          .rows
          .map(row => codec.toJson(row))
          .toList

      override def exportToFile(table: String, path: String, format: String): Unit = locked(
        session.exportToFile(table, path, FlowStageEngine.fileWriterOptions(format))
      )

end WvletStageEngine
