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
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.CancellableStatement
import wvlet.lang.connector.Connector
import wvlet.lang.connector.DBConnector
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.expr.DoubleQuotedIdentifier
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.Save
import wvlet.lang.model.plan.TableRef
import wvlet.lang.runner.connector.LocalFileExport
import wvlet.lang.runner.connector.RemoteEstimate
import wvlet.lang.runner.connector.RemoteFragmentSource
import wvlet.lang.runner.connector.SourceTableStaging
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.log.LogSupport
import wvlet.uni.weaver.Weaver
import wvlet.uni.weaver.codec.PrimitiveWeaver.given

import scala.collection.immutable.ListMap
import scala.util.Using
import scala.util.control.NonFatal

/**
  * Hooks registering the running statement of a stage attempt, so that the scheduler can cancel it
  * on a timeout and count it as alive for heartbeats
  */
private[runner] case class StatementHooks(
    register: CancellableStatement => Unit,
    deregister: () => Unit
)

/**
  * The engine a flow stage runs on: the operations [[FlowExecutor]] needs to materialize stage
  * results, independent of whether the engine runs SQL text (a [[DBConnector]]) or Wvlet plans (the
  * in-process wvlet engine)
  */
private[runner] trait FlowStageEngine:
  def dbType: DBType

  /** Read access to this engine's tables, for activation sinks */
  def activationSource(using Context): ActivationSource

  /** Create or replace the table with the rows of the query */
  def createTableAs(table: String, query: Relation, hooks: StatementHooks)(using Context): Unit

  /** Run a save statement (`save to`, `append to`, `save as view`, ...) */
  def save(save: Save, hooks: StatementHooks)(using Context): Unit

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
    * The rows of the table when the engine can tell them without scanning it (table metadata), or
    * None. Flow runs record it as the stage's row count
    */
  def rowCount(table: String): Option[Long]

  /** As [[rowCount]], of the table that a `save to` statement names */
  def savedRowCount(target: String): Option[Long] = rowCount(target)

  /**
    * Make the table `qualifiedName` of another connector readable as `stagingTable` on this engine,
    * with the compile-time columns `schemaFields`: a copy, or a table read from the connector when
    * scanned. Returns the number of rows when known
    */
  def stageForeignTable(
      source: Connector,
      qualifiedName: List[String],
      stagingTable: String,
      schemaFields: Seq[NamedType],
      engineName: String
  ): Option[Long]

  /**
    * Register `sql`, a part of a stage's query that runs on the connector `source`, as
    * `stagingTable`, read from the connector when the stage scans it. Only the wvlet engine reads
    * parts; SQL engines copy whole tables with [[stageForeignTable]]. `parquet` reads DuckDB parts
    * through a temporary Parquet file
    */
  def stageRemotePart(
      source: DBConnector,
      stagingTable: String,
      sql: String,
      fields: Seq[NamedType],
      estimate: () => RemoteEstimate,
      parquet: Boolean
  ): Unit =
    throw StatusCode.NOT_IMPLEMENTED.newException(s"Stages on ${dbType} can't read remote parts")

end FlowStageEngine

private[runner] object FlowStageEngine:

  /**
    * The stage engine of a connector: SQL for a [[DBConnector]], plans for the in-process wvlet
    * engine. Other connectors (e.g. Slack) cannot run stages
    */
  def of(connector: Connector): FlowStageEngine =
    connector match
      case db: DBConnector =>
        SqlStageEngine(db)
      case w: WvletEngineConnector =>
        WvletStageEngine(w)
      case other =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Connector '${other.name}' (${other
                .connectorType}) is not a SQL engine and cannot run a stage"
          )

  /** Whether stages can run on the connector (a SQL engine or the in-process wvlet engine) */
  def canRunStages(connector: Connector): Boolean =
    connector match
      case _: DBConnector | _: WvletEngineConnector =>
        true
      case _ =>
        false

  /** File writer options of an `activate('file')` format */
  private[runner] def fileWriterOptions(format: String): Map[String, Any] =
    format match
      case "csv" =>
        Map("format" -> "csv", "header" -> true)
      case other =>
        Map("format" -> other)

end FlowStageEngine

/** Stages as SQL statements on a [[DBConnector]] */
private[runner] class SqlStageEngine(db: DBConnector) extends FlowStageEngine with LogSupport:
  override def dbType: DBType = db.dbType

  override def activationSource(using Context): ActivationSource = SqlActivationSource(db)

  private def quoted(table: String): String = s""""${table}""""

  // Engines without `create or replace table` (e.g. Trino) get an explicit drop first
  private def createOrReplaceDDL(table: String, select: String): String =
    if db.dbType.supportCreateOrReplace then
      s"create or replace table ${quoted(table)} as\n${select}"
    else
      db.execute(s"drop table if exists ${quoted(table)}")
      s"create table ${quoted(table)} as\n${select}"

  override def createTableAs(table: String, query: Relation, hooks: StatementHooks)(using
      Context
  ): Unit =
    val sql = GenSQL.generateSQLFromRelation(query, addHeader = false).sql
    val ddl = createOrReplaceDDL(table, sql)
    debug(s"Materializing ${table}:\n${ddl}")
    db.executeCancellable(ddl, hooks.register, hooks.deregister)

  override def save(save: Save, hooks: StatementHooks)(using ctx: Context): Unit = GenSQL
    .generateSaveSQL(
      save,
      ctx,
      Some(db.queryColumnsCancellable(_, hooks.register, hooks.deregister))
    )
    .foreach { stmt =>
      debug(s"Saving:\n${stmt}")
      db.executeCancellable(stmt, hooks.register, hooks.deregister)
    }

  override def dropTable(table: String): Unit = db.execute(s"drop table if exists ${quoted(table)}")

  private def sqlTypeOf(t: DataType): String =
    t match
      case DataType.IntType =>
        "integer"
      case DataType.LongType =>
        "bigint"
      case t: DataType.TimestampType if t.withTimeZone && db.dbType != DBType.Hive =>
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
          s"'${other.toString.replace("'", "''")}'"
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
    db.execute(createOrReplaceDDL(table, select))

  end replaceTableWithRows

  override def rowCount(table: String): Option[Long] = countRowsOf(quoted(table))

  // `save to` writes the name without quotes, which some engines store in upper case
  override def savedRowCount(target: String): Option[Long] = countRowsOf(target)

  private def countRowsOf(relation: String): Option[Long] =
    db.dbType match
      // These engines answer count(*) of a table from its metadata
      case DBType.DuckDB | DBType.Snowflake =>
        db.queryJsonRows(s"""select count(*) as "n" from ${relation}""")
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

  override def query(query: Relation, rowLimit: Int)(using ctx: Context): TableRows =
    val sql = GenSQL.generateSQLFromRelation(query, addHeader = false).sql
    SqlTableRows.query(db, sql, rowLimit)(using ctx.queryProgressMonitor)

  override def hasRows(query: Relation)(using Context): Boolean =
    val sql  = GenSQL.generateSQLFromRelation(query, addHeader = false).sql
    val poll = s"""select 1 from (\n${sql}\n) as "__wv_sensor" limit 1"""
    debug(s"Sensor poll:\n${poll}")
    db.queryJsonRows(poll).nonEmpty

  override def rowValues(table: String, columns: List[String])(using
      Context
  ): List[List[Option[String]]] = db
    .queryJsonRows(
      s"""select ${columns.map(c => s"\"${c}\"").mkString(", ")} from ${quoted(table)}"""
    )
    .map { row =>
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
      db.execute(s"select 1 from ${table} limit 0")
      true
    catch
      case NonFatal(e) =>
        debug(s"${table} is not readable: ${e.getMessage}")
        false

  override def stageForeignTable(
      source: Connector,
      qualifiedName: List[String],
      stagingTable: String,
      schemaFields: Seq[NamedType],
      engineName: String
  ): Option[Long] = Some(
    SourceTableStaging.stageTable(source, qualifiedName, db, engineName, stagingTable, schemaFields)
  )

end SqlStageEngine

/** Tables of a SQL engine, read with SQL */
private[runner] class SqlActivationSource(db: DBConnector) extends ActivationSource:
  override def sqlConnector: Option[DBConnector] = Some(db)

  override def jsonRows(table: String, limit: Int): List[String] = db.queryJsonRows(
    s"""select * from "${table}" limit ${limit}"""
  )

  // Engines with native `COPY TO` (DuckDB) write the file directly; others (e.g. Trino) stream
  // the rows page by page into the wvlet engine's file writers
  override def exportToFile(table: String, path: String, format: String): Unit =
    if db.dbType.supportSaveAsFile then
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
      val escapedPath = path.replaceAll("'", "''")
      db.withSession { conn =>
        Using.resource(conn.createStatement()) { stmt =>
          stmt.execute(s"""copy (select * from "${table}") to '${escapedPath}' ${formatClause}""")
        }
      }
    else
      given QueryProgressMonitor = QueryProgressMonitor.noOp
      LocalFileExport.write(
        db,
        s"""select * from "${table}"""",
        path,
        FlowStageEngine.fileWriterOptions(format)
      )

end SqlActivationSource

/**
  * Stages as Wvlet plans on the in-process wvlet engine. Statements run one at a time on the
  * session, and can't be cancelled mid-statement
  */
private[runner] class WvletStageEngine(engineConnector: WvletEngineConnector)
    extends FlowStageEngine:
  private def session: WvletEngineSession = engineConnector.session

  override def dbType: DBType = DBType.Wvlet

  // Parallel stages share one session; its catalog and writer aren't made for concurrent writes
  private def locked[A](body: => A): A = session.synchronized(body)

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
  ): Unit = locked(withHooks(hooks)(session.scratch(session.createTableAs(table, query))))

  override def save(save: Save, hooks: StatementHooks)(using Context): Unit = locked(
    withHooks(hooks)(session.save(save))
  )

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

  // Without the session lock: the catalog guards its own lookups, and waiting for another stage's
  // statement here would delay a finished stage, possibly past its timeout
  override def rowCount(table: String): Option[Long] = session.rowCount(table)

  override def stageForeignTable(
      source: Connector,
      qualifiedName: List[String],
      stagingTable: String,
      schemaFields: Seq[NamedType],
      engineName: String
  ): Option[Long] =
    // Not locked: registering the staged table locks the session by itself
    SourceTableStaging.stageTableOnEngine(
      source,
      qualifiedName,
      session,
      stagingTable,
      schemaFields
    )

  override def stageRemotePart(
      source: DBConnector,
      stagingTable: String,
      sql: String,
      fields: Seq[NamedType],
      estimate: () => RemoteEstimate,
      parquet: Boolean
  ): Unit = session.registerTemporary(
    RemoteFragmentSource.ofSQL(source, stagingTable, sql, fields, budget = None, estimate, parquet)
  )

  override def activationSource(using ctx: Context): ActivationSource =
    new ActivationSource:
      override def sqlConnector: Option[DBConnector] = None

      // The same JSON codec as DBConnector.queryJsonRows, so sinks get the same rows on every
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
