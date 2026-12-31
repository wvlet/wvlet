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
package wvlet.lang.connector

import wvlet.uni.control.Control.withResource
import DBConnector.*
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.SQLFunction
import wvlet.lang.catalog.Catalog.TableColumn
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.Catalog.TableSchema
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.QueryCancel
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.connector.SqlConnector
import wvlet.lang.compiler.remote.DuckDBFileAccess
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.DataType
import wvlet.lang.model.RelationType
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.*
import wvlet.lang.api.StatusCode
import wvlet.lang.connector.codec.JDBCCodec
import wvlet.uni.log.LogSupport
import wvlet.uni.weaver.Weaver
import wvlet.uni.weaver.codec.PrimitiveWeaver.given

import java.sql.Connection
import scala.collection.immutable.ListMap
import java.sql.ResultSet
import java.sql.SQLException
import java.sql.SQLWarning
import java.sql.Statement
import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*

object DBConnector:
  private case class JDBCColumn(
      table_catalog: String,
      table_schema: String,
      table_name: String,
      column_name: String,
      ordinal_position: Int,
      is_nullable: String,
      data_type: String
  )

enum QueryScope:
  case Global,
    InQuery,
    InExpr

/**
  * A JDBC connection of a connector. `prepare` runs on each statement it creates, before the
  * statement runs (Snowflake tags it with the query's [[wvlet.lang.compiler.query.QueryAudit]])
  */
case class DBConnection(jdbcConnection: Connection, prepare: Statement => Unit = _ => ())
    extends AutoCloseable:
  def createStatement(): Statement =
    val stmt = jdbcConnection.createStatement()
    prepare(stmt)
    stmt

  def getMetaData(): java.sql.DatabaseMetaData = jdbcConnection.getMetaData()
  def close(): Unit                            = jdbcConnection.close()

trait DBConnector(val dbType: DBType, workEnv: WorkEnv)
    extends Connector
    with SqlEngine
    with LogSupport:
  private var queryScope: QueryScope = QueryScope.Global

  private var connectorName: String = dbType.toString.toLowerCase

  private val catalogs = new ConcurrentHashMap[String, ConnectorCatalog]().asScala

  /** Instance name from the profile's connector config; defaults to the engine type */
  override def name: String = connectorName

  override def connectorType: String = dbType.toString.toLowerCase

  /** Set the instance name from a profile's connector config (called by factories) */
  def withName(newName: String): this.type =
    connectorName = newName
    this

  final override def engine: Option[SqlEngine] = Some(this)

  /**
    * Cross-platform SQL connector view for engines that execute over HTTP instead of JDBC (e.g.
    * Trino). Callers that need raw-row access without a JDBC ResultSet dispatch on this capability
    */
  def sqlConnector: Option[SqlConnector] = None

  /**
    * The catalog to use when neither the command line nor the profile names one. Only engines with
    * a fixed catalog (e.g. DuckDB's in-process `memory`) define it
    */
  def defaultCatalogName: Option[String] = None

  /**
    * The SQL dialect of this engine's functions and types. Differs from [[dbType]] for connectors
    * that run on another engine (e.g. `generic` on DuckDB)
    */
  def functionDialect: DBType = dbType

  /**
    * Tells this connector's server and user from others, when its table lists may be cached in
    * files shared by processes. None for databases that live in this process, whose tables another
    * process can't see
    */
  def sharedCatalogKey: Option[String] = None

  /**
    * Whether rows copied into the current database of this engine leave this machine, as in a
    * warehouse
    */
  def isHostedElsewhere: Boolean = true

  def withQueryScope(scope: QueryScope): this.type =
    queryScope = scope
    this

  private[connector] def newConnection: DBConnection

  override def getCatalog(catalogName: String, defaultSchema: String): Catalog = catalogs
    .getOrElseUpdate(
      catalogName,
      ConnectorCatalog(
        catalogName = catalogName,
        defaultSchema = defaultSchema,
        dbConnector = this,
        workEnv = workEnv
      )
    )

  protected def withConnection[U](body: DBConnection => U): U =
    val conn = newConnection
    try body(conn)
    finally conn.close()

  /**
    * Create a new session that shares the same database state as this connector's primary
    * connection. Unlike `newConnection` (which for in-memory databases opens an independent
    * database), sessions see the same catalogs and tables, so they can be used for concurrent
    * statement execution (e.g. parallel flow stages). The returned connection must be closed by the
    * caller
    */
  private[lang] def newSession: DBConnection = newConnection

  /** Run the body with a dedicated session sharing this connector's database state */
  private[lang] def withSession[U](body: DBConnection => U): U =
    val conn = newSession
    try
      body(conn)
    catch
      case e: SQLException =>
        throw DuckDBFileAccess.deniedError(e).getOrElse(e)
    finally
      conn.close()

  /**
    * Execute a DDL/DML statement on a dedicated session, exposing a cancellation handle while the
    * statement is in flight. The flow executor registers the handle so that stage timeouts and
    * cross-process cancellation can stop the statement server-side; `deregister` runs when the
    * statement finishes (successfully or not). Connectors without JDBC sessions (e.g. Trino over
    * HTTP) override this with their own execution and cancellation mechanism
    */
  private[lang] def executeCancellable(
      sql: String,
      register: CancellableStatement => Unit,
      deregister: () => Unit
  ): Unit = withSession { conn =>
    withResource(conn.createStatement()) { stmt =>
      register(() => stmt.cancel())
      try stmt.execute(sql)
      finally deregister()
    }
  }

  /**
    * Run a query on a dedicated session and serialize each row as a JSON object string. Provides
    * engine-independent row access for activation sinks and notification hooks. Materializes the
    * full result — for unbounded results use [[streamJsonRows]] instead
    */
  private[lang] def queryJsonRows(sql: String): List[String] = streamJsonRows(sql)(_.toList)

  /**
    * Run a query on a dedicated session and process its rows as JSON object strings through a
    * single-pass iterator, without materializing the whole result set. The iterator is only valid
    * inside `body` (it is backed by a live result set or HTTP page stream); return materialized
    * data from `body` if rows must outlive the call. Connectors without JDBC result sets (e.g.
    * Trino over HTTP) override this with their paginated result stream
    */
  private[lang] def streamJsonRows[U](sql: String)(body: Iterator[String] => U): U = withSession {
    conn =>
      withResource(conn.createStatement()) { stmt =>
        QueryCancel.onStop(() => stmt.cancel()) {
          withResource(stmt.executeQuery(sql)) { rs =>
            val rowWeaver = summon[Weaver[ListMap[String, Any]]]
            body(
              JDBCCodec(rs).mapMsgPackMapRows(msgpack =>
                rowWeaver.toJson(rowWeaver.unweave(msgpack))
              )
            )
          }
        }
      }
  }

  protected def withStatement[U](
      body: Statement => U
  )(using queryProgressMonitor: QueryProgressMonitor): U = withConnection: conn =>
    withResource(conn.createStatement()) { stmt =>
      val preWarnings = stmt.getWarnings
      processWarning(stmt.getWarnings())
      val result       = QueryCancel.onStop(() => stmt.cancel())(body(stmt))
      val postWarnings = stmt.getWarnings
      if preWarnings != postWarnings then
        processWarning(stmt.getWarnings())
      result
    }

  def runQuery[U](sql: String)(handler: ResultSet => U)(using
      progressMonitor: QueryProgressMonitor = QueryProgressMonitor.noOp
  ): U = withStatement: stmt =>
    try
      progressMonitor.newQuery(sql)
      withResource(stmt.executeQuery(sql)): rs =>
        handler(rs)
    finally
      progressMonitor.close()

  private def columnsOf(rs: ResultSet): List[String] =
    val md = rs.getMetaData
    (1 to md.getColumnCount).map(md.getColumnLabel).toList

  /** The column names of a query's result, without reading its rows */
  private[lang] def queryColumns(sql: String): List[String] =
    sqlConnector match
      case Some(c) =>
        c.execute(SqlConnector.columnsQuery(sql))(using QueryProgressMonitor.noOp)
          .columns
          .map(_.name.name)
          .toList
      case None =>
        runQuery(SqlConnector.columnsQuery(sql))(columnsOf)

  /** [[queryColumns]] on a session of its own, cancellable as in [[executeCancellable]] */
  private[lang] def queryColumnsCancellable(
      sql: String,
      register: CancellableStatement => Unit,
      deregister: () => Unit
  ): List[String] =
    sqlConnector match
      case Some(c) =>
        withResource(c.submit(SqlConnector.columnsQuery(sql))(using QueryProgressMonitor.noOp)) {
          handle =>
            register(() => handle.cancel())
            try handle.await().columns.map(_.name.name).toList
            finally deregister()
        }
      case None =>
        withSession { conn =>
          withResource(conn.createStatement()) { stmt =>
            register(() => stmt.cancel())
            try withResource(stmt.executeQuery(SqlConnector.columnsQuery(sql)))(columnsOf)
            finally deregister()
          }
        }

  override def executeUpdate(sql: String)(using progressMonitor: QueryProgressMonitor): Int =
    withStatement: stmt =>
      stmt.executeUpdate(sql)

  override def execute(sql: String)(using progressMonitor: QueryProgressMonitor): Boolean =
    withStatement: stmt =>
      try
        progressMonitor.newQuery(sql)
        stmt.execute(sql)
      finally
        progressMonitor.close()

  def processWarning(w: java.sql.SQLWarning): Unit =
    def showWarnings(w: SQLWarning): Unit =
      w match
        case null =>
        case _    =>
          warn(w.getMessage)
          showWarnings(w.getNextWarning)
    showWarnings(w)

  def getCatalogNames: List[String] = withConnection: conn =>
    withResource(conn.getMetaData().getCatalogs()): rs =>
      val catalogs = List.newBuilder[String]
      while rs.next() do
        catalogs += rs.getString("TABLE_CAT")
      catalogs.result()

  private def toTableDef(
      catalog: String,
      schema: String,
      table: String,
      columns: Seq[JDBCColumn]
  ): Catalog.TableDef =
    val fields = columns
      .sortBy(c => c.ordinal_position)
      .map { c =>
        TableColumn(c.column_name, DataType.parse(c.data_type))
      }
    Catalog.TableDef(TableName(Some(catalog), Some(schema), table), columns = fields)

  def listTableDefs(catalog: String, schema: String): List[Catalog.TableDef] =
    val columns = List.newBuilder[JDBCColumn]
    runQuery(
      s"""select table_catalog, table_schema, table_name, column_name, ordinal_position, column_default, is_nullable, data_type
             |from information_schema.columns
             |where table_catalog = ${dbType.stringLiteral(catalog)} and table_schema = ${dbType
          .stringLiteral(schema)}""".stripMargin
    ): rs =>
      while rs.next() do
        columns +=
          JDBCColumn(
            table_catalog = rs.getString("table_catalog"),
            table_schema = rs.getString("table_schema"),
            table_name = rs.getString("table_name"),
            column_name = rs.getString("column_name"),
            ordinal_position = rs.getInt("ordinal_position"),
            is_nullable = rs.getString("is_nullable"),
            data_type = rs.getString("data_type").toLowerCase
          )

    val schemas = columns
      .result()
      .groupBy(c => (c.table_catalog, c.table_schema, c.table_name))
      .map { case ((catalog, schema, table), cols) =>
        toTableDef(catalog, schema, table, cols)
      }

    schemas.toList

  end listTableDefs

  def getTableDef(catalog: String, schema: String, table: String): Option[Catalog.TableDef] =
    val columns = List.newBuilder[JDBCColumn]
    runQuery(
      s"""select table_catalog, table_schema, table_name, column_name, ordinal_position, column_default, is_nullable, data_type
             |from information_schema.columns
             |where table_catalog = ${dbType.stringLiteral(catalog)} and table_schema = ${dbType
          .stringLiteral(schema)} and table_name = ${dbType.stringLiteral(table)}
             |""".stripMargin
    ): rs =>
      while rs.next() do
        columns +=
          JDBCColumn(
            table_catalog = rs.getString("table_catalog"),
            table_schema = rs.getString("table_schema"),
            table_name = rs.getString("table_name"),
            column_name = rs.getString("column_name"),
            ordinal_position = rs.getInt("ordinal_position"),
            is_nullable = rs.getString("is_nullable"),
            data_type = rs.getString("data_type").toLowerCase
          )

    val schemas = columns
      .result()
      .groupBy(c => (c.table_catalog, c.table_schema, c.table_name))
      .map { case ((catalog, schema, table), cols) =>
        toTableDef(catalog, schema, table, cols)
      }

    schemas.headOption

  end getTableDef

  def listTables(catalog: String, schema: String): List[TableName] =
    val foundTables = List.newBuilder[TableName]
    runQuery(
      s"""select * from information_schema.tables
             |where table_catalog = ${dbType.stringLiteral(catalog)} and table_schema = ${dbType
          .stringLiteral(schema)}""".stripMargin
    ) { rs =>
      while rs.next() do
        foundTables +=
          TableName(
            catalog = Option(rs.getString("table_catalog")),
            schema = Option(rs.getString("table_schema")),
            name = rs.getString("table_name")
          )
    }
    foundTables.result()

  def listSchemaNames(catalog: String): List[String] = listSchemas(catalog).map(_.name)

  def listSchemas(catalog: String): List[TableSchema] =
    val foundSchemas = List.newBuilder[TableSchema]
    runQuery(
      s"""select schema_name from information_schema.schemata where catalog_name = ${dbType
          .stringLiteral(catalog)}"""
    ) { rs =>
      while rs.next() do
        foundSchemas += TableSchema(catalog = Some(catalog), name = rs.getString(1))
    }
    foundSchemas.result()

  def getSchema(catalog: String, schema: String): Option[TableSchema] =
    val foundSchemas = Seq.newBuilder[TableSchema]
    runQuery(
      s"""select * from information_schema.schemata
             |where catalog_name = ${dbType.stringLiteral(catalog)} and schema_name = ${dbType
          .stringLiteral(schema)}
             |""".stripMargin
    ) { rs =>
      while rs.next() do
        foundSchemas += TableSchema(catalog = Some(catalog), name = rs.getString("schema_name"))
    }

    foundSchemas.result().headOption

  /** The parts of a name, with quotes on those that need them */
  protected def quoted(parts: String*): String = parts.map(dbType.namePart).mkString(".")

  def createSchema(catalog: String, schema: String): TableSchema =
    executeUpdate(s"create schema if not exists ${quoted(catalog, schema)}")
    TableSchema(Some(catalog), schema)

  def dropTable(catalog: String, schema: String, table: String): Unit = executeUpdate(
    s"drop table if exists ${quoted(catalog, schema, table)}"
  )

  def dropSchema(catalog: String, schema: String): Unit = executeUpdate(
    s"drop schema if exists ${quoted(catalog, schema)}"
  )

  def listFunctions(catalog: String): List[SQLFunction]

end DBConnector
