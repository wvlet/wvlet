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
package wvlet.lang.connector.hive

import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableColumn
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.Catalog.TableSchema
import wvlet.lang.catalog.SQLFunction
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.connector.JdbcDriver
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.CancellableStatement
import wvlet.lang.connector.DBConnection
import wvlet.lang.connector.DBConnector
import wvlet.lang.model.DataType
import wvlet.uni.control.Control.withResource
import wvlet.uni.log.LogSupport

import java.sql.ResultSet
import java.sql.SQLException
import java.sql.Statement
import java.util.Properties
import scala.util.Try

/**
  * Connection settings of HiveServer2
  *
  * @param catalog
  *   the name of Hive's only catalog in Wvlet. Hive's SQL has no name for it
  * @param driverOptions
  *   variables of the JDBC URL, such as `ssl`, `transportMode`, or `principal`
  * @param session
  *   Hive settings of each session, such as `hive.execution.engine`
  */
case class HiveConfig(
    host: String,
    port: Int = HiveConfig.DefaultPort,
    catalog: String = "hive",
    schema: String = "default",
    user: Option[String] = None,
    password: Option[String] = None,
    driverOptions: Map[String, String] = Map.empty,
    session: Map[String, String] = Map.empty
):
  def withHost(host: String): HiveConfig                          = copy(host = host)
  def withPort(port: Int): HiveConfig                             = copy(port = port)
  def withCatalog(catalog: String): HiveConfig                    = copy(catalog = catalog)
  def withSchema(schema: String): HiveConfig                      = copy(schema = schema)
  def withUser(user: String): HiveConfig                          = copy(user = Some(user))
  def noUser(): HiveConfig                                        = copy(user = None)
  def withPassword(password: String): HiveConfig                  = copy(password = Some(password))
  def noPassword(): HiveConfig                                    = copy(password = None)
  def withDriverOptions(options: Map[String, String]): HiveConfig = copy(driverOptions = options)
  def withSession(session: Map[String, String]): HiveConfig       = copy(session = session)

  /** The URL holds the driver's options, which can be secrets: see [[hideSecrets]] */
  def jdbcUrl: String =
    val options = driverOptions
      .toSeq
      .sorted
      .map { (k, v) =>
        // The driver has no escapes for these characters, which would start another setting
        if s"${k}${v}".exists(c => ";?#".contains(c)) || k.contains('=') then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"The Hive driver option '${k}' can't contain ';', '?', or '#'")
        s";${k}=${v}"
      }
    if schema.exists(c => ";?#/".contains(c)) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid schema name for Hive: '${schema}'")
    s"jdbc:hive2://${host}:${port}/${schema}${options.mkString}"

  /** `message` without the values of options such as `trustStorePassword` */
  def hideSecrets(message: String): String = (
    password.toSeq ++
      driverOptions.collect {
        case (k, v) if HiveConfig.secretOption.findFirstIn(k).isDefined =>
          v
      }
  ).filter(_.nonEmpty).sortBy(-_.length).foldLeft(message)(_.replace(_, "***"))

  def jdbcProperties: Properties =
    val p = Properties()
    user.foreach(p.setProperty("user", _))
    password.foreach(p.setProperty("password", _))
    (HiveConfig.DefaultSession ++ session).foreach((k, v) => p.setProperty(s"hiveconf:${k}", v))
    p

end HiveConfig

object HiveConfig:
  val DefaultPort: Int = 10000

  private val secretOption = "(?i)password|pwd|secret|token|jwt|cookie|credential".r

  val DefaultSession: Map[String, String] = Map(
    // Names the columns of `select * from t` as in the table, not `t.id`
    "hive.resultset.use.unique.column.names" -> "false",
    // Reads `group by 1` as the first column, as the other engines do
    "hive.groupby.position.alias" -> "true",
    // Writes the counters that HiveQueryLog reads to the log of a query
    "hive.tez.exec.print.summary" -> "true",
    // Hive 4.2 returns wrong rows for `sum(<expression of another window's result>) over (order by
    // ...)` when it vectorizes window functions
    "hive.vectorized.execution.ptf.enabled" -> "false"
  )

/**
  * Runs queries on Hive through HiveServer2 and its JDBC driver, which users install.
  *
  * Statements share one HiveServer2 session, as opening one takes longer than a small query.
  * [[newSession]] opens others for work that runs at the same time
  */
class HiveConnector(val config: HiveConfig, workEnv: WorkEnv)
    extends DBConnector(DBType.Hive, workEnv)
    with LogSupport:

  override def sharedCatalogKey: Option[String] = Some(
    s"${config.user.getOrElse("")}@${config.host}:${config.port}"
  )

  override def defaultCatalogName: Option[String] = Some(config.catalog)

  private var shared: Option[DBConnection] = None
  private var lastUsedNanos                = 0L
  private var statementsRunning            = 0
  // After a failure, which may mean that the server dropped the session
  private var needsCheck = false

  private[connector] override def newConnection: DBConnection =
    try
      DBConnection(JdbcDriver.hive.connect(config.jdbcUrl, config.jdbcProperties))
    catch
      case e: SQLException =>
        // The driver puts the URL in its messages, also in those of the causes
        throw SQLException(config.hideSecrets(s"${e.getMessage}"), e.getSQLState, e.getErrorCode)

  // HiveServer2 drops idle sessions, and all of them when it restarts
  private def sharedConnection: DBConnection = synchronized {
    val now = System.nanoTime()
    shared = shared.filter { c =>
      val alive =
        !c.jdbcConnection.isClosed && (
          // The check would close the session under a statement that runs
          statementsRunning > 0 ||
            !needsCheck && now - lastUsedNanos < HiveConnector.CheckAfterIdleNanos ||
            Try(c.jdbcConnection.isValid(HiveConnector.CheckTimeoutSeconds)).getOrElse(false)
        )
      if !alive then
        Try(c.close())
      alive
    }
    val c = shared.getOrElse(newConnection)
    shared = Some(c)
    if statementsRunning == 0 then
      needsCheck = false
    statementsRunning += 1
    c
  }

  override protected def withConnection[U](body: DBConnection => U): U =
    val c         = sharedConnection
    var succeeded = false
    try
      val result = body(c)
      succeeded = true
      result
    finally
      synchronized {
        statementsRunning -= 1
        lastUsedNanos = System.nanoTime()
        if !succeeded then
          needsCheck = true
      }

  override def close(): Unit = synchronized {
    shared.foreach(c => Try(c.close()))
    shared = None
  }

  def withConfig(newConfig: HiveConfig): HiveConnector = HiveConnector(newConfig, workEnv)

  override def runQuery[U](
      sql: String
  )(handler: ResultSet => U)(using monitor: QueryProgressMonitor): U = withStatement { stmt =>
    try
      monitor.newQuery(sql)
      withResource(measured(stmt)(stmt.executeQuery(sql)))(handler)
    finally
      monitor.close()
  }

  override def execute(sql: String)(using monitor: QueryProgressMonitor): Boolean =
    HiveConnector.checkVisible(sql)
    withStatement { stmt =>
      try
        monitor.newQuery(sql)
        measured(stmt)(stmt.execute(sql))
      finally
        monitor.close()
    }

  override def executeUpdate(sql: String)(using monitor: QueryProgressMonitor): Int =
    HiveConnector.checkVisible(sql)
    super.executeUpdate(sql)

  private[lang] override def executeCancellable(
      sql: String,
      register: CancellableStatement => Unit,
      deregister: () => Unit
  ): Unit =
    HiveConnector.checkVisible(sql)
    super.executeCancellable(sql, register, deregister)

  /** Runs a statement, then reports what Hive's log says of its time and tasks */
  private def measured[U](stmt: Statement)(run: => U)(using monitor: QueryProgressMonitor): U =
    val start  = System.nanoTime()
    val result = run
    val millis = (System.nanoTime() - start) / 1000000
    monitor.reportProgress(HiveQueryLog.statsOf(HiveConnector.logOf(stmt), millis))
    result

  // -------- Metadata: Hive has no information_schema unless an admin creates it ---------------

  private def meta[U](read: java.sql.DatabaseMetaData => ResultSet)(row: ResultSet => U): List[U] =
    withConnection { conn =>
      withResource(read(conn.getMetaData())) { rs =>
        Iterator.continually(rs).takeWhile(_.next()).map(row).toList
      }
    }

  private def isOwn(catalog: String): Boolean = catalog.equalsIgnoreCase(config.catalog)

  /** `_` and `%` match any text in the driver's lookups, which have no escapes */
  private def same(a: String, b: String): Boolean = a.equalsIgnoreCase(b)

  override def getCatalogNames: List[String] = List(config.catalog)

  override def listSchemas(catalog: String): List[TableSchema] =
    if !isOwn(catalog) then
      Nil
    else
      meta(_.getSchemas())(rs => TableSchema(Some(catalog), rs.getString("TABLE_SCHEM")))

  override def getSchema(catalog: String, schema: String): Option[TableSchema] = listSchemas(
    catalog
  ).find(s => same(s.name, schema))

  override def listTables(catalog: String, schema: String): List[TableName] =
    if !isOwn(catalog) then
      Nil
    else
      meta(_.getTables(null, schema, "%", null)) { rs =>
        rs.getString("TABLE_SCHEM") -> rs.getString("TABLE_NAME")
      }.collect {
        case (s, t) if same(s, schema) =>
          TableName(Some(catalog), Some(s), t)
      }

  override def listTableDefs(catalog: String, schema: String): List[Catalog.TableDef] = tableDefs(
    catalog,
    schema,
    None
  )

  override def getTableDef(
      catalog: String,
      schema: String,
      table: String
  ): Option[Catalog.TableDef] = tableDefs(catalog, schema, Some(table)).headOption

  private def tableDefs(
      catalog: String,
      schema: String,
      table: Option[String]
  ): List[Catalog.TableDef] =
    if !isOwn(catalog) then
      Nil
    else
      meta(_.getColumns(null, schema, table.getOrElse("%"), "%")) { rs =>
        (
          rs.getString("TABLE_SCHEM"),
          rs.getString("TABLE_NAME"),
          rs.getInt("ORDINAL_POSITION"),
          TableColumn(
            rs.getString("COLUMN_NAME"),
            HiveTypes.columnType(
              rs.getString("TYPE_NAME"),
              rs.getInt("COLUMN_SIZE"),
              rs.getInt("DECIMAL_DIGITS")
            )
          )
        )
      }.filter((s, t, _, _) => same(s, schema) && table.forall(same(_, t)))
        .groupBy((s, t, _, _) => (s, t))
        .map { case ((s, t), columns) =>
          Catalog.TableDef(
            TableName(Some(catalog), Some(s), t),
            columns = columns.sortBy(_._3).map(_._4)
          )
        }
        .toList
        .sortBy(_.name)

  override def createSchema(catalog: String, schema: String): TableSchema =
    executeUpdate(s"create schema if not exists ${quoted(schema)}")
    TableSchema(Some(catalog), schema)

  override def dropTable(catalog: String, schema: String, table: String): Unit = executeUpdate(
    s"drop table if exists ${quoted(schema, table)}"
  )

  override def dropSchema(catalog: String, schema: String): Unit = executeUpdate(
    s"drop schema if exists ${quoted(schema)}"
  )

  /** The names of Hive's functions. Hive doesn't tell their types */
  override def listFunctions(catalog: String): List[SQLFunction] =
    runQuery("show functions") { rs =>
      Iterator
        .continually(rs)
        .takeWhile(_.next())
        .map(_.getString(1))
        .map(name =>
          SQLFunction(
            name = name,
            functionType = SQLFunction.FunctionType.SCALAR,
            returnType = DataType.AnyType,
            args = Nil,
            properties = Map.empty
          )
        )
        .toList
    }

end HiveConnector

object HiveConnector extends LogSupport:
  private val createTable =
    """(?is)(?:\s+|--[^\n]*\n)*create\s+(?:(?:external|managed|transactional)\s+)*table\s+(?:if\s+not\s+exists\s+)?((?:`[^`]*`|[^\s(`])+).*"""
      .r

  /**
    * Refuse to create a table that Hive would read as empty: it keeps the table's files in a folder
    * of the table's name, and takes a folder whose name starts with `_` for a hidden one
    */
  private[hive] def checkVisible(sql: String): Unit =
    sql match
      case createTable(name) =>
        if name.split("\\.").last.stripPrefix("`").startsWith("_") then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"Hive can't keep the table ${name}: it reads a table whose name starts with an " +
                "underscore as empty"
            )
      case _ =>

  private val CheckAfterIdleNanos = 60L * 1000 * 1000 * 1000
  private val CheckTimeoutSeconds = 10

  /**
    * The log lines of a finished statement. `HiveStatement.getQueryLog` is called by name, since
    * the driver's classes are in a loader of their own
    */
  private def logOf(stmt: Statement): Seq[String] =
    try
      import scala.jdk.CollectionConverters.*
      stmt
        .getClass
        .getMethod("getQueryLog")
        .invoke(stmt)
        .asInstanceOf[java.util.List[String]]
        .asScala
        .toSeq
    catch
      case e: ReflectiveOperationException =>
        debug(s"No log of a Hive statement: ${e}")
        Nil

end HiveConnector
