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
package wvlet.lang.connector.duckdb

import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.SQLFunction
import wvlet.lang.catalog.SQLFunction.FunctionType
import wvlet.lang.compiler.DBType.DuckDB
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.compiler.analyzer.duckdb.DuckDB as DuckDBFacade
import wvlet.lang.compiler.analyzer.duckdb.DuckDBSqlConnector
import wvlet.lang.compiler.connector.JdbcDriver
import wvlet.lang.compiler.connector.QueryHandle
import wvlet.lang.compiler.connector.SqlConnector
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.remote.DuckDBFileAccess
import wvlet.lang.connector.ThreadUtil
import wvlet.lang.connector.DBConnection
import wvlet.lang.connector.DBConnector
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ElapsedTime
import wvlet.uni.weaver.Weaver
import wvlet.uni.weaver.codec.PrimitiveWeaver.given

import java.lang.reflect.InvocationTargetException
import java.sql.Connection
import java.sql.SQLException
import java.util.concurrent.atomic.AtomicBoolean
import scala.util.Try
import scala.util.Using
import scala.util.control.NonFatal

/**
  * DuckDB connector over an in-memory database, or over the database file `path`. The connection
  * (and the optional TPC-H/TPC-DS demo data) is prepared in a background thread so that the first
  * query only waits for whatever is still outstanding.
  *
  * @param prepareTPCH
  *   load the DuckDB tpch extension and generate the TPC-H tables with `tpchScaleFactor`
  * @param prepareTPCDS
  *   load the DuckDB tpcds extension and generate the TPC-DS tables with `tpcdsScaleFactor`
  * @param path
  *   the database file, created when it doesn't exist. None keeps the tables in memory
  */
class DuckDBConnector(
    workEnv: WorkEnv,
    prepareTPCH: Boolean = false,
    prepareTPCDS: Boolean = false,
    tpchScaleFactor: Double = DuckDBConnector.defaultScaleFactor,
    tpcdsScaleFactor: Double = DuckDBConnector.defaultScaleFactor,
    path: Option[String] = None
) extends DBConnector(DuckDB, workEnv)
    with AutoCloseable
    with LogSupport:

  // We need to reuse the same connection for preserving in-memory tables
  private var conn: DBConnection = null

  @volatile
  private var openFailure: Option[Throwable] = None

  private val initialized = AtomicBoolean(false)
  private val closed      = AtomicBoolean(false)

  // Initialize DuckDB in the background thread as it may take several seconds
  private val initThread = ThreadUtil.runBackgroundTask { () =>
    val nano = System.nanoTime()
    logger.trace("Initializing DuckDB connection")
    // The first connection in a JVM loads the DuckDB native library, which dominates the
    // session start-up time; log each phase separately so a slow first query is attributable
    val opened =
      try
        timed("Opened DuckDB connection")(newConnection)
      catch
        // The driver fails to load its native library with a LinkageError
        case e @ (NonFatal(_) | _: LinkageError) =>
          openFailure = Some(e)
          throw e
    try
      if prepareTPCH then
        timed(s"Loaded TPC-H data (sf=${tpchScaleFactor})")(loadTPCH(opened))
      if prepareTPCDS then
        timed(s"Loaded TPC-DS data (sf=${tpcdsScaleFactor})")(loadTPCDS(opened))
    finally
      // Queries see the connection only once it is locked, so a failed lock fails them
      try
        Using.resource(opened.createStatement()) { stmt =>
          DuckDBFileAccess.lock(sql => stmt.execute(sql))
        }
        conn = opened
      catch
        case NonFatal(e) =>
          logger.error("Failed to lock DuckDB against opening files", e)
          opened.close()

    initialized.set(true)
    logger.trace(s"Finished initializing DuckDB. ${ElapsedTime.nanosSince(nano)}")
  }

  private def timed[A](message: String)(body: => A): A =
    val nano   = System.nanoTime()
    val result = body
    logger.debug(s"${message} in ${ElapsedTime.nanosSince(nano)}")
    result

  private def loadTPCH(conn: DBConnection): Unit =
    Using.resource(conn.createStatement()): stmt =>
      stmt.execute("install tpch")
      stmt.execute("load tpch")
      stmt.execute(s"call dbgen(sf = ${tpchScaleFactor})")

  private def loadTPCDS(conn: DBConnection): Unit =
    Using.resource(conn.createStatement()): stmt =>
      stmt.execute("install tpcds")
      stmt.execute("load tpcds")
      stmt.execute(s"call dsdgen(sf = ${tpcdsScaleFactor})")

  /**
    * Cross-platform [[SqlConnector]] view over this connector's long-lived connection. Unlike the
    * stateless [[DuckDBSqlConnector]], which opens a fresh in-memory DuckDB per submit, every
    * statement here runs through [[withConnection]], so in-memory tables persist across submits —
    * the session state the runner and REPL rely on.
    *
    * DuckDB executes in-process and synchronously, so `submit` returns an already-finished handle
    * and `cancel` is a no-op. Closing the view is also a no-op: the connection lifecycle stays
    * owned by this connector.
    *
    * Deliberately NOT exposed via the [[DBConnector.sqlConnector]] capability: that hook routes
    * `QueryExecutor`'s display path through varchar-coerced cross-platform rows, which would
    * downgrade DuckDB's typed JDBC results to strings (breaking typed `test _.rows` spec assertions
    * and typed web-UI values). Callers that want the cross-platform surface use this accessor
    * explicitly.
    */
  lazy val asSqlConnector: SqlConnector =
    new SqlConnector:
      override def submit(sql: String)(using QueryProgressMonitor): QueryHandle =
        val result = withConnection { conn =>
          Using.resource(conn.createStatement()) { stmt =>
            DuckDBFacade.executeStatement(stmt, sql)
          }
        }
        DuckDBSqlConnector.completedHandle(result)

      override def close(): Unit = ()

  override private[connector] def newConnection: DBConnection =
    // For in-memory DuckDB, the connection will be created only once
    DBConnection(JdbcDriver.duckdb.connect(s"jdbc:duckdb:${path.getOrElse("")}"))

  // DuckDB names the catalog of a file after it, and the one in memory `memory`
  override lazy val defaultCatalogName: Option[String] =
    if path.isEmpty then
      Some("memory")
    else
      runQuery("select current_database()") { rs =>
        Option.when(rs.next())(rs.getString(1))
      }

  // Asks DuckDB, as a statement may have attached another database and switched to it
  override def isHostedElsewhere: Boolean =
    path.exists(DuckDBConnector.isRemotePath) ||
      runQuery(
        // current_database() spells the name as `use` did, whatever the case
        "select path, type from duckdb_databases() " +
          "where lower(database_name) = lower(current_database())"
      ) { rs =>
        !rs.next() || DuckDBConnector.isHostedElsewhere(Option(rs.getString(1)), rs.getString(2))
      }

  override def close(): Unit =
    if closed.compareAndSet(false, true) then
      // Ensure the connection is prepared
      verifyConnection
      trace("Closing DuckDB connection")
      Option(conn).foreach { c =>
        c.close()
      }
      conn = null

  private def verifyConnection: Unit =
    if !initialized.get() then
      // Wait until the connection is available
      initThread.join()

  private def getConnection: DBConnection =
    verifyConnection
    if conn == null then
      val message = "Failed to initialize DuckDB"
      throw openFailure match
        case Some(e) =>
          StatusCode
            .NON_RETRYABLE_INTERNAL_ERROR
            .newException(s"${message}${path.fold("")(p => s" at ${p}")}: ${e.getMessage}", e)
        case None =>
          StatusCode.NON_RETRYABLE_INTERNAL_ERROR.newException(message)
    conn

  override def withConnection[U](body: DBConnection => U): U =
    try
      val c = getConnection
      // A DuckDB JDBC connection is not safe for concurrent statement execution: parallel use
      // fails with "Attempting to execute an unsuccessful or closed pending query result".
      // Serialize access to the shared primary connection; concurrent workloads (parallel flow
      // stages, per-session server queries) use dedicated sessions via newSession instead
      c.synchronized {
        body(c)
      }
    catch
      case e: SQLException =>
        throw DuckDBFileAccess
          .deniedError(e)
          .getOrElse {
            if DuckDBConnector.isHttpForbidden(e.getMessage) then
              StatusCode.PERMISSION_DENIED.newException(e.getMessage, e)
            else
              e
          }

  override private[lang] def newSession: DBConnection =
    // duplicate() opens a new session over the same (in-memory) database instance, so that
    // concurrent statements can run in parallel while seeing the same tables
    val c = getConnection.jdbcConnection
    // DuckDBConnection.duplicate(), called reflectively so this class loads without the driver
    try
      DBConnection(c.getClass.getMethod("duplicate").invoke(c).asInstanceOf[Connection])
    catch
      case e: InvocationTargetException =>
        throw e.getCause

  // DuckDB ignores the case of names, quoted ones too, and keeps the one of their creation
  override protected def nameIs(column: String, name: String): String =
    s"lower(${column}) = lower(${dbType.stringLiteral(name)})"

  override def listFunctions(catalog: String): List[SQLFunction] =
    val functionList = List.newBuilder[SQLFunction]

    val jsonArrayCodec = summon[Weaver[Seq[String]]]
    runQuery("""select function_name, function_type,
        |parameters::json as parameters, parameter_types::json parameter_types,
        |return_type,
        |description
        |from duckdb_functions()""".stripMargin) { rs =>
      while rs.next() do
        val argNames            = jsonArrayCodec.fromJson(rs.getString("parameters"))
        val argTypes            = jsonArrayCodec.fromJson(rs.getString("parameter_types"))
        val args: Seq[DataType] = argNames
          .zipAll(argTypes, "", "")
          .map {
            case ("", argType) =>
              DataType.parse(argType)
            case (argName, argType) =>
              NamedType(Name.termName(argName.toLowerCase), DataType.parse(argType))
          }
        val props = Map.newBuilder[String, Any]
        rs.getString("description") match
          case null =>
          case desc =>
            props += "description" -> desc

        functionList +=
          SQLFunction(
            name = rs.getString("function_name"),
            functionType = Try(FunctionType.valueOf(rs.getString("function_type").toUpperCase))
              .toOption
              .getOrElse(FunctionType.UNKNOWN),
            args = args,
            returnType = DataType.parse(rs.getString("return_type")),
            properties = props.result()
          )
    }

    functionList.result()

  end listFunctions

end DuckDBConnector

object DuckDBConnector:
  /** Default scale factor of the generated TPC-H/TPC-DS demo data (small enough for tests) */
  val defaultScaleFactor: Double = 0.01

  // Such as md:, https://, s3://, or ducklake:, but not the drive of C:\\
  private val Scheme = "^[A-Za-z][A-Za-z0-9+.-]+:".r

  private[lang] def isRemotePath(path: String): Boolean =
    Scheme.findPrefixOf(path).isDefined || path.startsWith("\\\\")

  /**
    * Whether a database that `duckdb_databases()` lists is outside this machine, or may be, as one
    * of an extension that connects to a server
    */
  private[lang] def isHostedElsewhere(path: Option[String], databaseType: String): Boolean =
    path.exists(isRemotePath) || !Set("duckdb", "sqlite").contains(databaseType)

  /**
    * Whether a DuckDB error message reports that a server answered 403. Messages also quote paths
    * and values, which can have a 403 of their own
    */
  private[lang] def isHttpForbidden(message: String): Boolean = message.contains("(HTTP 403")
