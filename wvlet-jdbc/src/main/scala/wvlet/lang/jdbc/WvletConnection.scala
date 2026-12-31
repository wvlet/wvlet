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
package wvlet.lang.jdbc

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.embedded.BoundQuery
import wvlet.lang.embedded.QueryLanguage
import wvlet.lang.embedded.WvletEmbed
import wvlet.lang.embedded.WvletEmbedCursor
import wvlet.lang.embedded.WvletEmbedResult
import wvlet.lang.engine.udf.UserFunction

import java.sql.Blob
import java.sql.CallableStatement
import java.sql.Clob
import java.sql.Connection
import java.sql.DatabaseMetaData
import java.sql.NClob
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLClientInfoException
import java.sql.SQLException
import java.sql.SQLFeatureNotSupportedException
import java.sql.SQLTimeoutException
import java.sql.SQLWarning
import java.sql.SQLXML
import java.sql.Savepoint
import java.sql.Statement
import java.sql.Struct
import java.util.Properties
import java.util.concurrent.Executor
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.TimeUnit
import scala.util.control.NonFatal

/**
  * A connection is one session, like a REPL: of an engine in this process (`jdbc:wvlet:<folder>`),
  * or of a server (`jdbc:wvlet://host`). Definitions and in-memory tables of one connection are not
  * visible to another; data shared between connections lives in files or L-Store databases.
  * Statements run one at a time, in auto-commit mode.
  *
  * @param url
  *   the URL the connection was opened with
  * @param language
  *   the language of query text: [[QueryLanguage.Auto]] detects SQL or Wvlet per text
  * @param streamResults
  *   whether result sets pull rows from the running query as they are read (`stream_results`)
  */
class WvletConnection(
    private[jdbc] val backend: QueryBackend,
    val url: String,
    val language: QueryLanguage,
    val streamResults: Boolean = false
) extends Connection
    with Unsupported:
  private var closed   = false
  private var readOnly = false

  private[jdbc] def checkOpen(): Unit =
    if closed then
      throw SQLException("The connection is closed", "08003")

  // Statements take turns on the engine; `runner` is the one whose text runs, so that a cancel
  // from another statement of the connection stops nothing
  private val runLock               = Object()
  private val cancelLock            = Object()
  private var runner: AnyRef | Null = null

  // A cancel of `runner` before the engine started its call
  @volatile
  private var cancelPending = false

  /**
    * Run `q` of statement `owner`, returning at most `maxRows` rows when positive; large results
    * are read from a temporary file. With `timeoutSeconds` > 0, the query is cancelled that long
    * after it gets the engine, failing with SQLTimeoutException
    */
  private[jdbc] def run(
      q: BoundQuery,
      owner: AnyRef,
      timeoutSeconds: Int,
      maxRows: Int
  ): WvletEmbedCursor =
    val rows =
      running(owner, timeoutSeconds)(cancelled =>
        backend.openQuery(q, maxRows, streamResults, cancelled)
      )
    // Each pull of a streamed result runs as a call of `owner`, which its cancel reaches
    rows.setPullGuard(
      new WvletEmbedCursor.PullGuard:
        def apply[A](body: (() => Boolean) => A): A = running(owner, 0)(body)
    )
    rows

  /** Run `text` in `lang`, with every row in memory and errors as SQLExceptions */
  private[jdbc] def runIn(text: String, lang: QueryLanguage): WvletEmbedResult =
    running(null, 0)(cancelled => backend.query(BoundQuery.of(text, lang), cancelled))

  private def running[A](owner: AnyRef | Null, timeoutSeconds: Int)(body: (() => Boolean) => A): A =
    checkOpen()
    runLock.synchronized {
      // Spooling an open streamed result belongs to that result, not to this call's timeout
      if timeoutSeconds > 0 then
        backend.spoolOpenStreams()
      cancelLock.synchronized {
        runner = owner
        cancelPending = false
      }
      val timedOut            = java.util.concurrent.atomic.AtomicBoolean(false)
      val onTimeout: Runnable =
        () =>
          timedOut.set(true)
          cancel(owner)
      val timer =
        Option.when(timeoutSeconds > 0 && owner != null)(
          WvletConnection.timer.schedule(onTimeout, timeoutSeconds.toLong, TimeUnit.SECONDS)
        )
      try
        body(() => cancelPending)
      catch
        case e: WvletLangException if timedOut.get() =>
          throw SQLTimeoutException(
            s"The query timed out after ${timeoutSeconds}s",
            "57014",
            WvletConnection.toSQLException(e)
          )
        case e: WvletLangException =>
          throw WvletConnection.toSQLException(e)
        case NonFatal(e) =>
          throw SQLException(Option(e.getMessage).getOrElse(e.toString), "HY000", e)
      finally
        timer.foreach(_.cancel(false))
        cancelLock.synchronized {
          runner = null
        }
    }

  end running

  /** Whether a text of statement `owner` is running, so that a cancel reaches it */
  private[jdbc] def isRunning(owner: AnyRef): Boolean = cancelLock.synchronized {
    runner eq owner
  }

  /** Cancel the text of statement `owner` if it is running */
  private[jdbc] def cancel(owner: AnyRef | Null): Unit = cancelLock.synchronized {
    if owner != null && (runner eq owner) then
      cancelPending = true
      backend.cancel()
  }

  override def createStatement(): Statement =
    checkOpen()
    WvletStatement(this)

  override def createStatement(resultSetType: Int, resultSetConcurrency: Int): Statement =
    checkCursor(resultSetType, resultSetConcurrency)
    createStatement()

  override def createStatement(
      resultSetType: Int,
      resultSetConcurrency: Int,
      resultSetHoldability: Int
  ): Statement = createStatement(resultSetType, resultSetConcurrency)

  override def prepareStatement(sql: String): PreparedStatement =
    checkOpen()
    WvletPreparedStatement(this, sql)

  override def prepareStatement(
      sql: String,
      resultSetType: Int,
      resultSetConcurrency: Int
  ): PreparedStatement =
    checkCursor(resultSetType, resultSetConcurrency)
    prepareStatement(sql)

  override def prepareStatement(
      sql: String,
      resultSetType: Int,
      resultSetConcurrency: Int,
      resultSetHoldability: Int
  ): PreparedStatement = prepareStatement(sql, resultSetType, resultSetConcurrency)

  override def prepareStatement(sql: String, autoGeneratedKeys: Int): PreparedStatement =
    prepareStatement(sql)

  override def prepareStatement(sql: String, columnIndexes: Array[Int]): PreparedStatement =
    prepareStatement(sql)

  override def prepareStatement(sql: String, columnNames: Array[String]): PreparedStatement =
    prepareStatement(sql)

  private def checkCursor(resultSetType: Int, resultSetConcurrency: Int): Unit =
    if resultSetType != ResultSet.TYPE_FORWARD_ONLY then
      unsupported("Scrollable result sets")
    if resultSetConcurrency != ResultSet.CONCUR_READ_ONLY then
      unsupported("Updatable result sets")

  override def prepareCall(sql: String): CallableStatement = unsupported("prepareCall")
  override def prepareCall(
      sql: String,
      resultSetType: Int,
      resultSetConcurrency: Int
  ): CallableStatement = unsupported("prepareCall")

  override def prepareCall(
      sql: String,
      resultSetType: Int,
      resultSetConcurrency: Int,
      resultSetHoldability: Int
  ): CallableStatement = unsupported("prepareCall")

  override def nativeSQL(sql: String): String = sql

  override def getMetaData: DatabaseMetaData =
    checkOpen()
    WvletDatabaseMetaData(this)

  // Transactions: every statement commits on its own

  override def setAutoCommit(autoCommit: Boolean): Unit     = checkOpen()
  override def getAutoCommit: Boolean                       = true
  override def commit(): Unit                               = checkOpen()
  override def rollback(): Unit                             = checkOpen()
  override def setSavepoint(): Savepoint                    = unsupported("Savepoints")
  override def setSavepoint(name: String): Savepoint        = unsupported("Savepoints")
  override def rollback(savepoint: Savepoint): Unit         = unsupported("Savepoints")
  override def releaseSavepoint(savepoint: Savepoint): Unit = unsupported("Savepoints")
  override def getTransactionIsolation: Int                 = Connection.TRANSACTION_NONE
  override def setTransactionIsolation(level: Int): Unit    = checkOpen()

  private def functionCall[A](body: WvletEmbed => A): A =
    checkOpen()
    val engine = backend
      .embedded
      .getOrElse(
        throw SQLFeatureNotSupportedException(
          "User-defined functions run in this process: connect with jdbc:wvlet:<folder>"
        )
      )
    try
      body(engine)
    catch
      case e: WvletLangException =>
        throw WvletConnection.toSQLException(e)

  /**
    * Register a user-defined function that statements of this connection call, replacing one of the
    * same name. Reach it with `conn.unwrap(WvletConnection.class)`; build the function with
    * `UserFunction.define`. The function runs in this process, on the engine's threads
    */
  def registerFunction(f: UserFunction): Unit = functionCall(_.registerFunction(f))

  /** Remove a function registered with [[registerFunction]]; nothing if none */
  def unregisterFunction(name: String): Unit = functionCall(_.unregisterFunction(name))

  /** The names of the functions registered on this connection */
  def functionNames: java.util.List[String] =
    import scala.jdk.CollectionConverters.*
    functionCall(_.functionNames.asJava)

  override def close(): Unit =
    if !closed then
      closed = true
      backend.close()

  override def isClosed: Boolean              = closed
  override def isValid(timeout: Int): Boolean =
    if timeout < 0 then
      throw SQLException(s"Invalid timeout: ${timeout}")
    !closed && backend.isAlive(timeout)

  override def setReadOnly(ro: Boolean): Unit                         = readOnly = ro
  override def isReadOnly: Boolean                                    = readOnly
  override def setCatalog(catalog: String): Unit                      = ()
  override def getCatalog: String                                     = null
  override def setSchema(schema: String): Unit                        = ()
  override def getSchema: String                                      = null
  override def getWarnings: SQLWarning                                = null
  override def clearWarnings(): Unit                                  = ()
  override def getTypeMap: java.util.Map[String, Class[?]]            = java.util.Map.of()
  override def setTypeMap(map: java.util.Map[String, Class[?]]): Unit = ()
  override def setHoldability(holdability: Int): Unit                 = ()
  override def getHoldability: Int = ResultSet.CLOSE_CURSORS_AT_COMMIT

  override def setClientInfo(name: String, value: String): Unit = ()
  override def setClientInfo(properties: Properties): Unit      = ()
  override def getClientInfo(name: String): String              = null
  override def getClientInfo: Properties                        = Properties()

  override def abort(executor: Executor): Unit                                = close()
  override def setNetworkTimeout(executor: Executor, milliseconds: Int): Unit = ()
  override def getNetworkTimeout: Int                                         = 0

  override def createClob(): Clob     = unsupported("createClob")
  override def createBlob(): Blob     = unsupported("createBlob")
  override def createNClob(): NClob   = unsupported("createNClob")
  override def createSQLXML(): SQLXML = unsupported("createSQLXML")
  override def createArrayOf(typeName: String, elements: Array[AnyRef]): java.sql.Array =
    unsupported("createArrayOf")

  override def createStruct(typeName: String, attributes: Array[AnyRef]): Struct = unsupported(
    "createStruct"
  )

end WvletConnection

object WvletConnection:
  // Fires query timeouts on a daemon thread, so it never keeps a tool's JVM running. Cancelled
  // timers leave the queue at once rather than hold their statement until their delay passes
  private lazy val timer: ScheduledThreadPoolExecutor =
    val t = ScheduledThreadPoolExecutor(
      1,
      r =>
        val th = Thread(r, "wvlet-jdbc-query-timeout")
        th.setDaemon(true)
        th
    )
    t.setRemoveOnCancelPolicy(true)
    t

  /** A Wvlet error as a SQLException, with a SQLSTATE for its status code */
  def toSQLException(e: WvletLangException): SQLException =
    val state =
      e.statusCode match
        case StatusCode.SYNTAX_ERROR =>
          "42000"
        case StatusCode.TABLE_NOT_FOUND =>
          "42S02"
        case StatusCode.COLUMN_NOT_FOUND =>
          "42S22"
        case StatusCode.NOT_IMPLEMENTED =>
          "0A000"
        case StatusCode.QUERY_CANCELLED =>
          "57014"
        case StatusCode.UNAUTHENTICATED =>
          "28000"
        case StatusCode.PERMISSION_DENIED =>
          "42501"
        case _ =>
          "HY000"
    SQLException(s"[${e.statusCode.name}] ${e.getMessage}", state, e)

end WvletConnection
