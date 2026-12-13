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
package wvlet.lang.oltp.pg

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.oltp.Isolation
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.Transaction
import wvlet.uni.log.LogSupport

import java.nio.charset.StandardCharsets.UTF_8

/**
  * One client connection. Outside BEGIN, the statements of a query message share one transaction
  * that commits after the last of them, as PostgreSQL's implicit transactions do; inside BEGIN, the
  * statements share one transaction until COMMIT or ROLLBACK.
  */
private[pg] class PgSession(
    socket: PgSocket,
    store: OltpStore,
    catalog: PgCatalog,
    config: PgServerConfig,
    processId: Int
) extends AutoCloseable
    with LogSupport:
  private val reader = PgReader(socket, config.maxMessageBytes)
  private val out    = PgWriter(socket)

  private var txn: Transaction = null
  private var inBlock          = false
  private var failed           = false

  @volatile
  private var closed = false

  /** Answers the client with a fatal error and closes the connection */
  def refuse(e: PgError): Unit =
    try
      // The client sends its startup packet first
      reader.readStartup()
      out.error(e)
      out.flush()
    catch
      case _: Exception =>
        ()
    finally
      finish()

  def run(): Unit =
    try
      if startup() then
        loop()
    catch
      case e: PgError if !closed =>
        sendQuietly(e)
      case e: Exception if !closed =>
        debug(s"Session ${processId} ended: ${e}")
    finally
      finish()

  private def sendQuietly(e: PgError): Unit =
    try
      out.error(e)
      out.flush()
    catch
      case _: Exception =>
        ()

  private def startup(): Boolean =
    reader.readStartup() match
      case None =>
        false
      case Some(PgFrontend.SslRequest | PgFrontend.GssEncRequest) =>
        out.refuseEncryption()
        out.flush()
        startup()
      case Some(PgFrontend.Startup(params)) =>
        val user = params
          .get("user")
          .filter(_.nonEmpty)
          .getOrElse(
            throw PgError(
              SqlState.InvalidAuthorization,
              "no PostgreSQL user name specified in startup packet",
              "FATAL"
            )
          )
        authenticate(user)
        out.authOk()
        Seq(
          "server_version"              -> config.serverVersion,
          "server_encoding"             -> "UTF8",
          "client_encoding"             -> "UTF8",
          "standard_conforming_strings" -> "on",
          "DateStyle"                   -> "ISO, MDY",
          "integer_datetimes"           -> "on",
          "TimeZone"                    -> "UTC",
          "IntervalStyle"               -> "postgres",
          "is_superuser"                -> "off",
          "session_authorization"       -> user,
          "application_name"            -> params.getOrElse("application_name", "")
        ).foreach(out.parameterStatus)
        out.backendKeyData(processId, PgSession.random.nextInt())
        out.readyForQuery('I')
        out.flush()
        true
      case Some(_) =>
        // A cancel request: there are no running queries to cancel between messages
        false

  private def authenticate(user: String): Unit =
    def fail = PgError(
      SqlState.InvalidPassword,
      s"password authentication failed for user \"${user}\"",
      "FATAL"
    )
    def password(): String =
      out.flush()
      reader.read() match
        case PgFrontend.Password(p) =>
          p
        case _ =>
          throw PgError(SqlState.ProtocolViolation, "expected a password message", "FATAL")
    config.auth match
      case PgAuth.Trust =>
        ()
      case PgAuth.Cleartext(passwords) =>
        out.authCleartext()
        val sent = password()
        if !passwords(user).exists(PgSession.sameText(_, sent)) then
          throw fail
      case PgAuth.Md5(passwords) =>
        val salt = new Array[Byte](4)
        PgSession.random.nextBytes(salt)
        out.authMd5(salt)
        val sent = password()
        if !passwords(user).exists(p => PgSession.sameText(Md5.password(user, p, salt), sent)) then
          throw fail

  private def loop(): Unit =
    var done = false
    while !done do
      reader.read() match
        case PgFrontend.Query(sql) =>
          simpleQuery(sql)
          out.readyForQuery(status)
          out.flush()
        case PgFrontend.Terminate =>
          done = true
        case PgFrontend.Other(tag) =>
          out.error(
            PgError(
              SqlState.FeatureNotSupported,
              s"Message '${tag}' (the extended query protocol) is not supported yet; use the " +
                "simple query protocol (preferQueryMode=simple in JDBC)"
            )
          )
          // A client may wait for a reply before it sends Sync
          out.flush()
          if tag != 'S' then
            skipUntilSync()
          out.readyForQuery(status)
          out.flush()
        case other =>
          throw PgError(SqlState.ProtocolViolation, s"Unexpected message ${other}", "FATAL")

  /** After an error in the extended protocol, PostgreSQL discards messages until Sync */
  private def skipUntilSync(): Unit =
    var done = false
    while !done do
      reader.read() match
        case PgFrontend.Other('S') =>
          done = true
        case PgFrontend.Terminate =>
          throw PgError(SqlState.ProtocolViolation, "Connection closed", "FATAL")
        case _ =>
          ()

  private def status: Char =
    if !inBlock then
      'I'
    else if failed then
      'E'
    else
      'T'

  private def simpleQuery(sql: String): Unit =
    val parts = PgSql.split(sql)
    if parts.isEmpty then
      out.emptyQuery()
    else
      try
        parts.foreach(p => execute(PgSql.parse(p, catalog), IndexedSeq.empty))
        if !inBlock then
          commit()
      catch
        case e: Exception =>
          fail(e)

  private def fail(e: Exception): Unit =
    out.error(PgSession.toPgError(e))
    rollback()
    if inBlock then
      failed = true

  private def current: Transaction =
    if txn == null then
      txn = store.begin()
    txn

  private def commit(): Unit =
    if txn != null then
      val t = txn
      txn = null
      t.commit()

  private def rollback(): Unit =
    if txn != null then
      val t = txn
      txn = null
      t.rollback()

  private def execute(stmt: PgStatement, params: IndexedSeq[Any]): Unit =
    stmt match
      case PgStatement.Commit | PgStatement.Rollback =>
        ()
      case _ if failed =>
        throw PgError(
          SqlState.InFailedTransaction,
          "current transaction is aborted, commands ignored until end of transaction block"
        )
      case _ =>
        ()
    stmt match
      case PgStatement.Empty =>
        out.emptyQuery()
      case PgStatement.Begin =>
        if inBlock then
          out.notice("there is already a transaction in progress")
        inBlock = true
        out.commandComplete("BEGIN")
      case PgStatement.Commit =>
        if !inBlock then
          out.notice("there is no transaction in progress")
        inBlock = false
        if failed then
          failed = false
          rollback()
          out.commandComplete("ROLLBACK")
        else
          commit()
          out.commandComplete("COMMIT")
      case PgStatement.Rollback =>
        if !inBlock then
          out.notice("there is no transaction in progress")
        inBlock = false
        failed = false
        rollback()
        out.commandComplete("ROLLBACK")
      case PgStatement.SetParam(tag) =>
        out.commandComplete(tag)
      case PgStatement.Show(name) =>
        val value =
          name match
            case "transaction isolation level" | "transaction_isolation" =>
              if store.config.isolation == Isolation.SSI then
                "serializable"
              else
                "repeatable read"
            case "server_version" =>
              config.serverVersion
            case "client_encoding" | "server_encoding" =>
              "UTF8"
            case "standard_conforming_strings" =>
              "on"
            case "timezone" =>
              "UTC"
            case _ =>
              throw PgError(
                SqlState.FeatureNotSupported,
                s"unrecognized configuration parameter \"${name}\""
              )
        out.rowDescription(Seq(PgField(name.replace(' ', '_'), PgType.Text)))
        out.dataRow(Array(value.getBytes(UTF_8)))
        out.commandComplete("SHOW")
      case _ =>
        val r = PgExecutor.run(stmt, current, params)
        if r.fields.nonEmpty || stmt.isInstanceOf[PgStatement.Select] then
          out.rowDescription(r.fields)
          r.rows.foreach(row => out.dataRow(PgSession.textRow(r.fields, row)))
        out.commandComplete(r.tag)
    end match

  end execute

  /**
    * Closes the connection from any thread; the session thread then ends and rolls back its
    * transaction, which only that thread may touch
    */
  override def close(): Unit =
    closed = true
    try
      socket.close()
    catch
      case _: Exception =>
        ()

  private def finish(): Unit =
    try
      rollback()
    catch
      case _: Exception =>
        ()
    close()

end PgSession

private[pg] object PgSession:
  // Secure on every platform (Scala Native has no java.security.SecureRandom)
  private[pg] def random: scala.util.Random = wvlet.uni.util.compat.random

  /** Compares in time independent of where the texts differ */
  private def sameText(a: String, b: String): Boolean =
    val x    = a.getBytes(UTF_8)
    val y    = b.getBytes(UTF_8)
    var diff = x.length ^ y.length
    var i    = 0
    while i < x.length.min(y.length) do
      diff |= x(i) ^ y(i)
      i += 1
    diff == 0

  private[pg] def textRow(fields: Seq[PgField], row: Array[Any]): Array[Array[Byte]] =
    Array.tabulate(row.length) { i =>
      val v = row(i)
      if v == null then
        null
      else
        fields(i).tpe.formatText(v).getBytes(UTF_8)
    }

  /** The error to send for an exception of a statement */
  private[pg] def toPgError(e: Throwable): PgError =
    e match
      case p: PgError =>
        p
      case w: WvletLangException
          if w.statusCode == StatusCode.COMMIT_CONFLICT ||
            w.statusCode == StatusCode.VERSION_EXPIRED =>
        PgError(
          SqlState.SerializationFailure,
          s"could not serialize access due to concurrent update: ${w.getMessage}"
        )
      case other =>
        PgError(SqlState.InternalError, Option(other.getMessage).getOrElse(other.toString))

end PgSession
