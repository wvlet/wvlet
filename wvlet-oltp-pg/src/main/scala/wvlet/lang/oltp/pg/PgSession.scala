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
  private val statements       = scala.collection.mutable.Map.empty[String, PgSession.Prepared]
  private val portals          = scala.collection.mutable.Map.empty[String, PgSession.Portal]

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
    // After an error in the extended protocol, messages are discarded until Sync
    var skipping                      = false
    def extended(body: => Unit): Unit =
      if !skipping then
        try
          body
        catch
          case e: Exception =>
            fail(e)
            skipping = true
    while !done do
      reader.read() match
        case PgFrontend.Query(sql) =>
          simpleQuery(sql)
          endOfBatch()
        case PgFrontend.Parse(name, query, types) =>
          extended(parse(name, query, types))
        case b: PgFrontend.Bind =>
          extended(bind(b))
        case PgFrontend.Describe(kind, name) =>
          extended(describe(kind, name))
        case PgFrontend.Execute(portal, maxRows) =>
          extended(executePortal(portal, maxRows))
        case PgFrontend.Close(kind, name) =>
          extended {
            if kind == 'S' then
              statements.remove(name)
            else
              portals.remove(name)
            out.closeComplete()
          }
        case PgFrontend.Flush =>
          out.flush()
        case PgFrontend.Sync =>
          if !skipping && !inBlock then
            try
              commit()
            catch
              case e: Exception =>
                fail(e)
          skipping = false
          endOfBatch()
        case PgFrontend.Terminate =>
          done = true
        case other =>
          throw PgError(SqlState.ProtocolViolation, s"Unexpected message ${other}", "FATAL")
    end while

  end loop

  /** Ends a simple query or an extended-protocol batch; portals live until the transaction ends */
  private def endOfBatch(): Unit =
    if !inBlock then
      portals.clear()
    out.readyForQuery(status)
    out.flush()

  private def parse(name: String, query: String, declared: IndexedSeq[Int]): Unit =
    val parts = PgSql.split(query)
    if parts.size > 1 then
      throw PgError(
        SqlState.SyntaxError,
        "cannot insert multiple commands into a prepared statement"
      )
    val stmt = parts.headOption.fold(PgStatement.Empty)(PgSql.parse(_, catalog))
    val n    = stmt.paramCount.max(declared.size)
    val used = stmt.paramTypes(n)
    // ofOid rejects unsupported types with 0A000
    val declaredTypes = declared.map(PgType.ofOid)
    val oids          = (0 until n).map { i =>
      if declaredTypes.lift(i).flatten.isDefined then
        declared(i)
      else
        used(i).getOrElse(PgType.Text).oid
    }
    if name.nonEmpty && statements.contains(name) then
      throw PgError(
        SqlState.DuplicatePreparedStatement,
        s"prepared statement \"${name}\" already exists"
      )
    statements(name) = PgSession.Prepared(stmt, oids)
    out.parseComplete()

  private def bind(b: PgFrontend.Bind): Unit =
    val prepared = statements.getOrElse(
      b.statement,
      throw PgError(
        SqlState.InvalidStatementName,
        s"prepared statement \"${b.statement}\" does not exist"
      )
    )
    if b.values.size != prepared.paramOids.size then
      throw PgError(
        SqlState.ProtocolViolation,
        s"bind message supplies ${b.values.size} parameters, but prepared statement " +
          s"\"${b.statement}\" requires ${prepared.paramOids.size}"
      )
    val params = b
      .values
      .indices
      .map { i =>
        val v   = b.values(i)
        val oid = prepared.paramOids(i)
        if v == null then
          null
        else if PgSession.format(b.paramFormats, i) == 1 then
          PgType.decodeBinary(oid, v)
        else
          val text = String(v, UTF_8)
          PgType.ofOid(oid).fold(text)(_.parseText(text))
      }
    val fields  = describeFields(prepared.stmt)
    val formats = fields.indices.map(PgSession.format(b.resultFormats, _))
    if b.portal.nonEmpty && portals.contains(b.portal) then
      throw PgError(SqlState.DuplicateCursor, s"portal \"${b.portal}\" already exists")
    portals(b.portal) = PgSession.Portal(prepared, params, formats)
    out.bindComplete()

  end bind

  private def describe(kind: Char, name: String): Unit =
    def missing(what: String) = PgError(
      if kind == 'S' then
        SqlState.InvalidStatementName
      else
        SqlState.InvalidCursorName
      ,
      s"${what} \"${name}\" does not exist"
    )
    val (stmt, formats) =
      if kind == 'S' then
        val p = statements.getOrElse(name, throw missing("prepared statement"))
        out.parameterDescription(p.paramOids)
        (p.stmt, IndexedSeq.empty)
      else
        val p = portals.getOrElse(name, throw missing("portal"))
        (p.prepared.stmt, p.formats)
    val fields = describeFields(stmt)
    if fields.isEmpty then
      out.noData()
    else
      out.rowDescription(fields, formats)

  private def executePortal(name: String, maxRows: Int): Unit =
    val p = portals.getOrElse(
      name,
      throw PgError(SqlState.InvalidCursorName, s"portal \"${name}\" does not exist")
    )
    if p.result == null then
      p.result = execute(p.prepared.stmt, p.params).orNull
      p.sent = 0
    val r = p.result
    if r == null then
      out.emptyQuery()
    else if r.fields.isEmpty then
      out.commandComplete(r.tag)
    else
      val until =
        if maxRows <= 0 then
          r.rows.size
        else
          (p.sent + maxRows).min(r.rows.size)
      (p.sent until until).foreach(i =>
        out.dataRow(PgSession.encodeRow(r.fields, r.rows(i), p.formats))
      )
      val count = until - p.sent
      p.sent = until
      if until < r.rows.size then
        out.portalSuspended()
      else
        out.commandComplete(
          if r.tag.startsWith("SELECT") then
            s"SELECT ${count}"
          else
            r.tag
        )

  end executePortal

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
        parts.foreach { p =>
          execute(PgSql.parse(p, catalog), IndexedSeq.empty) match
            case None =>
              out.emptyQuery()
            case Some(r) =>
              if r.fields.nonEmpty then
                out.rowDescription(r.fields)
                r.rows.foreach(row => out.dataRow(PgSession.encodeRow(r.fields, row, Nil)))
              out.commandComplete(r.tag)
        }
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

  /** The columns a statement returns, without running it */
  private def describeFields(stmt: PgStatement): Seq[PgField] =
    stmt match
      case s: PgStatement.Select =>
        s.items.map((name, tpe, _) => PgField(name, tpe))
      case PgStatement.Show(name) =>
        Seq(PgField(name.replace(' ', '_'), PgType.Text))
      case _ =>
        Nil

  private def showValue(name: String): String =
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

  /** Runs a statement; None for an empty one */
  private def execute(stmt: PgStatement, params: IndexedSeq[Any]): Option[PgResult] =
    def done(tag: String) = Some(PgResult(Nil, Nil, tag))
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
        None
      case PgStatement.Begin =>
        if inBlock then
          out.notice("there is already a transaction in progress")
        inBlock = true
        done("BEGIN")
      case PgStatement.Commit =>
        if !inBlock then
          out.notice("there is no transaction in progress")
        inBlock = false
        if failed then
          failed = false
          rollback()
          done("ROLLBACK")
        else
          commit()
          done("COMMIT")
      case PgStatement.Rollback =>
        if !inBlock then
          out.notice("there is no transaction in progress")
        inBlock = false
        failed = false
        rollback()
        done("ROLLBACK")
      case PgStatement.SetParam(tag) =>
        done(tag)
      case PgStatement.Show(name) =>
        Some(PgResult(describeFields(stmt), Seq(Array[Any](showValue(name))), "SHOW"))
      case _ =>
        Some(PgExecutor.run(stmt, current, params))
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

  /** A prepared statement and the type OID of each parameter */
  private[pg] case class Prepared(stmt: PgStatement, paramOids: IndexedSeq[Int])

  /** A bound statement; its rows are computed on the first Execute and sent in batches */
  private[pg] class Portal(
      val prepared: Prepared,
      val params: IndexedSeq[Any],
      val formats: IndexedSeq[Int]
  ):
    var result: PgResult = null
    var sent: Int        = 0

  /** The format code of value `i`: one code for all values, one per value, or text when none */
  private[pg] def format(codes: IndexedSeq[Int], i: Int): Int =
    val f =
      codes.size match
        case 0 =>
          0
        case 1 =>
          codes(0)
        case _ =>
          codes.lift(i).getOrElse(throw PgError(SqlState.ProtocolViolation, "Too few format codes"))
    if f != 0 && f != 1 then
      throw PgError(SqlState.ProtocolViolation, s"Invalid format code: ${f}")
    f

  private[pg] def encodeRow(
      fields: Seq[PgField],
      row: Array[Any],
      formats: Seq[Int]
  ): Array[Array[Byte]] =
    Array.tabulate(row.length) { i =>
      val v = row(i)
      if v == null then
        null
      else if formats.lift(i).contains(1) then
        PgType.encodeBinary(fields(i).tpe, v)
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
