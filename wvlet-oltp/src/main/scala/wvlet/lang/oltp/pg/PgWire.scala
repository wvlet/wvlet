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

import java.nio.charset.StandardCharsets.UTF_8

/** A message from the client (frontend) */
enum PgFrontend:
  /** The first message: protocol 3.0 and parameters such as `user` and `database` */
  case Startup(params: Map[String, String])
  case SslRequest
  case GssEncRequest
  case Cancel(processId: Int, secret: Int)
  case Query(sql: String)
  case Password(password: String)
  case Terminate

  /** Extended protocol: prepare `query` as statement `name`; a type OID of 0 is unspecified */
  case Parse(name: String, query: String, paramTypes: IndexedSeq[Int])

  /**
    * Extended protocol: bind parameter values (null for NULL) to a prepared statement as portal
    * `portal`. Format codes are 0 (text) or 1 (binary), one for all or one per value or column.
    */
  case Bind(
      portal: String,
      statement: String,
      paramFormats: IndexedSeq[Int],
      values: IndexedSeq[Array[Byte]],
      resultFormats: IndexedSeq[Int]
  )

  /** Extended protocol: describe statement ('S') or portal ('P') `name` */
  case Describe(kind: Char, name: String)

  /** Extended protocol: run a portal, returning at most `maxRows` rows (0 for all) */
  case Execute(portal: String, maxRows: Int)

  /** Extended protocol: close statement ('S') or portal ('P') `name` */
  case Close(kind: Char, name: String)
  case Sync
  case Flush

  /** A message this front end doesn't handle */
  case Other(tag: Char)

end PgFrontend

object PgFrontend:
  private[pg] val ProtocolV3 = 196608
  private val SslCode        = 80877103
  private val GssEncCode     = 80877104
  private val CancelCode     = 80877102

  /** Decodes a startup-phase packet (no type byte), given its body after the length */
  private[pg] def decodeStartup(body: Array[Byte]): PgFrontend =
    val b = PgBuffer(body)
    b.int32() match
      case SslCode =>
        SslRequest
      case GssEncCode =>
        GssEncRequest
      case CancelCode =>
        Cancel(b.int32(), b.int32())
      case ProtocolV3 =>
        val params = Map.newBuilder[String, String]
        var key    = b.cstring()
        while key.nonEmpty do
          params += key -> b.cstring()
          key = b.cstring()
        Startup(params.result())
      case v =>
        throw PgError(
          SqlState.ProtocolViolation,
          s"Unsupported frontend protocol ${v >>> 16}.${v & 0xffff}: only 3.0 is supported"
        )

  /** Decodes a typed message, given its tag and its body after the length */
  private[pg] def decode(tag: Byte, body: Array[Byte]): PgFrontend =
    tag.toChar match
      case 'Q' =>
        Query(PgBuffer(body).cstring())
      case 'p' =>
        Password(PgBuffer(body).cstring())
      case 'X' =>
        Terminate
      case 'P' =>
        val b = PgBuffer(body)
        Parse(b.cstring(), b.cstring(), IndexedSeq.fill(b.int16())(b.int32()))
      case 'B' =>
        val b            = PgBuffer(body)
        val portal       = b.cstring()
        val statement    = b.cstring()
        val paramFormats = IndexedSeq.fill(b.int16())(b.int16())
        val values       =
          IndexedSeq.fill(b.int16()) {
            val n = b.int32()
            if n < 0 then
              null
            else
              b.bytes(n)
          }
        val resultFormats = IndexedSeq.fill(b.int16())(b.int16())
        Bind(portal, statement, paramFormats, values, resultFormats)
      case 'D' =>
        val b = PgBuffer(body)
        Describe(b.bytes(1)(0).toChar, b.cstring())
      case 'E' =>
        val b = PgBuffer(body)
        Execute(b.cstring(), b.int32())
      case 'C' =>
        val b = PgBuffer(body)
        Close(b.bytes(1)(0).toChar, b.cstring())
      case 'S' =>
        Sync
      case 'H' =>
        Flush
      case c =>
        Other(c)

end PgFrontend

/** A cursor over a message body */
private[pg] class PgBuffer(data: Array[Byte]):
  private var pos = 0

  private def need(n: Int): Unit =
    if pos + n > data.length then
      throw PgError(SqlState.ProtocolViolation, "Truncated message")

  def int32(): Int =
    need(4)
    val v =
      ((data(pos) & 0xff) << 24) |
        ((data(pos + 1) & 0xff) << 16) |
        ((data(pos + 2) & 0xff) << 8) |
        (data(pos + 3) & 0xff)
    pos += 4
    v

  def int16(): Int =
    need(2)
    val v = ((data(pos) & 0xff) << 8) | (data(pos + 1) & 0xff)
    pos += 2
    v.toShort.toInt

  def bytes(n: Int): Array[Byte] =
    need(n)
    val a = java.util.Arrays.copyOfRange(data, pos, pos + n)
    pos += n
    a

  /** A NUL-terminated UTF-8 string */
  def cstring(): String =
    var end = pos
    while end < data.length && data(end) != 0 do
      end += 1
    if end >= data.length then
      throw PgError(SqlState.ProtocolViolation, "Unterminated string in message")
    val s = String(data, pos, end - pos, UTF_8)
    pos = end + 1
    s

end PgBuffer

/** Reads frontend messages from a socket */
private[pg] class PgReader(in: PgSocket, maxMessageBytes: Int):
  private val header = new Array[Byte](5)

  private def readFully(buf: Array[Byte], len: Int): Boolean =
    var n = 0
    while n < len do
      val r = in.read(buf, n, len - n)
      if r < 0 then
        if n == 0 then
          return false
        throw PgError(SqlState.ProtocolViolation, "Connection closed in the middle of a message")
      n += r
    true

  private def body(length: Int): Array[Byte] =
    if length < 4 || length > maxMessageBytes then
      throw PgError(SqlState.ProtocolViolation, s"Invalid message length: ${length}")
    val b = new Array[Byte](length - 4)
    if !readFully(b, b.length) then
      throw PgError(SqlState.ProtocolViolation, "Connection closed in the middle of a message")
    b

  /** The next startup-phase packet, or None at the end of the stream */
  def readStartup(): Option[PgFrontend] =
    if !readFully(header, 4) then
      None
    else
      val length = PgBuffer(header).int32()
      // As PostgreSQL does, so unauthenticated clients can't make the server allocate much
      if length > 10000 then
        throw PgError(SqlState.ProtocolViolation, s"Invalid startup packet length: ${length}")
      Some(PgFrontend.decodeStartup(body(length)))

  /** The next typed message; Terminate at the end of the stream */
  def read(): PgFrontend =
    if !readFully(header, 5) then
      PgFrontend.Terminate
    else
      val length = PgBuffer(header.drop(1)).int32()
      PgFrontend.decode(header(0), body(length))

end PgReader

/** A column of a RowDescription */
case class PgField(name: String, tpe: PgType)

/** Buffers backend messages and sends them on [[flush]] */
private[pg] class PgWriter(out: PgSocket):
  private var buf   = new Array[Byte](8192)
  private var pos   = 0
  private var start = -1

  private def ensure(n: Int): Unit =
    if pos + n > buf.length then
      buf = java.util.Arrays.copyOf(buf, math.max(buf.length * 2, pos + n))

  private def byte(b: Int): Unit =
    ensure(1)
    buf(pos) = b.toByte
    pos += 1

  private def int32(v: Int): Unit =
    ensure(4)
    buf(pos) = (v >>> 24).toByte
    buf(pos + 1) = (v >>> 16).toByte
    buf(pos + 2) = (v >>> 8).toByte
    buf(pos + 3) = v.toByte
    pos += 4

  private def int16(v: Int): Unit =
    ensure(2)
    buf(pos) = (v >>> 8).toByte
    buf(pos + 1) = v.toByte
    pos += 2

  private def bytes(a: Array[Byte]): Unit =
    ensure(a.length)
    System.arraycopy(a, 0, buf, pos, a.length)
    pos += a.length

  private def cstring(s: String): Unit =
    bytes(s.getBytes(UTF_8))
    byte(0)

  private def message(tag: Char)(body: => Unit): Unit =
    byte(tag)
    start = pos
    int32(0)
    body
    val len = pos - start
    buf(start) = (len >>> 24).toByte
    buf(start + 1) = (len >>> 16).toByte
    buf(start + 2) = (len >>> 8).toByte
    buf(start + 3) = len.toByte

  /** The single-byte answer to an SSL or GSSAPI encryption request: no encryption */
  def refuseEncryption(): Unit = byte('N')

  def authOk(): Unit        = message('R')(int32(0))
  def authCleartext(): Unit = message('R')(int32(3))

  def authMd5(salt: Array[Byte]): Unit =
    message('R') {
      int32(5)
      bytes(salt)
    }

  def parameterStatus(name: String, value: String): Unit =
    message('S') {
      cstring(name)
      cstring(value)
    }

  def backendKeyData(processId: Int, secret: Int): Unit =
    message('K') {
      int32(processId)
      int32(secret)
    }

  /** `status`: 'I' idle, 'T' in a transaction block, 'E' in a failed transaction block */
  def readyForQuery(status: Char): Unit = message('Z')(byte(status))

  /** `formats`: the format code of each column, 0 (text) or 1 (binary) */
  def rowDescription(fields: Seq[PgField], formats: IndexedSeq[Int] = IndexedSeq.empty): Unit =
    message('T') {
      int16(fields.size)
      fields
        .zipWithIndex
        .foreach { (f, i) =>
          cstring(f.name)
          int32(0) // table oid
          int16(0) // column number
          int32(f.tpe.oid)
          int16(f.tpe.typlen)
          int32(-1) // type modifier
          int16(formats.lift(i).getOrElse(0))
        }
    }

  /** A row of encoded values; null is SQL NULL */
  def dataRow(values: Array[Array[Byte]]): Unit =
    message('D') {
      int16(values.length)
      values.foreach { v =>
        if v == null then
          int32(-1)
        else
          int32(v.length)
          bytes(v)
      }
    }

  def commandComplete(tag: String): Unit = message('C')(cstring(tag))
  def parseComplete(): Unit              = message('1') {}
  def bindComplete(): Unit               = message('2') {}
  def closeComplete(): Unit              = message('3') {}
  def noData(): Unit                     = message('n') {}
  def portalSuspended(): Unit            = message('s') {}

  def parameterDescription(oids: Seq[Int]): Unit =
    message('t') {
      int16(oids.size)
      oids.foreach(int32)
    }

  def emptyQuery(): Unit = message('I') {}

  def error(e: PgError): Unit =
    message('E') {
      byte('S')
      cstring(e.severity)
      byte('V')
      cstring(e.severity)
      byte('C')
      cstring(e.state.code)
      byte('M')
      cstring(e.getMessage)
      byte(0)
    }

  def notice(message: String): Unit =
    this.message('N') {
      byte('S')
      cstring("WARNING")
      byte('V')
      cstring("WARNING")
      byte('C')
      cstring(SqlState.Warning.code)
      byte('M')
      cstring(message)
      byte(0)
    }

  def flush(): Unit =
    out.write(buf, 0, pos)
    out.flush()
    pos = 0
    if buf.length > 1024 * 1024 then
      buf = new Array[Byte](8192)

end PgWriter
