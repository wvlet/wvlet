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
package wvlet.lang.oltp

import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.ConnectorConfig
import wvlet.uni.http.Http
import wvlet.uni.http.HttpHeader
import wvlet.uni.http.HttpServer
import wvlet.uni.http.HttpStatus
import wvlet.uni.http.HttpSyncClient
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.log.LogSupport
import wvlet.uni.rx.Rx

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8

/**
  * The HTTP protocol between a log writer and a [[LogNode]]. Every request is a POST. Its numbers
  * and ids are in the query, with the log's `group` and the writer's `epoch` in all but the first,
  * and records are in the body, framed as in [[TxnRecordCodec]]:
  *
  *   - `/log/info`: the answer is the node's disk, its log's group, or an empty one, for how many
  *     milliseconds it hasn't heard from the writer, and the epoch it promised (8 bytes each). The
  *     writer sends its `group` and `epoch`, and others don't.
  *   - `/log/seal`: the answer is 0 for a node that promised a later epoch, or 1, the node's id (4
  *     bytes), its log's epoch, start, and length, for how many milliseconds it hadn't heard from
  *     the writer before (8 bytes each), and its disk.
  *   - `/log/read?version=v&bytes=n`: the answer is records from v on.
  *   - `/log/deliver?start=s&archived=0|1&base=b` with the records after `s`: the answer is a tag
  *     (0 taken, 1 stale, 2 fenced, 3 staged, 4 missing), the numbers of the [[Delivery]], and the
  *     node's disk.
  *   - `/log/truncate?version=v`: no answer body.
  *
  * Every path starts with the version of this protocol, so that builds with another one refuse each
  * other. A server with a token answers 401 to a request that doesn't carry it as
  * `Authorization: Bearer <token>`.
  */
object LogNodeWire:
  /** A part of a log has less, but for a single record, which may take this much */
  val maxBodyBytes: Int = (1 << 30) + (1 << 20)

  /** The version of the protocol, before every path */
  val prefix = "/v1/log"

  private def putText(b: ByteBuffer, s: Array[Byte]): ByteBuffer = b.putInt(s.length).put(s)
  private def readText(b: ByteBuffer): String = String(TxnRecordCodec.readBytes(b), UTF_8)

  def encodeInfo(i: LogNodeInfo): Array[Byte] =
    val disk  = i.disk.getBytes(UTF_8)
    val group = i.group.getOrElse("").getBytes(UTF_8)
    val b     = ByteBuffer.allocate(24 + disk.length + group.length)
    putText(putText(b, disk), group).putLong(i.silentMillis).putLong(i.promised).array()

  def decodeInfo(a: Array[Byte]): LogNodeInfo =
    TxnRecordCodec.reading("The answer of a log node") {
      val b    = ByteBuffer.wrap(a)
      val disk = readText(b)
      LogNodeInfo(disk, Some(readText(b)).filter(_.nonEmpty), b.getLong(), b.getLong())
    }

  def encodeSeal(r: Option[SealReply]): Array[Byte] =
    r match
      case None =>
        Array[Byte](0)
      case Some(r) =>
        val disk = r.disk.getBytes(UTF_8)
        val b    = ByteBuffer.allocate(1 + 4 + 32 + 4 + disk.length)
        b.put(1.toByte)
          .putInt(r.node)
          .putLong(r.epoch)
          .putLong(r.start)
          .putLong(r.length)
          .putLong(r.silentMillis)
        putText(b, disk).array()

  def decodeSeal(a: Array[Byte]): Option[SealReply] =
    TxnRecordCodec.reading("The answer of a log node") {
      val b = ByteBuffer.wrap(a)
      if b.get() == 0 then
        None
      else
        val node   = b.getInt()
        val epoch  = b.getLong()
        val start  = b.getLong()
        val length = b.getLong()
        val silent = b.getLong()
        if start < 0 || length < start then
          throw StatusCode
            .CORRUPTED_LOG_RECORD
            .newException(s"A log node answered with a log from ${start} to ${length}")
        Some(SealReply(node, readText(b), epoch, start, length, silent))
    }

  def encodeDelivery(r: DeliveryReply): Array[Byte] =
    val disk = r.disk.getBytes(UTF_8)
    val b    = ByteBuffer.allocate(17 + 4 + disk.length)
    r.delivery match
      case Delivery.Taken(n) =>
        b.put(0.toByte).putLong(n).putLong(0)
      case Delivery.Stale(e, n) =>
        b.put(1.toByte).putLong(e).putLong(n)
      case Delivery.Fenced(p) =>
        b.put(2.toByte).putLong(p).putLong(0)
      case Delivery.Staged(n) =>
        b.put(3.toByte).putLong(n).putLong(0)
      case Delivery.Missing =>
        b.put(4.toByte).putLong(0).putLong(0)
    putText(b, disk).array()

  def decodeDelivery(a: Array[Byte]): DeliveryReply =
    TxnRecordCodec.reading("The answer of a log node") {
      val b        = ByteBuffer.wrap(a)
      val tag      = b.get()
      val x        = b.getLong()
      val y        = b.getLong()
      val disk     = readText(b)
      val delivery =
        tag match
          case 0 =>
            Delivery.Taken(x)
          case 1 =>
            Delivery.Stale(x, y)
          case 2 =>
            Delivery.Fenced(x)
          case 3 =>
            Delivery.Staged(x)
          case 4 =>
            Delivery.Missing
          case other =>
            throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"Unknown delivery answer ${other}")
      DeliveryReply(disk, delivery)
    }

end LogNodeWire

/** Serves a [[LogNode]] over HTTP with uni's server; port 0 picks a free port */
object LogNodeServer extends LogSupport:
  /**
    * @param token
    *   what every request must carry. Whoever reaches a node without one can read and replace the
    *   log, so another host than loopback needs it
    */
  def start(
      node: LogNodeClient,
      host: String = "127.0.0.1",
      port: Int = 0,
      token: Option[String] = None
  ): HttpServer =
    if token.exists(_.isBlank) || token.isEmpty && !ConnectorConfig.isLoopbackHost(host) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"A log node needs a token to listen on ${host}, which other hosts reach")
    Http
      .server
      .withName(s"oltp-log-node-${node.id}")
      .withHost(host)
      .withPort(port)
      .withMaxContentLength(LogNodeWire.maxBodyBytes)
      .withRxHandler { (req: Request) =>
        Rx.single(
          if token.forall(isSentBy(req, _)) then
            handle(node, req)
          else
            Response(HttpStatus.Unauthorized_401).withTextContent("The token is missing or wrong")
        )
      }
      .start()

  end start

  private def isSentBy(req: Request, token: String): Boolean =
    req.headerValues(HttpHeader.Authorization) match
      case Seq(v) =>
        isSame(v.getBytes(UTF_8), s"Bearer ${token}".getBytes(UTF_8))
      case _ =>
        false

  // Takes as long whichever byte differs. Scala Native has no MessageDigest.isEqual
  private def isSame(a: Array[Byte], b: Array[Byte]): Boolean =
    a.length == b.length && a.indices.foldLeft(0)((d, i) => d | (a(i) ^ b(i))) == 0

  private def handle(node: LogNodeClient, req: Request): Response =
    def param(name: String): String = req
      .getQueryParam(name)
      .getOrElse(throw StatusCode.INVALID_ARGUMENT.newException(s"No ${name} in ${req.uri}"))
    def num(name: String): Long = param(name)
      .toLongOption
      .getOrElse(throw StatusCode.INVALID_ARGUMENT.newException(s"No ${name} in ${req.uri}"))
    def to = LogEpoch(param("group"), num("epoch"))
    try
      req.path.stripPrefix(LogNodeWire.prefix) match
        case "/info" =>
          Response
            .ok
            .withBytesContent(
              LogNodeWire.encodeInfo(node.info(req.getQueryParam("epoch").map(_ => to)))
            )
        case "/seal" =>
          Response.ok.withBytesContent(LogNodeWire.encodeSeal(node.seal(to)))
        case "/read" =>
          val records = node.read(to, num("version"), num("bytes"))
          Response.ok.withBytesContent(TxnRecordCodec.encode(records))
        case "/deliver" =>
          val records = TxnRecordCodec.decodeAll(req.content.toContentBytes)
          val part    = LogPart(num("start"), num("archived") == 1, num("base"), records)
          Response.ok.withBytesContent(LogNodeWire.encodeDelivery(node.deliver(to, part)))
        case "/truncate" =>
          node.truncateBefore(to, num("version"))
          Response.noContent
        case other =>
          Response(HttpStatus.NotFound_404).withTextContent(s"No route ${other}")
    catch
      case e: Throwable =>
        warn(s"Log node ${node.id} failed ${req.path}: ${e.getMessage}")
        Response(HttpStatus.InternalServerError_500).withTextContent(String.valueOf(e.getMessage))

  end handle

end LogNodeServer

/**
  * A [[LogNodeClient]] for a node behind a [[LogNodeServer]] at `baseUri`. A request that fails or
  * times out throws, which the writer counts as a node that did not answer.
  */
class RemoteLogNode(
    val id: Int,
    baseUri: String,
    timeoutMillis: Long = 10000,
    token: Option[String] = None
) extends LogNodeClient
    with AutoCloseable:
  private val http: HttpSyncClient =
    Http
      .client
      .withBaseUri(baseUri)
      .withConnectTimeoutMillis(timeoutMillis)
      .withReadTimeoutMillis(timeoutMillis)
      .withMaxResponseBytes(LogNodeWire.maxBodyBytes)
      .noRetry
      .newSyncClient

  private def post(path: String, body: Array[Byte] = Array.emptyByteArray): Array[Byte] =
    val req  = Request.post(LogNodeWire.prefix + path).withBytesContent(body)
    val resp = http.send(
      token.fold(req)(t => req.setHeader(HttpHeader.Authorization, s"Bearer ${t}"))
    )
    if !resp.isSuccessful then
      throw StatusCode
        .INTERNAL_ERROR
        .newException(s"Log node ${id} answered ${resp.statusCode}: ${resp.contentAsString}")
    resp.content.toContentBytes

  private def query(to: LogEpoch): String = s"group=${to.group}&epoch=${to.epoch}"

  override def info(by: Option[LogEpoch]): LogNodeInfo = LogNodeWire.decodeInfo(
    post(by.fold("/info")(to => s"/info?${query(to)}"))
  )

  override def seal(to: LogEpoch): Option[SealReply] = LogNodeWire.decodeSeal(
    post(s"/seal?${query(to)}")
  )

  override def read(to: LogEpoch, version: Long, maxBytes: Long): IndexedSeq[TxnRecord] =
    TxnRecordCodec.decodeAll(post(s"/read?${query(to)}&version=${version}&bytes=${maxBytes}"))

  override def deliver(to: LogEpoch, part: LogPart): DeliveryReply =
    val archived =
      if part.fromArchive then
        1
      else
        0
    LogNodeWire.decodeDelivery(
      post(
        s"/deliver?${query(to)}&start=${part.start}&archived=${archived}&base=${part.base}",
        TxnRecordCodec.encode(part.records)
      )
    )

  override def truncateBefore(to: LogEpoch, version: Long): Unit = post(
    s"/truncate?${query(to)}&version=${version}"
  )

  override def close(): Unit = http.close()

end RemoteLogNode
