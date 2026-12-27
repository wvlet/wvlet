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
import wvlet.uni.http.Http
import wvlet.uni.http.HttpServer
import wvlet.uni.http.HttpStatus
import wvlet.uni.http.HttpSyncClient
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.log.LogSupport
import wvlet.uni.rx.Rx

import java.nio.ByteBuffer

/**
  * The HTTP protocol between a log writer and a [[LogNode]]. Every request is a POST with its
  * numbers in the query and records in the body, framed as in [[TxnRecordCodec]]:
  *
  *   - `/log/seal?epoch=e`: the answer is 0 for a node that promised a later epoch, or 1, the
  *     node's id (4 bytes), its log's epoch and start (8 bytes each), and its records.
  *   - `/log/deliver?epoch=e&start=s` with the records after `s`: the answer is a tag (0 taken, 1
  *     stale, 2 fenced) and the numbers of the [[Delivery]].
  *   - `/log/truncate?version=v`: no answer body.
  */
object LogNodeWire:
  val maxBodyBytes: Int = 256 << 20

  def encodeSeal(r: Option[SealReply]): Array[Byte] =
    r match
      case None =>
        Array[Byte](0)
      case Some(r) =>
        val records = TxnRecordCodec.encode(r.records)
        val b       = ByteBuffer.allocate(1 + 4 + 16 + records.length)
        b.put(1.toByte).putInt(r.node).putLong(r.epoch).putLong(r.start).put(records)
        b.array()

  def decodeSeal(a: Array[Byte]): Option[SealReply] =
    TxnRecordCodec.reading("The answer of a log node") {
      val b = ByteBuffer.wrap(a)
      if b.get() == 0 then
        None
      else
        val node  = b.getInt()
        val epoch = b.getLong()
        val start = b.getLong()
        Some(SealReply(node, epoch, start, TxnRecordCodec.decodeAll(a.drop(b.position()))))
    }

  def encodeDelivery(d: Delivery): Array[Byte] =
    val b = ByteBuffer.allocate(17)
    d match
      case Delivery.Taken(n) =>
        b.put(0.toByte).putLong(n).putLong(0)
      case Delivery.Stale(e, n) =>
        b.put(1.toByte).putLong(e).putLong(n)
      case Delivery.Fenced(p) =>
        b.put(2.toByte).putLong(p).putLong(0)
    b.array()

  def decodeDelivery(a: Array[Byte]): Delivery =
    TxnRecordCodec.reading("The answer of a log node") {
      val b   = ByteBuffer.wrap(a)
      val tag = b.get()
      val x   = b.getLong()
      val y   = b.getLong()
      tag match
        case 0 =>
          Delivery.Taken(x)
        case 1 =>
          Delivery.Stale(x, y)
        case 2 =>
          Delivery.Fenced(x)
        case other =>
          throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"Unknown delivery answer ${other}")
    }

end LogNodeWire

/** Serves a [[LogNode]] over HTTP with uni's server; port 0 picks a free port */
object LogNodeServer extends LogSupport:
  def start(node: LogNodeClient, host: String = "127.0.0.1", port: Int = 0): HttpServer = Http
    .server
    .withName(s"oltp-log-node-${node.id}")
    .withHost(host)
    .withPort(port)
    .withMaxContentLength(LogNodeWire.maxBodyBytes)
    .withRxHandler((req: Request) => Rx.single(handle(node, req)))
    .start()

  private def handle(node: LogNodeClient, req: Request): Response =
    def num(name: String): Long = req
      .getQueryParam(name)
      .flatMap(_.toLongOption)
      .getOrElse(throw StatusCode.INVALID_ARGUMENT.newException(s"No ${name} in ${req.uri}"))
    try
      req.path match
        case "/log/seal" =>
          Response.ok.withBytesContent(LogNodeWire.encodeSeal(node.seal(num("epoch"))))
        case "/log/deliver" =>
          val records = TxnRecordCodec.decodeAll(req.content.toContentBytes)
          val d       = node.deliver(num("epoch"), num("start"), records)
          Response.ok.withBytesContent(LogNodeWire.encodeDelivery(d))
        case "/log/truncate" =>
          node.truncateBefore(num("version"))
          Response.noContent
        case other =>
          Response(HttpStatus.NotFound_404).withTextContent(s"No route ${other}")
    catch
      case e: Throwable =>
        warn(s"Log node ${node.id} failed ${req.path}: ${e.getMessage}")
        Response(HttpStatus.InternalServerError_500).withTextContent(String.valueOf(e.getMessage))

end LogNodeServer

/**
  * A [[LogNodeClient]] for a node behind a [[LogNodeServer]] at `baseUri`. A request that fails or
  * times out throws, which the writer counts as a node that did not answer.
  */
class RemoteLogNode(val id: Int, baseUri: String, timeoutMillis: Long = 10000)
    extends LogNodeClient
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

  private def post(uri: String, body: Array[Byte] = Array.emptyByteArray): Array[Byte] =
    val resp = http.send(Request.post(uri).withBytesContent(body))
    if !resp.isSuccessful then
      throw StatusCode
        .INTERNAL_ERROR
        .newException(s"Log node ${id} answered ${resp.statusCode}: ${resp.contentAsString}")
    resp.content.toContentBytes

  override def seal(epoch: Long): Option[SealReply] = LogNodeWire.decodeSeal(
    post(s"/log/seal?epoch=${epoch}")
  )

  override def deliver(epoch: Long, start: Long, records: IndexedSeq[TxnRecord]): Delivery =
    LogNodeWire.decodeDelivery(
      post(s"/log/deliver?epoch=${epoch}&start=${start}", TxnRecordCodec.encode(records))
    )

  override def truncateBefore(version: Long): Unit = post(s"/log/truncate?version=${version}")

  override def close(): Unit = http.close()

end RemoteLogNode
