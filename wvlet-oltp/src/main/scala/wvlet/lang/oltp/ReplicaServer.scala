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
import wvlet.lang.api.WvletLangException
import wvlet.uni.http.Http
import wvlet.uni.http.HttpException
import wvlet.uni.http.HttpMaxRetryException
import wvlet.uni.http.HttpServer
import wvlet.uni.http.HttpStatus
import wvlet.uni.http.HttpSyncClient
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.log.LogSupport
import wvlet.uni.rx.Rx

import java.nio.ByteBuffer

/**
  * The HTTP protocol between a store and its client replicas. Every request is a POST with its
  * numbers in the query:
  *
  *   - `/replica/tail?from=v&max=n&wait=ms&replica=id&ckpt=c`: a tag (1 byte: 0 for records, 1 when
  *     the store no longer holds `v`), the store's current version (8 bytes), the lease period in
  *     ms (8 bytes), whether it renewed the lease (1 byte), then up to `n` committed records from
  *     version `v` on, framed as in [[TxnRecordCodec]]. It waits up to `wait` ms for a record when
  *     `v` is not committed yet. With `replica` and `ckpt`, it first renews that replica's lease on
  *     checkpoints at or above `c` ([[CheckpointLeases]]); it refuses when a collection may have
  *     deleted `c`.
  *   - `/replica/commit` with a [[CommitRequest]] in the body: the version (8 bytes), or 409
  *     Conflict with the reason.
  */
object ReplicaWire:
  val maxBodyBytes: Int = 256 << 20

  def encodeRequest(r: CommitRequest): Array[Byte] =
    val out                   = java.io.ByteArrayOutputStream()
    def bytes(b: Bytes): Unit =
      out.write(ByteBuffer.allocate(4).putInt(b.length).array())
      out.write(b.unsafeArray)
    def int(n: Int): Unit = out.write(ByteBuffer.allocate(4).putInt(n).array())
    out.write(r.iso.ordinal)
    out.write(ByteBuffer.allocate(8).putLong(r.readVersion).array())
    int(r.pointReads.size)
    r.pointReads.foreach(bytes)
    int(r.rangeReads.size)
    r.rangeReads
      .foreach { kr =>
        bytes(kr.from)
        kr.until match
          case Some(u) =>
            out.write(1)
            bytes(u)
          case None =>
            out.write(0)
      }
    int(r.writes.size)
    r.writes
      .foreach { w =>
        bytes(w.key)
        w.value match
          case Some(v) =>
            out.write(1)
            bytes(v)
          case None =>
            out.write(0)
      }
    out.toByteArray

  end encodeRequest

  def decodeRequest(a: Array[Byte]): CommitRequest =
    TxnRecordCodec.reading("A commit request") {
      val b                    = ByteBuffer.wrap(a)
      def bytes(): Bytes       = Bytes.wrap(TxnRecordCodec.readBytes(b))
      def opt(): Option[Bytes] =
        if b.get() == 0 then
          None
        else
          Some(bytes())
      val iso    = Isolation.fromOrdinal(b.get().toInt)
      val rv     = b.getLong()
      val points = IndexedSeq.fill(TxnRecordCodec.readCount(b, 4))(bytes())
      val ranges =
        IndexedSeq.fill(TxnRecordCodec.readCount(b, 5)) {
          val from = bytes()
          KeyRange(from, opt())
        }
      val writes =
        IndexedSeq.fill(TxnRecordCodec.readCount(b, 5)) {
          val k = bytes()
          Write(k, opt())
        }
      CommitRequest(iso, rv, points, ranges, writes)
    }

end ReplicaWire

/**
  * Serves an [[OltpStore]]'s log tail and commit path to client replicas with uni's HTTP server;
  * port 0 picks a free port. The tail comes from the store, which knows which records are
  * acknowledged, not from log nodes, which may hold records a later epoch drops.
  */
object ReplicaServer extends LogSupport:
  /** The longest a tail request waits for a new record */
  val maxWaitMillis = 2000L

  def start(store: OltpStore, host: String = "127.0.0.1", port: Int = 0): HttpServer = Http
    .server
    .withName("oltp-replica")
    .withHost(host)
    .withPort(port)
    .withMaxContentLength(ReplicaWire.maxBodyBytes)
    .withRxHandler((req: Request) => Rx.single(handle(store, req)))
    .start()

  private def handle(store: OltpStore, req: Request): Response =
    def num(name: String, default: Option[Long] = None): Long = req
      .getQueryParam(name)
      .flatMap(_.toLongOption)
      .orElse(default)
      .getOrElse(throw StatusCode.INVALID_ARGUMENT.newException(s"No ${name} in ${req.uri}"))
    try
      req.path match
        case "/replica/tail" =>
          val from   = num("from")
          val max    = num("max", Some(10000)).toInt.max(1)
          val wait   = num("wait", Some(0)).min(maxWaitMillis)
          val leases = store.checkpointLeases
          val leased = req.getQueryParam("replica").forall(id => leases.renew(id, num("ckpt")))
          val flag   =
            (
              if leased then
                1
              else
                0
            ).toByte
          store.waitFor(from, wait)
          val current = store.currentVersion
          store.tailFrom(from, max) match
            case Some(records) =>
              val buf = ByteBuffer.allocate(18 + records.map(TxnRecordCodec.encodedSize).sum)
              buf.put(0.toByte).putLong(current).putLong(leases.leaseMillis).put(flag)
              records.foreach(TxnRecordCodec.encode(_, buf))
              Response.ok.withBytesContent(buf.array())
            case None =>
              val buf = ByteBuffer.allocate(18)
              buf.put(1.toByte).putLong(current).putLong(leases.leaseMillis).put(flag)
              Response.ok.withBytesContent(buf.array())
        case "/replica/commit" =>
          val v = store.commit(ReplicaWire.decodeRequest(req.content.toContentBytes))
          Response.ok.withBytesContent(ByteBuffer.allocate(8).putLong(v).array())
        case other =>
          Response(HttpStatus.NotFound_404).withTextContent(s"No route ${other}")
    catch
      case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
        Response(HttpStatus.Conflict_409).withTextContent(String.valueOf(e.getMessage))
      case e: Throwable =>
        warn(s"Replica request ${req.path} failed: ${e.getMessage}")
        Response(HttpStatus.InternalServerError_500).withTextContent(String.valueOf(e.getMessage))
    end try

  end handle

end ReplicaServer

/**
  * A tail answer: the store's current version, its lease period, whether it renewed the lease, and
  * the records from the requested version on, or None when the store no longer holds that version
  */
case class TailBatch(
    storeVersion: Long,
    leaseMillis: Long,
    leased: Boolean,
    records: Option[IndexedSeq[TxnRecord]]
)

/** The client side of [[ReplicaServer]] at `baseUri` */
class RemoteStore(baseUri: String, timeoutMillis: Long = 30000) extends AutoCloseable:
  private val http: HttpSyncClient =
    Http
      .client
      .withBaseUri(baseUri)
      .withConnectTimeoutMillis(timeoutMillis)
      .withReadTimeoutMillis(timeoutMillis + ReplicaServer.maxWaitMillis)
      .withMaxResponseBytes(ReplicaWire.maxBodyBytes)
      .noRetry
      .newSyncClient

  /**
    * Records from version `from` on, waiting up to `waitMillis` for one. With `lease` (a replica id
    * and a checkpoint version), it renews that replica's lease first.
    */
  def tail(
      from: Long,
      max: Int,
      waitMillis: Long,
      lease: Option[(String, Long)] = None
  ): TailBatch =
    val leaseParams = lease.map((id, c) => s"&replica=${id}&ckpt=${c}").getOrElse("")
    send(
      Request.post(s"/replica/tail?from=${from}&max=${max}&wait=${waitMillis}${leaseParams}")
    ) match
      case Right(body) =>
        val b       = ByteBuffer.wrap(body)
        val hasRecs = b.get() == 0
        val current = b.getLong()
        val lease   = b.getLong()
        val leased  = b.get() == 1
        TailBatch(
          current,
          lease,
          leased,
          Option.when(hasRecs)(TxnRecordCodec.decodeAll(body.drop(18)))
        )
      case Left((status, msg)) =>
        throw failed(status, msg)

  /** Commits `req` through the store and returns its version */
  def commit(req: CommitRequest): Long =
    send(Request.post("/replica/commit").withBytesContent(ReplicaWire.encodeRequest(req))) match
      case Right(body) =>
        ByteBuffer.wrap(body).getLong()
      case Left((HttpStatus.Conflict_409, msg)) =>
        throw StatusCode.COMMIT_CONFLICT.newException(msg)
      case Left((status, msg)) =>
        throw failed(status, msg)

  /** The body of a successful answer, or the status and message of an error answer */
  private def send(req: Request): Either[(HttpStatus, String), Array[Byte]] =
    try
      val resp = http.send(req)
      if resp.isSuccessful then
        Right(resp.content.toContentBytes)
      else
        Left(resp.status -> resp.contentAsString.getOrElse(""))
    catch
      case e: HttpException if e.status.nonEmpty =>
        Left(e.status.get -> e.getMessage)
      case e: HttpMaxRetryException =>
        Left(e.response.status -> e.getMessage)

  private def failed(status: HttpStatus, msg: String) = StatusCode
    .INTERNAL_ERROR
    .newException(s"The store answered ${status.code}: ${msg}")

  override def close(): Unit = http.close()

end RemoteStore
