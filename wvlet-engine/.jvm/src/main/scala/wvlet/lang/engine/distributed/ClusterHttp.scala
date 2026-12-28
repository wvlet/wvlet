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
package wvlet.lang.engine.distributed

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import com.sun.net.httpserver.HttpsConfigurator
import com.sun.net.httpserver.HttpsServer
import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.exec.WireInput
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.uni.log.LogSupport

import java.io.DataInputStream
import java.io.DataOutputStream
import java.net.HttpURLConnection
import java.net.InetSocketAddress
import java.net.URI
import java.net.URLDecoder
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.Flow
import java.util.concurrent.atomic.AtomicLong
import javax.net.ssl.HttpsURLConnection

/**
  * Plain HTTP for a cluster whose workers run in other processes (`design/distributed.md`, Pull
  * protocol): JDK's HTTP server and client, binary bodies ([[ClusterWire]]), and a shared secret in
  * the [[ClusterHttp.TokenHeader]] header of every request.
  */
object ClusterHttp:
  final val TokenHeader = "X-Wvlet-Cluster-Token"

  /** The answer to a request: a status and a body */
  final case class Reply(
      status: Int,
      body: Array[Byte],
      contentType: String = "application/octet-stream"
  )

  object Reply:
    def ok(f: DataOutputStream => Unit): Reply = Reply(200, ClusterWire.write(f))

    def text(status: Int, body: String, contentType: String = "text/plain; charset=utf-8"): Reply =
      Reply(status, body.getBytes(StandardCharsets.UTF_8), contentType)

  def encode(s: String): String = URLEncoder.encode(s, StandardCharsets.UTF_8)
  def decode(s: String): String = URLDecoder.decode(s, StandardCharsets.UTF_8)

  /** The query parameters of `uri` */
  def params(uri: URI): Map[String, String] =
    Option(uri.getRawQuery)
      .toSeq
      .flatMap(_.split('&'))
      .flatMap { kv =>
        kv.split("=", 2) match
          case Array(k, v) =>
            Some(decode(k) -> decode(v))
          case _ =>
            None
      }
      .toMap

  // Set before the first JDK server of the process, which reads it once
  private def noDelay(): Unit =
    val name = "sun.net.httpserver.nodelay"
    if System.getProperty(name) == null then
      System.setProperty(name, "true")

  /**
    * An HTTP server on `host:port` (port 0: any free port) that checks the shared `token` and
    * passes each request's method, path segments, query parameters, and body to `handle`. Long
    * polls hold a thread each, so requests run on a cached thread pool.
    *
    * `GET /health` and `GET /ready` need no token: probes can't send one, and they answer only
    * whether the process serves requests and `ready` holds.
    */
  final class Server(
      host: String,
      port: Int,
      token: ClusterToken,
      name: String,
      handle: (String, IndexedSeq[String], Map[String, String], Array[Byte]) => Reply,
      ready: () => Boolean = () => true,
      tls: Option[ClusterTls] = None
  ) extends AutoCloseable
      with LogSupport:
    private val server =
      noDelay()
      val address = InetSocketAddress(host, port)
      tls match
        case Some(t) =>
          val s = HttpsServer.create(address, 128)
          s.setHttpsConfigurator(HttpsConfigurator(t.context))
          s
        case None =>
          HttpServer.create(address, 128)

    private val executor = Executors.newCachedThreadPool { r =>
      val t = Thread(r, s"wvlet-${name}-http")
      t.setDaemon(true)
      t
    }

    server.createContext("/", (ex: HttpExchange) => serve(ex))
    server.setExecutor(executor)
    server.start()

    /** The port the server listens on */
    def boundPort: Int = server.getAddress.getPort

    private def serve(ex: HttpExchange): Unit =
      try
        val headers = ex.getRequestHeaders
        // Metrics scrapers send a bearer token
        val sent = Option(headers.getFirst(TokenHeader))
          .orElse(
            Option(headers.getFirst("Authorization"))
              .filter(_.startsWith("Bearer "))
              .map(_.stripPrefix("Bearer ").trim)
          )
          .getOrElse("")
        val rawPath = ex.getRequestURI.getRawPath
        val isGet   = ex.getRequestMethod == "GET"
        val reply   =
          if isGet && rawPath == "/health" then
            Reply.text(200, "ok\n")
          else if isGet && rawPath == "/ready" then
            if ready() then
              Reply.text(200, "ready\n")
            else
              Reply.text(503, "not ready\n")
          else if !token.accepts(sent) then
            Reply(401, Array.emptyByteArray)
          else
            val body = ex.getRequestBody.readAllBytes()
            val path = rawPath.split('/').filter(_.nonEmpty).map(decode)
            try
              handle(ex.getRequestMethod, path.toIndexedSeq, params(ex.getRequestURI), body)
            catch
              case e: Exception =>
                warn(s"${name} failed to answer ${ex.getRequestURI}: ${e}")
                Reply(500, ClusterWire.write(out => ClusterWire.writeError(out, e)))
        ex.getResponseHeaders.set("Content-Type", reply.contentType)
        ex.sendResponseHeaders(
          reply.status,
          if reply.body.isEmpty then
            -1
          else
            reply.body.length
        )
        if reply.body.nonEmpty then
          ex.getResponseBody.write(reply.body)
      catch
        case e: java.io.IOException =>
          debug(s"${name}: ${e.getMessage}")
      finally
        ex.close()

    def close(): Unit =
      server.stop(0)
      executor.shutdownNow()

  end Server

  /** The size of the pieces a [[Client]] writes a large body in */
  final val WriteBytes = 64 * 1024

  /**
    * `body` in pieces of [[WriteBytes]]. The JDK's own publisher cuts it into 16 KB, which
    * overflows the receive queue of a Linux host now and then, and a segment dropped there can cost
    * 200 ms
    */
  private[distributed] def largeWrites(body: Array[Byte]): HttpRequest.BodyPublisher =
    val pieces = (0 until body.length by WriteBytes).map(i =>
      ByteBuffer.wrap(body, i, math.min(WriteBytes, body.length - i)).slice()
    )
    HttpRequest
      .BodyPublishers
      .fromPublisher(
        subscriber =>
          subscriber.onSubscribe(
            new Flow.Subscription:
              private val demand = AtomicLong()
              private var next   = 0
              @volatile
              private var cancelled = false

              def request(n: Long): Unit =
                if n <= 0 then
                  cancelled = true
                  subscriber.onError(IllegalArgumentException(s"request(${n})"))
                // A request made from onNext only adds to the demand of the loop that called it
                else if demand.getAndAccumulate(n, (a, b) => math.max(a + b, a)) == 0 then
                  var left = demand.get()
                  while left > 0 && !cancelled do
                    subscriber.onNext(pieces(next).duplicate())
                    next += 1
                    if next == pieces.size then
                      cancelled = true
                      subscriber.onComplete()
                    left = demand.decrementAndGet()

              def cancel(): Unit = cancelled = true
          ),
        body.length
      )

  end largeWrites

  /** Sends requests to [[Server]]s with the shared token */
  trait Requests:
    /**
      * Send `body` to `uri` with `method`, waiting up to `timeoutMillis` for the answer. A failed
      * request throws an IOException; an answer other than 200 throws the error in its body
      */
    def send(method: String, uri: URI, body: Array[Byte], timeoutMillis: Long): Array[Byte]

  private def answer(uri: URI, status: Int, body: Array[Byte]): Array[Byte] =
    status match
      case 200 =>
        body
      case 401 =>
        throw StatusCode
          .PERMISSION_DENIED
          .newException(s"${uri.getHost}:${uri.getPort} refused the cluster token")
      case s if body.nonEmpty =>
        throw ClusterWire.read(body)(ClusterWire.readError)
      case s =>
        throw java.io.IOException(s"HTTP ${s} from ${uri}")

  /** Idle connections a [[BlockingClient]] keeps to each server; the JDK's default is 5 */
  private final val IdleConnections = 64

  // Set before the first HttpURLConnection of the process ends, which reads it once
  private def keepConnections(): Unit =
    val name = "http.maxConnections"
    if System.getProperty(name) == null then
      System.setProperty(name, IdleConnections.toString)

  /**
    * A client whose callers each read their answer from the socket themselves. The one selector
    * thread of a [[Client]] reads the answers of all its callers, which limits them to what one
    * core copies. An interrupt doesn't end a request, and `timeoutMillis` limits each wait for
    * bytes
    */
  final class BlockingClient(
      token: ClusterToken,
      tls: Option[ClusterTls] = None,
      connectTimeoutMillis: Int = 5_000
  ) extends Requests:
    keepConnections()
    // One instance: the JDK reuses a connection only for the same factory
    private val sockets = tls.map(_.context.getSocketFactory)

    def send(method: String, uri: URI, body: Array[Byte], timeoutMillis: Long): Array[Byte] =
      tls.foreach(_.refresh())
      val c = uri.toURL.openConnection().asInstanceOf[HttpURLConnection]
      c match
        case s: HttpsURLConnection =>
          sockets.foreach(s.setSSLSocketFactory)
        case _ =>
      c.setRequestMethod(method)
      c.setConnectTimeout(connectTimeoutMillis)
      c.setReadTimeout(math.min(timeoutMillis, Int.MaxValue).toInt)
      c.setInstanceFollowRedirects(false)
      c.setUseCaches(false)
      c.setRequestProperty(TokenHeader, token.current)
      if method != "GET" then
        c.setDoOutput(true)
        val out = c.getOutputStream
        out.write(body)
        out.close()
      val status = c.getResponseCode
      answer(uri, status, readBody(uri, c, status))

    // Read to the end and closed, so that the connection serves the next request
    private def readBody(uri: URI, c: HttpURLConnection, status: Int): Array[Byte] =
      val in =
        if status >= 400 then
          c.getErrorStream
        else
          c.getInputStream
      if in == null then
        Array.emptyByteArray
      else
        try
          val n = c.getContentLength
          if n < 0 then
            in.readAllBytes()
          else
            val bytes = new Array[Byte](n)
            val read  = in.readNBytes(bytes, 0, n)
            if read < n then
              throw java.io.EOFException(s"${uri} ended after ${read} of ${n} bytes")
            bytes
        finally
          in.close()

  end BlockingClient

  /**
    * A client of [[Server]]s, sending the shared `token`. With `writesLarge`, it writes large
    * bodies in pieces of [[WriteBytes]]
    */
  final class Client(
      token: ClusterToken,
      tls: Option[ClusterTls] = None,
      connectTimeoutMillis: Long = 5_000,
      writesLarge: Boolean = true
  ) extends Requests:
    private val client =
      val b = HttpClient
        .newBuilder()
        .connectTimeout(Duration.ofMillis(connectTimeoutMillis))
        .version(HttpClient.Version.HTTP_1_1)
      tls.foreach(t => b.sslContext(t.context))
      b.build()

    def send(method: String, uri: URI, body: Array[Byte], timeoutMillis: Long): Array[Byte] =
      tls.foreach(_.refresh())
      val req = HttpRequest
        .newBuilder(uri)
        .timeout(Duration.ofMillis(timeoutMillis))
        .header(TokenHeader, token.current)
        .method(
          method,
          if writesLarge && body.length > WriteBytes then
            largeWrites(body)
          else
            HttpRequest.BodyPublishers.ofByteArray(body)
        )
        .build()
      val res = client.send(req, HttpResponse.BodyHandlers.ofByteArray())
      answer(uri, res.statusCode(), res.body())

  end Client

end ClusterHttp

/**
  * Serves a [[CoordinatorApi]] to workers in other processes: `POST /cluster/<call>` with the
  * call's arguments in a [[ClusterWire]] body.
  */
final class CoordinatorServer(
    api: CoordinatorApi,
    host: String,
    port: Int,
    token: ClusterToken,
    tls: Option[ClusterTls] = None
) extends AutoCloseable
    with LogSupport:
  import ClusterHttp.Reply
  import ClusterWire.*

  private val workers = ClusterHttp.Client(token, tls)
  private val refused = ConcurrentHashMap[String, RepeatedFailure]()
  private val server  = ClusterHttp.Server(host, port, token, "coordinator", handle, tls = tls)

  def boundPort: Int = server.boundPort

  private def handle(
      method: String,
      path: IndexedSeq[String],
      params: Map[String, String],
      body: Array[Byte]
  ): Reply =
    def in[A](f: WireInput.Message => A): A = read(body)(f)
    path match
      case IndexedSeq("cluster", "register") =>
        val r = in(readRegistration)
        try
          r.checkBuild()
          checkReachable(r.worker)
          val exchange = api.register(r)
          refused.remove(r.worker.id)
          Reply.ok(writeFolder(_, exchange))
        catch
          // Its heartbeats ask again every second
          case e: WvletLangException if e.statusCode == StatusCode.WORKER_UNREACHABLE =>
            refused
              .computeIfAbsent(r.worker.id, _ => RepeatedFailure())
              .report(e.getMessage)(warn(_))
            Reply(500, write(writeError(_, e)))
      case IndexedSeq("cluster", "heartbeat") =>
        val (worker, load, draining) = in(i => (i.readUTF(), readLoad(i), i.readBoolean()))
        val r                        = api.heartbeat(worker, load, draining)
        Reply.ok(writeHeartbeat(_, r))
      case IndexedSeq("cluster", "lease") =>
        val (worker, leafOnly, wait, call) = in(i =>
          (i.readUTF(), i.readBoolean(), i.readLong(), LeaseCall(i.readLong(), i.readLong()))
        )
        val lease = api.lease(worker, leafOnly, wait, call)
        Reply.ok { out =>
          out.writeBoolean(lease.isDefined)
          lease.foreach(writeLease(out, _))
        }
      case IndexedSeq("cluster", "locate") =>
        val (task, avoid, wait) = in(i => (readTask(i), i.readInt(), i.readLong()))
        val loc                 = api.locate(task, avoid, wait)
        Reply.ok(writeLocation(_, loc))
      case IndexedSeq("cluster", "complete") =>
        val (worker, attempt, stats, keys, files, used) = in(i =>
          (i.readUTF(), readAttempt(i), readStats(i), readKeyColumns(i), readFiles(i), readUsage(i))
        )
        api.complete(worker, attempt, stats, keys, files, used)
        Reply.ok(_ => ())
      case IndexedSeq("cluster", "fail") =>
        val (worker, attempt, error, cause) = in(i =>
          (i.readUTF(), readAttempt(i), readError(i), TaskFailure.valueOf(i.readUTF()))
        )
        api.fail(worker, attempt, error, cause)
        Reply.ok(_ => ())
      case IndexedSeq("cluster", "bloom") =>
        val (query, id) = in(i => (i.readUTF(), i.readLong()))
        Reply(200, api.bloom(query, id))
      case _ =>
        Reply(404, Array.emptyByteArray)
    end match

  end handle

  // Refused as it joins: a query that reads the pages of such a worker would only fail later
  private def checkReachable(w: WorkerInfo): Unit =
    if tls.isDefined && !ClusterTls.isHttps(w.address) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"This cluster uses TLS, but worker ${w.id} doesn't")
    try
      workers.send(
        "GET",
        URI(s"${w.address.stripSuffix("/")}/health"),
        Array.emptyByteArray,
        10_000
      )
    catch
      case e: Exception if !e.isInstanceOf[InterruptedException] =>
        throw ClusterTls.certificateError(e) match
          case Some(why) =>
            StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"The certificate of worker ${w.id} isn't valid for ${w
                    .address}: ${why}. Workers " + "are reached by the host name in --advertise"
              )
          case None =>
            StatusCode
              .WORKER_UNREACHABLE
              .newException(
                s"The server can't reach worker ${w.id} at ${w.address} (${reason(
                    e
                  )}). Set --advertise on the worker to a host name or address that the server and " +
                  "the other workers can reach"
              )

  end checkReachable

  private def reason(e: Exception): String =
    val causes = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).take(20).toSeq
    if causes.exists(_.isInstanceOf[java.nio.channels.UnresolvedAddressException]) then
      "its host name doesn't resolve"
    else
      causes
        .flatMap(c => Option(c.getMessage))
        .headOption
        .getOrElse(
          e match
            case _: java.net.ConnectException =>
              "connection refused"
            case _ =>
              e.getClass.getSimpleName
        )

  def close(): Unit = server.close()

end CoordinatorServer

/**
  * A [[CoordinatorApi]] in another process, at `uri` (`http://host:port`, or https with `tls`).
  * With `packsBlooms`, it reports a task's Bloom filters packed ([[KeyBloom.write]])
  */
final class HttpCoordinatorClient(
    uri: String,
    token: ClusterToken,
    timeoutMillis: Long = 30_000,
    tls: Option[ClusterTls] = None,
    writesLarge: Boolean = true,
    packsBlooms: Boolean = true
) extends CoordinatorApi:
  import ClusterWire.*

  private val client = ClusterHttp.Client(token, tls, writesLarge = writesLarge)
  private val base   = uri.stripSuffix("/")

  // Sooner than other calls, so that a worker is heard again soon after a connection died
  private val heartbeatTimeoutMillis = math.min(timeoutMillis, 10_000L)

  private def send(name: String, waitMillis: Long = 0, timeoutMillis: Long = timeoutMillis)(
      f: DataOutputStream => Unit
  ): Array[Byte] =
    try
      client.send("POST", URI(s"${base}/cluster/${name}"), write(f), timeoutMillis + waitMillis)
    catch
      case e: java.io.IOException =>
        throw CoordinatorUnreachable(e)

  private def call[A](name: String, waitMillis: Long = 0)(f: DataOutputStream => Unit)(
      reply: DataInputStream => A
  ): A = read(send(name, waitMillis)(f))(reply)

  def register(r: WorkerRegistration): Option[ObjectDatabase] =
    call("register")(writeRegistration(_, r))(readFolder)

  def heartbeat(worker: String, load: WorkerLoad, draining: Boolean): HeartbeatReply =
    read(
      send("heartbeat", timeoutMillis = heartbeatTimeoutMillis) { out =>
        out.writeUTF(worker)
        writeLoad(out, load)
        out.writeBoolean(draining)
      }
    )(readHeartbeat)

  def lease(
      worker: String,
      leafOnly: Boolean,
      waitMillis: Long,
      leaseCall: LeaseCall
  ): Option[TaskLease] =
    call("lease", waitMillis) { out =>
      out.writeUTF(worker)
      out.writeBoolean(leafOnly)
      out.writeLong(waitMillis)
      out.writeLong(leaseCall.caller)
      out.writeLong(leaseCall.number)
    } { in =>
      if in.readBoolean() then
        Some(readLease(in))
      else
        None
    }

  def locate(task: ProducerTask, avoid: Int, waitMillis: Long): ProducerLocation =
    call("locate", waitMillis) { out =>
      writeTask(out, task)
      out.writeInt(avoid)
      out.writeLong(waitMillis)
    }(readLocation)

  def complete(
      worker: String,
      attempt: AttemptId,
      stats: IndexedSeq[BucketStats],
      keys: Map[Int, KeyStats],
      files: Seq[WrittenFile],
      used: ResourceUsage
  ): Unit =
    call("complete") { out =>
      out.writeUTF(worker)
      writeAttempt(out, attempt)
      writeStats(out, stats)
      writeKeyColumns(out, keys, packsBlooms)
      writeFiles(out, files)
      writeUsage(out, used)
    }(_ => ())

  def fail(worker: String, attempt: AttemptId, error: Throwable, cause: TaskFailure): Unit =
    call("fail") { out =>
      out.writeUTF(worker)
      writeAttempt(out, attempt)
      writeError(out, error)
      out.writeUTF(cause.toString)
    }(_ => ())

  def bloom(query: String, id: Long): Array[Byte] =
    send("bloom") { out =>
      out.writeUTF(query)
      out.writeLong(id)
    }

end HttpCoordinatorClient

/**
  * Serves the pages of a worker's attempts to consumers in other processes
  * (`design/distributed.md`, Pull protocol):
  *
  *   - `GET /exchange/<query>/<stage>/<task>/<attempt>/<bucket>/<token>?consumer=<id>&maxBytes=<n>`
  *     answers pages from the token on, waiting up to `waitMillis` for one
  *   - `POST /exchange/<query>/<stage>/<task>/<attempt>/starts?consumer=<id>&maxBytes=<n>` with
  *     bucket numbers in the body answers each one's pages from token 0, without waiting
  *     ([[PageFetcher.fetchStarts]])
  *   - `POST /exchange/<query>/<stage>/<task>/<attempt>/done?consumer=<id>` is a consumer's final
  *     acknowledgement
  *   - `GET /metrics` is a scrape of the worker's metrics ([[OpenMetrics]])
  */
final class WorkerServer(
    outputs: AttemptId => Either[Boolean, AttemptOutput],
    host: String,
    port: Int,
    token: ClusterToken,
    waitMillis: Long,
    ready: () => Boolean = () => true,
    metrics: () => String = () => OpenMetrics().result,
    tls: Option[ClusterTls] = None
) extends AutoCloseable:
  import ClusterHttp.Reply

  private val server = ClusterHttp.Server(host, port, token, "worker", handle, ready, tls)

  def boundPort: Int = server.boundPort

  private def handle(
      method: String,
      path: IndexedSeq[String],
      params: Map[String, String],
      body: Array[Byte]
  ): Reply =
    path match
      case IndexedSeq("metrics") if method == "GET" =>
        Reply.text(200, metrics(), OpenMetrics.ContentType)
      case IndexedSeq("exchange", q, s, t, a, b, tok) if method == "GET" =>
        val consumer = params.getOrElse("consumer", "")
        val maxBytes = params
          .get("maxBytes")
          .map(_.toLong)
          .getOrElse(ExchangeReader.DefaultFetchBytes)
        val r =
          outputs(AttemptId(q, s.toInt, t.toInt, a.toInt)) match
            case Right(out) =>
              out.fetch(consumer, b.toInt, tok.toLong, maxBytes, waitMillis)
            case Left(true) =>
              FetchResult.UnknownAttempt
            case Left(false) =>
              // Leased but not started yet: the consumer asks again
              Thread.sleep(math.min(waitMillis, 100L))
              FetchResult.Pages(IndexedSeq.empty, tok.toLong, false)
        Reply.ok(ClusterWire.writeFetch(_, r))
      case IndexedSeq("exchange", q, s, t, a, "starts") =>
        val consumer = params.getOrElse("consumer", "")
        val maxBytes = params
          .get("maxBytes")
          .map(_.toLong)
          .getOrElse(ExchangeReader.DefaultFetchBytes)
        val buckets = ClusterWire.read(body)(ClusterWire.readInts)
        val answers =
          outputs(AttemptId(q, s.toInt, t.toInt, a.toInt)) match
            case Right(out) =>
              out.buffer.fetchStarts(consumer, buckets, maxBytes)
            case Left(_) =>
              IndexedSeq.empty
        Reply.ok { out =>
          out.writeInt(answers.size)
          answers.foreach(ClusterWire.writeFetch(out, _))
        }
      case IndexedSeq("exchange", q, s, t, a, "done") =>
        val consumer = params.getOrElse("consumer", "")
        outputs(AttemptId(q, s.toInt, t.toInt, a.toInt)).foreach(_.buffer.finishReader(consumer))
        Reply.ok(_ => ())
      case _ =>
        Reply(404, Array.emptyByteArray)

  def close(): Unit = server.close()

end WorkerServer

/**
  * Fetches pages from [[WorkerServer]]s. A worker that can't be reached answers
  * [[FetchResult.UnknownAttempt]], so the consumer asks the coordinator where the task runs now.
  * With `blocking`, each caller reads its pages itself ([[ClusterHttp.BlockingClient]]), for
  * callers that nothing interrupts
  */
final class HttpPageTransport(
    token: ClusterToken,
    waitMillis: Long,
    tls: Option[ClusterTls] = None,
    blocking: Boolean = false
) extends PageTransport
    with LogSupport:
  private val client: ClusterHttp.Requests =
    if blocking then
      ClusterHttp.BlockingClient(token, tls)
    else
      ClusterHttp.Client(token, tls)

  override def probe(worker: WorkerInfo): WorkerProbe =
    val uri    = URI(worker.address)
    val socket = java.net.Socket()
    try
      socket.connect(InetSocketAddress(uri.getHost, uri.getPort), 1_000)
      WorkerProbe.Reachable
    catch
      case e: java.net.ConnectException if String.valueOf(e.getMessage).contains("refused") =>
        WorkerProbe.Refused
      case _: java.io.IOException =>
        WorkerProbe.Unknown
    finally
      socket.close()

  def fetcher(worker: WorkerInfo, task: ProducerTask, attempt: Int, consumer: String): PageFetcher =
    import ClusterHttp.encode
    val base =
      s"${worker.address.stripSuffix("/")}/exchange/${encode(task.query)}/${task.stage}/${task
          .task}/${attempt}"
    new PageFetcher:
      def fetch(bucket: Int, token: Long, maxBytes: Long): FetchResult =
        try
          val bytes = client.send(
            "GET",
            URI(s"${base}/${bucket}/${token}?consumer=${encode(consumer)}&maxBytes=${maxBytes}"),
            Array.emptyByteArray,
            waitMillis + 30_000
          )
          ClusterWire.read(bytes)(ClusterWire.readFetch)
        catch
          // Asking again can't help, and the coordinator still counts the worker as live
          case e: java.io.IOException if ClusterTls.certificateError(e).isDefined =>
            throw StatusCode
              .QUERY_EXECUTION_FAILURE
              .newException(
                s"The certificate of worker ${worker.id} isn't valid for ${worker
                    .address}: ${ClusterTls.certificateError(e).get}"
              )
          // Unreachable, or it failed to read the attempt (e.g. its spool was dropped): the
          // consumer asks the coordinator for another attempt
          case e: Exception if !e.isInstanceOf[InterruptedException] =>
            debug(s"Worker ${worker.id} failed to serve ${task}#${attempt}: ${e}")
            FetchResult.UnknownAttempt

      override def fetchStarts(buckets: IndexedSeq[Int], maxBytes: Long): IndexedSeq[FetchResult] =
        try
          val bytes = client.send(
            "POST",
            URI(s"${base}/starts?consumer=${encode(consumer)}&maxBytes=${maxBytes}"),
            ClusterWire.write(ClusterWire.writeInts(_, buckets)),
            30_000
          )
          ClusterWire.read(bytes)(in =>
            IndexedSeq.fill(WireInput.count(in))(ClusterWire.readFetch(in))
          )
        catch
          // The stream's own fetch finds out what happened
          case e: Exception if !e.isInstanceOf[InterruptedException] =>
            debug(s"Worker ${worker.id} failed to serve ${task}#${attempt}: ${e}")
            IndexedSeq.empty

      override def done(): Unit =
        try
          client.send(
            "POST",
            URI(s"${base}/done?consumer=${encode(consumer)}"),
            Array.emptyByteArray,
            10_000
          )
        catch
          case e: java.io.IOException =>
            debug(s"Worker ${worker.id} is unreachable: ${e}")
    end new

  end fetcher

end HttpPageTransport
