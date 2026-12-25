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
package wvlet.lang.engine

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpHandler
import com.sun.net.httpserver.HttpServer

import java.net.InetSocketAddress
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*

/**
  * An in-process HTTP server of files, with range requests, for tests of remote reads. It also
  * answers as a path-style S3 endpoint (`/bucket/key`, and `?list-type=2` listings).
  */
class RangeServer extends AutoCloseable:
  case class Req(method: String, path: String, headers: Map[String, String])
  class Obj(
      @volatile
      var bytes: Array[Byte],
      @volatile
      var etag: Option[String]
  )

  val objects  = ConcurrentHashMap[String, Obj]()
  val requests = ConcurrentLinkedQueue[Req]()

  /** path -> where it redirects */
  val redirects = ConcurrentHashMap[String, String]()

  /** How many of the next requests fail, and with what */
  val failures = AtomicInteger(0)
  @volatile
  var failureStatus = 503

  @volatile
  var failureCode = "SlowDown"

  @volatile
  var delayMillis = 0L

  @volatile
  var stalled = false

  @volatile
  var ignoreRanges = false

  @volatile
  var ignoreIfMatch = false

  @volatile
  var acceptRanges = Option("bytes")

  @volatile
  var rejectHead = false

  @volatile
  var lastModified = Option.empty[String]

  // Send half of each body, then wait
  @volatile
  var stallBody = false

  // The Content-Range of every 206, instead of the right one
  @volatile
  var rangeHeader = Option.empty[String]

  // Give no total size in Content-Range
  @volatile
  var unknownTotal = false

  // Send bodies with no Content-Length
  @volatile
  var chunked = false

  // The status of every GET, whose body never ends
  @volatile
  var endless = Option.empty[Int]

  // How many bytes of endless bodies were sent
  val endlessBytes = java.util.concurrent.atomic.AtomicLong(0)

  @volatile
  var contentEncoding = Option.empty[String]

  /** Whether a PUT stores an object and a DELETE removes it */
  @volatile
  var writable = false

  // Called before each GET is answered
  @volatile
  var beforeGet: Int => Unit = _ => ()

  private val gets = AtomicInteger(0)

  // Without this, the server's answers, a write of headers and one of the body, can wait for the
  // client's delayed ACKs (40 ms on Linux). Read once per JVM, at the first server
  System.setProperty("sun.net.httpserver.nodelay", "true")
  private val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 256)
  private val pool   = Executors.newCachedThreadPool { (r: Runnable) =>
    val t = Thread(r, "range-server")
    t.setDaemon(true)
    t
  }

  server.setExecutor(pool)
  server.createContext(
    "/",
    new HttpHandler:
      override def handle(x: HttpExchange): Unit =
        try
          answer(x)
        catch
          case _: java.io.IOException =>
          // The client gave up
        finally
          x.close()
  )

  server.start()

  val port: Int   = server.getAddress.getPort
  val url: String = s"http://localhost:${port}"

  def put(path: String, bytes: Array[Byte], etag: Option[String]): Unit = objects.put(
    path,
    Obj(bytes, etag)
  )

  def reset(): Unit =
    redirects.clear()
    failures.set(0)
    failureStatus = 503
    failureCode = "SlowDown"
    delayMillis = 0
    stalled = false
    stallBody = false
    rangeHeader = None
    unknownTotal = false
    chunked = false
    endless = None
    endlessBytes.set(0)
    contentEncoding = None
    ignoreRanges = false
    ignoreIfMatch = false
    acceptRanges = Some("bytes")
    rejectHead = false
    lastModified = None
    writable = false
    beforeGet = _ => ()
    gets.set(0)
    requests.clear()

  def count(method: String): Int = requests.asScala.count(_.method == method)

  private def answer(x: HttpExchange): Unit =
    val path    = x.getRequestURI.getRawPath
    val headers =
      x.getRequestHeaders.asScala.map((k, v) => k.toLowerCase -> v.asScala.mkString(",")).toMap
    val head = x.getRequestMethod == "HEAD"
    requests.add(Req(x.getRequestMethod, path, headers))
    if delayMillis > 0 then
      Thread.sleep(delayMillis)
    if !head then
      beforeGet(gets.incrementAndGet())
      while stalled do
        Thread.sleep(10)
    def send(status: Int, body: Array[Byte] = Array.emptyByteArray): Unit =
      if endless.isDefined && !head then
        x.sendResponseHeaders(endless.get, 0)
        val part = Array.fill[Byte](64 * 1024)('a')
        // Ends with an IOException when the client gives up
        while endlessBytes.get < RangeServer.EndlessBytes do
          x.getResponseBody.write(part)
          endlessBytes.addAndGet(part.length)
      else if chunked && !head && body.nonEmpty then
        x.sendResponseHeaders(status, 0)
        x.getResponseBody.write(body)
      else if head || body.isEmpty then
        x.sendResponseHeaders(status, -1)
      else
        x.sendResponseHeaders(status, body.length)
        if stallBody then
          x.getResponseBody.write(body, 0, body.length / 2)
          x.getResponseBody.flush()
          stalled = true
          while stalled do
            Thread.sleep(10)
        else
          x.getResponseBody.write(body)
    val out   = x.getResponseHeaders
    val query = Option(x.getRequestURI.getRawQuery).getOrElse("")
    if failures.getAndUpdate(n => math.max(0, n - 1)) > 0 then
      send(
        failureStatus,
        s"<Error><Code>${failureCode}</Code><Message>secret-token</Message></Error>".getBytes
      )
    else if head && rejectHead then
      send(403)
    else if redirects.containsKey(path) then
      out.set("Location", redirects.get(path))
      send(302)
    else if writable && x.getRequestMethod == "PUT" then
      val bytes = x.getRequestBody.readAllBytes()
      val etag  = s"\"${java.util.Arrays.hashCode(bytes)}\""
      put(path, bytes, Some(etag))
      out.set("ETag", etag)
      send(200)
    else if writable && x.getRequestMethod == "DELETE" then
      objects.remove(path)
      send(204)
    else if query.contains("list-type=2") then
      send(200, listing(path.stripPrefix("/"), query).getBytes("UTF-8"))
    else
      contentEncoding.foreach(out.set("Content-Encoding", _))
      Option(objects.get(path)) match
        case None =>
          send(404)
        case Some(o) =>
          val bytes = o.bytes
          o.etag.foreach(out.set("ETag", _))
          lastModified.foreach(out.set("Last-Modified", _))
          acceptRanges.foreach(out.set("Accept-Ranges", _))
          val mismatch = headers.get("if-match").exists(m => !o.etag.contains(m))
          if mismatch && !ignoreIfMatch then
            send(412)
          else if head then
            out.set("Content-Length", bytes.length.toString)
            send(200)
          else
            headers.get("range").filter(_ => !ignoreRanges) match
              case Some(s"bytes=${from}-${to}") if from.toLong < bytes.length =>
                val end = math.min(to.toLong, bytes.length - 1L).toInt
                out.set(
                  "Content-Range",
                  rangeHeader.getOrElse(
                    s"bytes ${from}-${end}/${
                        if unknownTotal then
                          "*"
                        else
                          bytes.length.toString
                      }"
                  )
                )
                send(206, java.util.Arrays.copyOfRange(bytes, from.toInt, end + 1))
              case Some(_) =>
                send(416)
              case None =>
                send(200, bytes)
      end match
    end if

  end answer

  private def listing(bucket: String, query: String): String =
    val prefix = query
      .split('&')
      .collectFirst { case s"prefix=${p}" =>
        java.net.URLDecoder.decode(p, "UTF-8")
      }
      .getOrElse("")
    val entries = objects
      .asScala
      .toSeq
      .collect {
        case (p, o) if p.startsWith(s"/${bucket}/${prefix}") =>
          // S3 lists each object's ETag, as HEAD answers it
          val etag = o.etag.fold("")(e => s"<ETag>${e.replace("\"", "&quot;")}</ETag>")
          s"<Contents><Key>${p.stripPrefix(s"/${bucket}/")}</Key><Size>${o
              .bytes
              .length}</Size>${etag}</Contents>"
      }
    s"<ListBucketResult>${entries.mkString}<IsTruncated>false</IsTruncated></ListBucketResult>"

  override def close(): Unit =
    stalled = false
    server.stop(0)
    pool.shutdownNow()

end RangeServer

object RangeServer:
  /** Where a body that never ends does, so that a test of a client that reads it all does, too */
  val EndlessBytes: Long = 512L * 1024 * 1024
