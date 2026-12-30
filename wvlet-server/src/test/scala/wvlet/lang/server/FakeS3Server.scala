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
package wvlet.lang.server

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.StorageException

import java.net.InetSocketAddress
import java.net.URLDecoder
import java.util.concurrent.Executors

/**
  * An S3 endpoint for tests with worker processes: serves `store` to them with path-style requests
  * (objects, ranges, conditional creates, and listings). Requests signed with the access key
  * [[FakeS3Server.DeniedKey]] are refused
  */
class FakeS3Server(val store: MemoryObjectStore = MemoryObjectStore()) extends AutoCloseable:
  System.setProperty("sun.net.httpserver.nodelay", "true")
  private val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 256)
  private val pool   = Executors.newCachedThreadPool { (r: Runnable) =>
    val t = Thread(r, "fake-s3")
    t.setDaemon(true)
    t
  }

  server.setExecutor(pool)
  server.createContext(
    "/",
    x =>
      try
        answer(x)
      catch
        case _: java.io.IOException =>
        // The client gave up
      finally
        x.close()
  )

  server.start()

  val url: String = s"http://127.0.0.1:${server.getAddress.getPort}"

  private def decode(s: String): String = URLDecoder.decode(s.replace("+", "%2B"), "UTF-8")

  private def answer(x: HttpExchange): Unit =
    def header(name: String): Option[String] = Option(x.getRequestHeaders.getFirst(name))
    def send(status: Int, body: Array[Byte] = Array.emptyByteArray): Unit =
      if body.isEmpty || x.getRequestMethod == "HEAD" then
        x.sendResponseHeaders(status, -1)
      else
        x.sendResponseHeaders(status, body.length)
        x.getResponseBody.write(body)
    def error(status: Int, code: String): Unit = send(
      status,
      s"<Error><Code>${code}</Code><Message>${code}</Message></Error>".getBytes("UTF-8")
    )
    val body          = x.getRequestBody.readAllBytes()
    val path          = decode(x.getRequestURI.getRawPath.stripPrefix("/"))
    val (bucket, key) = path.span(_ != '/')
    val uri           = ObjectUri(bucket, key.stripPrefix("/"))
    val query         =
      Option(x.getRequestURI.getRawQuery)
        .getOrElse("")
        .split('&')
        .collect { case s"${k}=${v}" =>
          k -> decode(v)
        }
        .toMap
    // What the object is, as S3 says it in the answer of each read
    def describe(): Unit = store
      .head(uri)
      .foreach { i =>
        i.etag.foreach(x.getResponseHeaders.set("ETag", _))
        i.lastModified.foreach(x.getResponseHeaders.set("Last-Modified", _))
      }
    if header("Authorization").exists(_.contains(FakeS3Server.DeniedKey)) then
      error(403, "AccessDenied")
    else
      try
        x.getRequestMethod match
          case "PUT" if header("If-None-Match").isDefined =>
            store.putIfAbsent(uri, body) match
              case Some(v) =>
                x.getResponseHeaders.set("ETag", s"\"${v}\"")
                send(200)
              case None =>
                error(412, "PreconditionFailed")
          case "PUT" =>
            store.put(uri, body)
            send(200)
          case "DELETE" =>
            store.delete(uri)
            send(204)
          case "HEAD" =>
            store.head(uri) match
              case Some(i) =>
                describe()
                x.getResponseHeaders.set("Content-Length", i.size.toString)
                send(200)
              case None =>
                send(404)
          case _ if query.contains("list-type") =>
            send(200, listing(bucket, query).getBytes("UTF-8"))
          case _ =>
            describe()
            header("Range") match
              case Some(s"bytes=${from}-${to}") =>
                val all  = store.get(uri)
                val part = all.slice(from.toInt, to.toLong.min(all.length - 1L).toInt + 1)
                x.getResponseHeaders
                  .set(
                    "Content-Range",
                    s"bytes ${from}-${from.toInt + part.length - 1}/${all.length}"
                  )
                send(206, part)
              case _ =>
                send(200, store.get(uri))
      catch
        case e: StorageException if e.isNotFound =>
          error(404, "NoSuchKey")
    end if

  end answer

  private def listing(bucket: String, query: Map[String, String]): String =
    val found = store.list(
      ObjectUri(bucket, query.getOrElse("prefix", "")),
      recursive = !query.contains("delimiter")
    )
    val entries = found.map { o =>
      if o.isDirectory then
        s"<CommonPrefixes><Prefix>${o.uri.key}</Prefix></CommonPrefixes>"
      else
        s"<Contents><Key>${o.uri.key}</Key><Size>${o.size}</Size><LastModified>${o
            .lastModified
            .get}</LastModified><ETag>${o.etag.getOrElse("")}</ETag></Contents>"
    }
    s"<ListBucketResult>${entries.mkString}<IsTruncated>false</IsTruncated></ListBucketResult>"

  override def close(): Unit =
    server.stop(0)
    pool.shutdownNow()

end FakeS3Server

object FakeS3Server:
  val DeniedKey: String = "DENIEDKEY"

  /** AWS environment variables of a process with access, or with keys that are refused */
  def environment(allowed: Boolean = true): Map[String, String] = Map(
    "AWS_ACCESS_KEY_ID" -> (
      if allowed then
        "TESTKEY"
      else
        DeniedKey
    ),
    "AWS_SECRET_ACCESS_KEY" -> "test-secret",
    "AWS_REGION"            -> "us-east-1"
  )
