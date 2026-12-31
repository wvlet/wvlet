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

import java.io.BufferedInputStream
import java.io.InputStream
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.nio.charset.StandardCharsets.ISO_8859_1
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

/** When a [[DroppingProxy]] loses the connection of a request */
enum Drop:
  /** The server never sees the request */
  case BeforeSending

  /** The server handled the request, and its answer is lost */
  case BeforeAnswer

/**
  * Passes HTTP requests on to the server at `port`, and resets the connection of those that `drop`
  * picks by method and path
  */
class DroppingProxy(port: Int) extends AutoCloseable:
  @volatile
  var drop: (String, String) => Option[Drop] = (_, _) => None

  /** The method and path of each request, those that were dropped too */
  val requests = ConcurrentLinkedQueue[(String, String)]()

  def count(method: String, path: String => Boolean): Int = requests
    .asScala
    .count((m, p) => m == method && path(p))

  private val server = ServerSocket(0, 256, InetAddress.getByName("127.0.0.1"))
  val url: String    = s"http://localhost:${server.getLocalPort}"

  private def daemon(name: String)(body: => Unit): Unit =
    val t = Thread(() =>
      try
        body
      catch
        case _: java.io.IOException =>
        // The client or the test closed the connection
    )
    t.setName(name)
    t.setDaemon(true)
    t.start()

  daemon("dropping-proxy") {
    while true do
      val s = server.accept()
      daemon("dropping-proxy-connection")(
        try serve(s)
        finally s.close()
      )
  }

  /** The request line or status line, and the headers, with the empty line; empty at the end */
  private def head(in: InputStream): String =
    val b = StringBuilder()
    var c = 0
    while !b.endsWith("\r\n\r\n") && c >= 0 do
      c = in.read()
      if c >= 0 then
        b.append(c.toChar)
    b.toString

  private def serve(client: Socket): Unit =
    val in   = BufferedInputStream(client.getInputStream)
    var open = true
    while open do
      val h = head(in)
      if h.isEmpty then
        open = false
      else
        val Array(method, path) = h.takeWhile(_ != '\r').split(' ').take(2)
        requests.add((method, path))
        val length = h
          .linesIterator
          .collectFirst {
            case l if l.toLowerCase.startsWith("content-length:") =>
              l.substring(15).trim.toInt
          }
          .getOrElse(0)
        // A reset while the client still sends the body gives it other errors, some of which uni
        // sends again itself
        val body    = in.readNBytes(length)
        val dropped = drop(method, path)
        if dropped.contains(Drop.BeforeSending) then
          reset(client)
          open = false
        else
          val answer = send(h, body)
          if dropped.isDefined then
            reset(client)
            open = false
          else
            client.getOutputStream.write(answer)
            client.getOutputStream.flush()
            // The answer said so, as each request to the server has its own connection
            open = false
    end while
  end serve

  private def send(head: String, body: Array[Byte]): Array[Byte] =
    val s = Socket("127.0.0.1", port)
    try
      val kept = head
        .stripSuffix("\r\n\r\n")
        .split("\r\n")
        .filterNot(l =>
          Seq("connection:", "upgrade:", "http2-settings:").exists(l.toLowerCase.startsWith)
        )
      s.getOutputStream
        .write((kept :+ "Connection: close").mkString("", "\r\n", "\r\n\r\n").getBytes(ISO_8859_1))
      s.getOutputStream.write(body)
      s.getOutputStream.flush()
      s.getInputStream.readAllBytes()
    finally
      s.close()

  // With a reset, not an end of the stream, which uni takes as an error to send again
  private def reset(client: Socket): Unit =
    client.setSoLinger(true, 0)
    client.close()

  override def close(): Unit = server.close()

end DroppingProxy
