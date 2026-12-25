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
package wvlet.lang.engine.exec

import wvlet.uni.http.HttpChannel
import wvlet.uni.http.HttpClientConfig
import wvlet.uni.http.HttpException
import wvlet.uni.http.HttpContent
import wvlet.uni.http.Http
import wvlet.uni.http.Request
import wvlet.uni.http.Response

import scala.scalajs.js
import scala.scalajs.js.typedarray.*

/** Scala.js has a single thread, so a request can't be given up. Node.js caps its responses */
trait RemoteCallCompatImpl extends RemoteCallCompat:
  def run[A](body: => A): A =
    QueryToken.check()
    body

  def inParallel[A, B](items: IndexedSeq[A], parallelism: Int)(f: A => B): IndexedSeq[B] = items
    .map { a =>
      QueryToken.check()
      f(a)
    }

  def pause(millis: Long): Unit = ()

  // uni's synchronous Node.js client returns up to 16 MiB, headers included
  def maxResponseBytes: Int = 8 * 1024 * 1024

  // Of the same 16 MiB, with room for the headers
  def maxWholeFileBytes: Int = 16 * 1024 * 1024 - 64 * 1024

  private lazy val channel: Option[HttpChannel] =
    try
      Some(Http.client.channelFactory.newChannel)
    catch
      case _: NotImplementedError =>
        None

  def canRequest: Boolean = channel.isDefined

  // The client's buffer bounds what arrives. The limit is checked once it is here
  def request(
      req: Request,
      config: HttpClientConfig,
      bodyLimit: Response => Option[Int],
      onBytes: Int => Unit
  ): Response =
    val r =
      try
        channel.getOrElse(throw NotImplementedError("Synchronous HTTP")).send(req, config)
      catch
        case e: HttpException if Option(e.getMessage).exists(_.contains("response too large")) =>
          throw RemoteTooLargeException()
    val head = r.withContent(HttpContent.Empty)
    bodyLimit(head).filter(_ => r.isSuccessful) match
      case None =>
        head
      case Some(n) if r.contentAsBytes.exists(_.length > n) =>
        throw RemoteTooLargeException()
      case _ =>
        r.contentAsBytes.foreach(b => onBytes(b.length))
        r

  // Not an import of zlib, which a bundle for the browser would have to resolve
  private def zlib: js.Dynamic = js.Dynamic.global.process.getBuiltinModule("zlib")

  private def asUint8(a: Int8Array): Uint8Array = Uint8Array(a.buffer, a.byteOffset, a.length)

  def gunzip(bytes: Array[Byte], max: Int, onBytes: Int => Unit): Array[Byte] =
    val out =
      try
        zlib
          .gunzipSync(asUint8(bytes.toTypedArray), js.Dynamic.literal(maxOutputLength = max))
          .asInstanceOf[Uint8Array]
      catch
        case js.JavaScriptException(e)
            if e.asInstanceOf[js.Dynamic].code.asInstanceOf[Any] == "ERR_BUFFER_TOO_LARGE" =>
          throw RemoteTooLargeException()
        case js.JavaScriptException(_) =>
          throw java.io.IOException("Corrupt gzip data")
    onBytes(out.length)
    Int8Array(out.buffer, out.byteOffset, out.length).toArray

end RemoteCallCompatImpl
