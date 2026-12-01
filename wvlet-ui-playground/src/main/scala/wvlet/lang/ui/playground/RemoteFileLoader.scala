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
package wvlet.lang.ui.playground

import org.scalajs.dom
import wvlet.lang.engine.catalog.HeldFiles

import scala.collection.mutable
import scala.concurrent.Future
import scala.scalajs.concurrent.JSExecutionContext.Implicits.queue
import scala.scalajs.js
import scala.scalajs.js.typedarray.Int8Array
import scala.scalajs.js.typedarray.Uint8Array
import scala.util.control.NonFatal

/**
  * Downloads the remote files of queries into [[HeldFiles]]: the engine reads synchronously, and a
  * browser has no synchronous HTTP
  */
object RemoteFileLoader:
  /** A file is kept in memory, and decoded on the page's only thread */
  val maxBytes: Int = 64 * 1024 * 1024

  private val timeoutMillis = 60000.0

  private val loading = mutable.Map.empty[String, Future[Unit]]

  /** Download the files that aren't held, then call `done`, also when some of them failed */
  def load(urls: Seq[String])(done: () => Unit): Unit = Future
    .sequence(urls.distinct.map(one))
    .foreach(_ => done())

  private def one(url: String): Future[Unit] =
    if HeldFiles.isKnown(url) then
      Future.unit
    else
      loading.getOrElseUpdate(
        url, {
          // Promise callbacks run in later tasks, so this removes the entry after it was added
          download(url)
            .map(HeldFiles.hold(url, _))
            .recover { case NonFatal(e) =>
              HeldFiles.fail(url, s"Can't read ${url}: ${reason(e)}")
            }
            .map { _ =>
              loading.remove(url)
              ()
            }
        }
      )

  private class DownloadError(message: String) extends Exception(message)

  private def tooLarge = DownloadError(
    s"the file is larger than ${maxBytes / 1024 / 1024} MB, the most the playground reads"
  )

  private def reason(e: Throwable): String =
    e match
      case d: DownloadError =>
        d.getMessage
      case js.JavaScriptException(x: js.Error) if x.name == "AbortError" =>
        "the download took too long"
      case js.JavaScriptException(_: js.TypeError) =>
        // A browser doesn't tell which one it was
        "the site can't be reached, or it doesn't let web pages read its files (CORS)"
      case other =>
        Option(other.getMessage).getOrElse(other.toString)

  private def download(url: String): Future[Array[Byte]] =
    val abort = dom.AbortController()
    val timer = js.timers.setTimeout(timeoutMillis)(abort.abort())
    // A shared link runs its queries when it opens: send the site nothing about the reader
    val init = js
      .Dynamic
      .literal(credentials = "omit", referrerPolicy = "no-referrer", signal = abort.signal)
      .asInstanceOf[dom.RequestInit]
    val result =
      for
        resp <- dom.fetch(url, init).toFuture
        _ =
          if !resp.ok then
            abort.abort()
            throw DownloadError(
              if resp.status == 404 then
                "the file is not found (HTTP 404)"
              else
                s"HTTP ${resp.status}"
            )
        bytes <- body(resp, abort)
      yield bytes
    result.onComplete(_ => js.timers.clearTimeout(timer))
    result

  // The size may be unknown until the bytes arrive, so count them
  private def body(resp: dom.Response, abort: dom.AbortController): Future[Array[Byte]] =
    val reader               = resp.body.getReader()
    val chunks               = js.Array[Uint8Array]()
    var size                 = 0
    def next(): Future[Unit] = reader
      .read()
      .toFuture
      .flatMap { chunk =>
        if chunk.done then
          Future.unit
        else
          size += chunk.value.length
          if size > maxBytes then
            abort.abort()
            Future.failed(tooLarge)
          else
            chunks.push(chunk.value)
            next()
      }
    next().map { _ =>
      val all = Uint8Array(size)
      var pos = 0
      chunks.foreach { c =>
        all.set(c, pos)
        pos += c.length
      }
      Int8Array(all.buffer).toArray
    }

end RemoteFileLoader
