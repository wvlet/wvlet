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
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.remote.RemoteLocation
import wvlet.lang.engine.catalog.HeldFiles
import wvlet.lang.engine.catalog.HeldTable
import wvlet.uni.rx.OnCompletion
import wvlet.uni.rx.OnFailure
import wvlet.uni.rx.OnNext
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxRunner

import scala.collection.mutable
import scala.concurrent.Future
import scala.concurrent.Promise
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
          fetched(url)
            .recover { case NonFatal(e) =>
              HeldFiles.fail(url, s"Can't read ${what(url)}: ${reason(e)}")
            }
            .map { _ =>
              loading.remove(url)
              ()
            }
        }
      )

  private def what(url: String): String =
    if HeldFiles.isTable(url) then
      s"the Iceberg table ${UrlRedaction.redactUrl(url)}"
    else
      UrlRedaction.redactUrl(url)

  private def fetched(url: String): Future[Unit] =
    if HeldFiles.isTable(url) then
      val loaded = Promise[HeldTable]()
      RxRunner.runOnce(HeldTable.load(url, tableFile(url))) {
        case OnNext(t) =>
          loaded.trySuccess(t.asInstanceOf[HeldTable])
        case OnFailure(e) =>
          loaded.tryFailure(e)
        case OnCompletion =>
          loaded.tryFailure(DownloadError("the download ended early"))
      }
      loaded.future.map(HeldFiles.hold)
    else
      val count = counter(maxBytes, tooLarge)
      download(url, count).map(HeldFiles.hold(url, _))

  // A file of the table, whose error names the file
  private def tableFile(table: String)(url: String, received: Int => Unit): Rx[Array[Byte]] = Rx
    .future(
      download(url, received).recoverWith { case NonFatal(e) =>
        Future.failed(
          e match
            case w: WvletLangException =>
              w
            case _ if url == RemoteLocation.parse(table).url =>
              DownloadError(reason(e))
            case _ =>
              DownloadError(s"its file ${UrlRedaction.redactUrl(url)}: ${reason(e)}")
        )
      }
    )

  private def counter(max: Int, error: => Throwable): Int => Unit =
    var size = 0L
    n =>
      size += n
      if size > max then
        throw error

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
      case w: WvletLangException =>
        // Without the status code, as the query's own error has one
        w.getMessage.replaceFirst("^\\[[A-Z_]+\\] ", "")
      case other =>
        Option(other.getMessage).getOrElse(other.toString)

  private def download(url: String, received: Int => Unit): Future[Array[Byte]] =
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
        bytes <- body(resp, abort, received)
      yield bytes
    result.onComplete(_ => js.timers.clearTimeout(timer))
    result

  // The size may be unknown until the bytes arrive, so count them
  private def body(
      resp: dom.Response,
      abort: dom.AbortController,
      received: Int => Unit
  ): Future[Array[Byte]] =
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
          try
            received(chunk.value.length)
          catch
            case NonFatal(e) =>
              abort.abort()
              throw e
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

  end body

end RemoteFileLoader
