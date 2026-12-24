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

import wvlet.lang.api.StatusCode
import wvlet.uni.http.HttpAsyncChannel
import wvlet.uni.http.HttpClientConfig
import wvlet.uni.http.HttpContent
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.rx.OnCompletion
import wvlet.uni.rx.OnError
import wvlet.uni.rx.OnFailure
import wvlet.uni.rx.OnNext
import wvlet.uni.rx.RxRunner

import java.io.ByteArrayOutputStream
import java.util.concurrent.CountDownLatch
import java.util.zip.CRC32
import java.util.zip.DataFormatException
import java.util.zip.Inflater

import java.util.concurrent.Callable
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.ThreadFactory
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import scala.util.control.NonFatal

/**
  * Requests run on threads of their own: a pool thread of the engine isn't interrupted when its
  * query is cancelled, so it waits for the request and checks [[QueryToken]] meanwhile
  */
trait RemoteCallCompatImpl extends RemoteCallCompat:
  private val PollMillis = 20L

  /** A request's own timeout ends with its headers: this limits a body that stalls too */
  private val MaxWaitMillis = 10 * 60 * 1000L

  private lazy val threads = Executors.newCachedThreadPool(
    new ThreadFactory:
      def newThread(r: Runnable): Thread =
        val t = Thread(r, "wvlet-remote-read")
        t.setDaemon(true)
        t
  )

  def run[A](body: => A): A =
    QueryToken.check()
    val f = threads.submit(
      new Callable[A]:
        def call(): A = body
    )
    try
      val deadline = System.nanoTime() + MaxWaitMillis * 1000000L
      var result   = Option.empty[A]
      TaskRunner.awaitingRemote {
        while result.isEmpty do
          try
            result = Some(QueryToken.awaiting(() => f.get(PollMillis, TimeUnit.MILLISECONDS)))
          catch
            case _: TimeoutException =>
              QueryToken.check()
              if System.nanoTime() > deadline then
                throw java.io.IOException(s"No answer within ${MaxWaitMillis / 60000} minutes")
      }
      result.get
    catch
      case e: ExecutionException if e.getCause != null =>
        throw e.getCause
      case e: InterruptedException if QueryToken.isLent =>
        // A library stops its other reads: its query goes on
        TaskRunner.restoreInterrupt()
        throw java.io.InterruptedIOException("The read was interrupted")
      case e: InterruptedException =>
        // Not in a query (e.g. reading a schema while a session starts)
        TaskRunner.restoreInterrupt()
        throw StatusCode.QUERY_CANCELLED.newException("The query was cancelled")
    finally
      if !f.isDone then
        try
          f.cancel(true)
        catch
          case NonFatal(_) =>
            ()
    end try

  end run

  def inParallel[A, B](items: IndexedSeq[A], parallelism: Int)(f: A => B): IndexedSeq[B] =
    if items.size <= 1 || parallelism <= 1 then
      items.map(f)
    else
      QueryToken.check()
      val next    = java.util.concurrent.atomic.AtomicInteger(0)
      val results = new Array[Any](items.size)
      val workers = (0 until math.min(parallelism, items.size)).map { _ =>
        threads.submit(
          new Callable[Unit]:
            private val work = QueryToken.inherit { () =>
              var i = next.getAndIncrement()
              try
                while i < items.size do
                  results(i) = f(items(i))
                  i = next.getAndIncrement()
              catch
                case e: Throwable =>
                  // The other workers take no more items
                  next.set(items.size)
                  throw e
            }
            def call(): Unit = work()
        )
      }
      try
        workers.foreach { w =>
          var done = false
          while !done do
            try
              QueryToken.awaiting(() => w.get(PollMillis, TimeUnit.MILLISECONDS))
              done = true
            catch
              case _: TimeoutException =>
                QueryToken.check()
        }
        results.toIndexedSeq.asInstanceOf[IndexedSeq[B]]
      catch
        case e: ExecutionException if e.getCause != null =>
          throw e.getCause
        case e: InterruptedException =>
          TaskRunner.restoreInterrupt()
          throw StatusCode.QUERY_CANCELLED.newException("The query was cancelled")
      finally
        // The first error stops the others' next items. They aren't interrupted, which would cancel
        // their query: a request in flight ends with the query
        next.set(items.size)
      end try

  end inParallel

  def pause(millis: Long): Unit = Thread.sleep(millis)

  // A large range is read in parts, so that the limit on waiting stays one on a stalled server
  def maxResponseBytes: Int = 64 * 1024 * 1024

  def maxWholeFileBytes: Int = 64 * 1024 * 1024

  def canRequest: Boolean = true

  // The head of an answer whose body isn't read
  private class HeadOnly(val head: Response) extends Exception(null, null, false, false)

  @volatile
  private var channel: HttpAsyncChannel = null

  private def channelOf(config: HttpClientConfig): HttpAsyncChannel = synchronized {
    if channel == null then
      channel = config.channelFactory.newAsyncChannel
    channel
  }

  // The synchronous channel reads a body of any size, so the body is streamed
  def request(
      req: Request,
      config: HttpClientConfig,
      bodyLimit: Response => Option[Int],
      onBytes: Int => Unit
  ): Response =
    val done = CountDownLatch(1)
    val body = ByteArrayOutputStream()
    @volatile
    var head: Response = null
    @volatile
    var limit = 0
    @volatile
    var error: Throwable        = null
    def end(e: Throwable): Unit =
      if done.getCount > 0 then
        error = e
        done.countDown()
    val rx = channelOf(config).sendStreaming(
      req,
      config,
      h =>
        bodyLimit(h).filter(_ => h.isSuccessful) match
          case Some(n) =>
            limit = n
            head = h
          case None =>
            throw HeadOnly(h)
    )
    val transfer =
      RxRunner.run(rx) {
        case OnNext(chunk) =>
          val bytes = chunk.asInstanceOf[Array[Byte]]
          if done.getCount > 0 then
            if body.size.toLong + bytes.length > limit then
              end(RemoteTooLargeException())
            else
              try
                onBytes(bytes.length)
                body.write(bytes, 0, bytes.length)
              catch
                case e: Throwable =>
                  end(e)
        case OnError(e) =>
          end(e)
        case OnFailure(e) =>
          end(e)
        case OnCompletion =>
          end(null)
      }
    try done.await()
    finally transfer.cancel
    error match
      case null =>
        head.withContent(HttpContent.fromBytes(body.toByteArray, head.headers))
      case h: HeadOnly =>
        h.head
      case e =>
        throw e

  end request

  def gunzip(bytes: Array[Byte], max: Int, onBytes: Int => Unit): Array[Byte] =
    def corrupt(): Nothing  = throw java.io.IOException("Corrupt gzip data")
    val out                 = ByteArrayOutputStream()
    val buffer              = new Array[Byte](64 * 1024)
    var pos                 = 0
    def byteAt(i: Int): Int =
      if i < bytes.length then
        bytes(i) & 0xff
      else
        corrupt()
    def int32(i: Int): Long =
      byteAt(i).toLong | byteAt(i + 1).toLong << 8 | byteAt(i + 2).toLong << 16 |
        byteAt(i + 3).toLong << 24
    def skipText(): Unit =
      while byteAt(pos) != 0 do
        pos += 1
      pos += 1
    def member(): Unit =
      if byteAt(pos) != 0x1f || byteAt(pos + 1) != 0x8b || byteAt(pos + 2) != 8 then
        corrupt()
      val flags = byteAt(pos + 3)
      pos += 10
      if (flags & 4) != 0 then
        pos += 2 + byteAt(pos) + (byteAt(pos + 1) << 8)
      if (flags & 8) != 0 then
        skipText()
      if (flags & 16) != 0 then
        skipText()
      if (flags & 2) != 0 then
        pos += 2
      if pos > bytes.length then
        corrupt()
      val inflater = Inflater(true)
      val crc      = CRC32()
      var size     = 0L
      try
        inflater.setInput(bytes, pos, bytes.length - pos)
        while !inflater.finished() do
          val n =
            try
              inflater.inflate(buffer)
            catch
              case _: DataFormatException =>
                corrupt()
          if n == 0 && !inflater.finished() then
            corrupt()
          if out.size.toLong + n > max then
            throw RemoteTooLargeException()
          onBytes(n)
          crc.update(buffer, 0, n)
          size += n
          out.write(buffer, 0, n)
          QueryToken.check()
        pos = bytes.length - inflater.getRemaining
      finally
        inflater.end()
      if int32(pos) != crc.getValue || int32(pos + 4) != (size & 0xffffffffL) then
        corrupt()
      pos += 8
    end member

    member()
    // Zeros may pad the last member
    while pos < bytes.length && bytes.indexWhere(_ != 0, pos) >= 0 do
      member()
    out.toByteArray

  end gunzip

end RemoteCallCompatImpl
