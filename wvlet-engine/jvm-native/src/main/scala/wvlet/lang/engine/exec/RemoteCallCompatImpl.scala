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
      while result.isEmpty do
        try
          result = Some(QueryToken.awaiting(() => f.get(PollMillis, TimeUnit.MILLISECONDS)))
        catch
          case _: TimeoutException =>
            QueryToken.check()
            if System.nanoTime() > deadline then
              throw java.io.IOException(s"No answer within ${MaxWaitMillis / 60000} minutes")
      result.get
    catch
      case e: ExecutionException if e.getCause != null =>
        throw e.getCause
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

  end run

  def pause(millis: Long): Unit = Thread.sleep(millis)

  // A large range is read in parts, so that the limit on waiting stays one on a stalled server
  def maxResponseBytes: Int = 64 * 1024 * 1024

end RemoteCallCompatImpl
