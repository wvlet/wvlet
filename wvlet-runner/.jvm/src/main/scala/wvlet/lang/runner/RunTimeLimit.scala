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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException

import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.ScheduledFuture
import java.util.concurrent.TimeUnit
import scala.concurrent.duration.FiniteDuration

/** Runs a statement of a stage within the limit of its time */
private[runner] trait StatementLimit:
  def apply[A](body: => A): A

/**
  * Bounds how long a statement of a flow stage runs. It calls `onExpired` with the error once the
  * statement has run for `limit`
  */
private[runner] class RunTimeLimit(
    timer: ScheduledExecutorService,
    limit: Option[FiniteDuration],
    stage: String
)(onExpired: WvletLangException => Unit)
    extends StatementClock:
  private var task: Option[ScheduledFuture[?]] = None
  private var isExpired                        = false

  /** Whether the time was over before the statement ended */
  def hasExpired: Boolean = synchronized(isExpired)

  override def start(): Unit = synchronized {
    try
      if task.isEmpty && !isExpired then
        task = limit.map { d =>
          val expire: Runnable = () => expired()
          timer.schedule(expire, d.toMillis, TimeUnit.MILLISECONDS)
        }
    catch
      case _: RejectedExecutionException =>
      // The run has ended, and stops its stages by itself
  }

  /** Stops the time, which the next start sets back to zero */
  override def pause(): Unit = synchronized {
    task.foreach(_.cancel(false))
    task = None
  }

  /** Runs a statement, which fails with the error of the limit if that has expired */
  def run[A](body: => A): A =
    start()
    val result =
      try
        Right(StatementClock.run(this)(body))
      catch
        case e: Throwable =>
          Left(e)
    pause()
    result match
      case Left(e: VirtualMachineError) =>
        throw e
      case _ if hasExpired =>
        throw error
      case Left(e) =>
        throw e
      case Right(r) =>
        r

  // Under the lock, so that nothing of `onExpired` comes after `run`
  private def expired(): Unit = synchronized {
    if task.isDefined then
      isExpired = true
      onExpired(error)
  }

  private def error: WvletLangException = StatusCode
    .OPERATION_TIMED_OUT
    .newException(
      s"Stage ${stage} ran a statement for longer than the limit of ${limit
          .map(_.toCoarsest)
          .mkString} (maxQueryRunTime of the server)"
    )

end RunTimeLimit
