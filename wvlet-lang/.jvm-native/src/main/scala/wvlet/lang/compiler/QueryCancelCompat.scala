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
package wvlet.lang.compiler

import java.util.concurrent.atomic.AtomicBoolean
import scala.util.control.NonFatal

/**
  * Queries are cancelled through their thread on this platform, so the cooperative flag is never
  * raised
  */
trait QueryCancelCompat:
  /** Whether the user asked to cancel the running query. Always false here */
  final def isRequested: Boolean = false

  /** Stops a query past its timeout. The timeout interrupts the query's thread instead here */
  protected final def checkTimeout(): Unit = ()

  /** Run `body`, stopping it ([[runStoppable]]) when it takes longer than `timeoutMillis` */
  protected def runWithin[A](timeoutMillis: Long)(body: => A): A = runStoppable { stop =>
    val timer = QueryCancelCompat.Timer(stop, Thread.currentThread(), timeoutMillis)
    timer.start()
    val result =
      try
        Right(body)
      catch
        case e: Throwable =>
          Left(e)
    val expired = timer.finish()
    result match
      case Left(e: VirtualMachineError) =>
        throw e
      case _ if expired =>
        throw QueryCancel.timedOut(timeoutMillis)
      case Left(e) =>
        throw e
      case Right(r) =>
        r
  }

  /**
    * Run the query `body` on this thread. Another thread stops it by calling the function `body`
    * gets, which cancels the statement it is waiting for ([[onStop]]), then interrupting this one
    */
  def runStoppable[A](body: (() => Unit) => A): A =
    val statement = QueryCancelCompat.statement
    val outer     = statement.get()
    if outer != null then
      body(outer)
    else
      val current = QueryCancelCompat.RunningStatement()
      statement.set(current)
      try
        body(current)
      finally
        current.end()
        statement.remove()

  /**
    * Run `body`, which waits for a statement an interrupt doesn't stop, such as DuckDB's over JDBC:
    * when the query is stopped ([[runStoppable]]), `cancel` cancels that statement. Run the
    * statements that clean up after a query in [[runCleanup]]
    */
  def onStop[A](cancel: () => Unit)(body: => A): A =
    val running = QueryCancelCompat.statement.get()
    if running == null then
      body
    else
      val outer = running.replaceCancel(cancel)
      try
        // Stopped before `cancel` was set
        if Thread.currentThread().isInterrupted then
          throw QueryCancel.cancelled()
        body
      finally
        running.replaceCancel(outer)

  /**
    * Run `body`, which cleans up after a query, to its end even when the query was stopped. The
    * thread's interrupt is cleared meanwhile
    */
  def runCleanup[A](body: => A): A =
    val statement   = QueryCancelCompat.statement
    val running     = statement.get()
    val interrupted = Thread.interrupted()
    statement.remove()
    try
      body
    finally
      if running != null then
        statement.set(running)
      if interrupted then
        Thread.currentThread().interrupt()

end QueryCancelCompat

object QueryCancelCompat:
  /** The statement that the query of [[QueryCancelCompat.runStoppable]] waits for */
  final private class RunningStatement extends (() => Unit):
    private var cancel: () => Unit = () => ()
    private val stopping           = AtomicBoolean(false)
    private var ended              = false

    // Under the lock of `apply`'s thread, so that a late cancel can't reach another query's
    // statement on the same connection
    def replaceCancel(c: () => Unit): () => Unit = synchronized {
      val previous = cancel
      cancel = c
      previous
    }

    def end(): Unit = synchronized {
      ended = true
      notifyAll()
    }

    /** Cancel until the query ends: a statement that hasn't started yet ignores its cancel */
    override def apply(): Unit =
      // Without the lock, which a slow cancel holds
      if stopping.compareAndSet(false, true) then
        val t = Thread(() => cancelUntilEnd(), "wvlet-query-stop")
        t.setDaemon(true)
        t.start()

    private def cancelUntilEnd(): Unit = synchronized {
      while !ended do
        try
          cancel()
        catch
          case NonFatal(_) =>
        wait(100)
    }

  end RunningStatement

  private val statement = ThreadLocal[RunningStatement]()

  /** Stops the query of `caller` after `millis`, unless [[finish]] is called before */
  private class Timer(stop: () => Unit, caller: Thread, millis: Long)
      extends Thread("wvlet-query-timeout"):
    setDaemon(true)

    private val lock     = Object()
    private var finished = false
    private var expired  = false

    override def run(): Unit = lock.synchronized {
      val deadline  = System.nanoTime() + millis * 1000000L
      var remaining = millis
      while !finished && remaining > 0 do
        lock.wait(remaining)
        remaining = (deadline - System.nanoTime() + 999999L) / 1000000L
      if !finished then
        expired = true
        // Interrupt first: a statement about to start then sees it (onStop)
        caller.interrupt()
        stop()
    }

    /** Stop the timer. Returns whether it interrupted the caller, and clears that interrupt */
    def finish(): Boolean = lock.synchronized {
      finished = true
      lock.notifyAll()
      if expired then
        Thread.interrupted()
      expired
    }

  end Timer

end QueryCancelCompat
