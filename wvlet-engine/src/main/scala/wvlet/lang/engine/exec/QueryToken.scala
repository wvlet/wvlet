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
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.QueryCancel

/**
  * Tells the threads of one query to stop. It is current on the thread that runs the query and on
  * the pool threads running its tasks ([[QueryToken.inherit]]); long loops call
  * [[QueryToken.check]].
  *
  * @param parent
  *   The query that this one runs inside (e.g. a statement's inner read), or null
  */
final class QueryToken private (parent: QueryToken):
  private val owner = Thread.currentThread()

  @volatile
  private var stopped = false

  @volatile
  private var interrupted = false

  /** Stop the query because it was cancelled */
  def cancel(): Unit =
    interrupted = true
    stopped = true

  /**
    * Stop the tasks of a query that failed. Allocates nothing, as it runs right after an
    * OutOfMemoryError
    */
  def abandon(): Unit = stopped = true

  /** Whether the query, or the one it runs inside, was cancelled */
  def isCancelled: Boolean = interrupted || (parent != null && parent.isCancelled)

  private def isStopped: Boolean = stopped || (parent != null && parent.isStopped)

  private def check(): Unit =
    if (Thread.currentThread() eq owner) && TaskRunner.takeInterrupt() then
      cancel()
    if isStopped then
      throw error()

  private def error(): WvletLangException =
    if isCancelled then
      StatusCode.QUERY_CANCELLED.newException("The query was cancelled")
    else
      StatusCode.QUERY_CANCELLED.newException("Another task of the query failed")

end QueryToken

object QueryToken:
  private val ambient = ThreadLocal[QueryToken]()

  /** The query the current thread works for, or null */
  def current: QueryToken = ambient.get()

  /** Run `body` with `t` (null for none) as the current thread's query */
  def withCurrent[A](t: QueryToken)(body: => A): A =
    val prev = ambient.get()
    if prev eq t then
      body
    else
      ambient.set(t)
      try body
      finally ambient.set(prev)

  /** `task`, run as part of the query of the thread calling this */
  private[exec] def inherit[A](task: () => A): () => A =
    val t = ambient.get()
    if t == null then
      task
    else
      () =>
        withCurrent(t) {
          t.check()
          task()
        }

  /**
    * Stop here if the current thread's query was cancelled or failed. Called per batch, and every
    * few thousand rows in loops over whole inputs
    */
  def check(): Unit =
    QueryCancel.check()
    val t = ambient.get()
    if t != null then
      t.check()

  /** Turn an interrupt caught while waiting into the query's cancellation */
  private[exec] def interruptedWait(e: InterruptedException): Throwable =
    val t = ambient.get()
    if t == null then
      e
    else
      t.cancel()
      t.error()

  /**
    * Run `body` as a query. When it was interrupted, it fails with QUERY_CANCELLED, with the
    * interrupt flag set again for the caller
    */
  def asQuery[A](body: QueryToken => A): A =
    val t = QueryToken(current)
    try
      withCurrent(t)(body(t))
    catch
      case e: Throwable =>
        t.abandon()
        // An interrupted file read fails with an IO error and leaves the flag set
        if e.isInstanceOf[InterruptedException] || TaskRunner.takeInterrupt() then
          t.cancel()
        if t.interrupted then
          TaskRunner.restoreInterrupt()
        if t.isCancelled && !e.isInstanceOf[VirtualMachineError] then
          throw t.error()
        else
          throw e

end QueryToken
