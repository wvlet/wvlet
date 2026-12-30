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
import wvlet.lang.compiler.query.InputMeter
import wvlet.lang.compiler.query.QueryResources

/**
  * Tells the threads of one query to stop. It is current on the thread that runs the query and on
  * the pool threads running its tasks ([[QueryToken.inherit]]); long loops call
  * [[QueryToken.check]].
  *
  * @param parent
  *   The query that this one runs inside (e.g. a statement's inner read), or null
  */
final class QueryToken private (private val parent: QueryToken):
  @volatile
  private var owner = Thread.currentThread()

  /**
    * Set to have the query's operators profiled; a query inside another one is part of its profile
    */
  @volatile
  private[engine] var profile: QueryProfile =
    if parent == null then
      null
    else
      parent.profile

  /** Set to report the query's progress while it runs */
  @volatile
  private[engine] var progress: QueryProgress =
    if parent == null then
      null
    else
      parent.progress

  /** Counts what the query uses, with the queries inside it; null: not counted */
  @volatile
  private[engine] var resources: QueryResources =
    if parent == null then
      null
    else
      parent.resources

  /** Make the current thread the query's owner, for a query run in steps on several threads */
  private[engine] def adopt(): Unit = owner = Thread.currentThread()

  @volatile
  private var stopped = false

  @volatile
  private var interrupted = false

  private val cancelHooks = scala.collection.mutable.LinkedHashSet.empty[() => Unit]

  /** Stop the query because it was cancelled */
  def cancel(): Unit =
    interrupted = true
    stopped = true
    runHooks()

  private def runHooks(): Unit =
    val hooks = cancelHooks.synchronized(cancelHooks.toList)
    hooks.foreach { h =>
      try
        h()
      catch
        case _: Throwable =>
    }

  /**
    * Run `hook` when this query, or a query it runs inside, is cancelled or fails, at once if it
    * was already cancelled. A scan blocked on a remote query registers one to stop that query, as a
    * cancelled query waits for its tasks. Closing the returned handle removes the hook
    */
  def onCancel(f: () => Unit): AutoCloseable =
    val ran              = java.util.concurrent.atomic.AtomicBoolean(false)
    val hook: () => Unit =
      () =>
        if ran.compareAndSet(false, true) then
          f()
    val tokens = Iterator.iterate(this)(_.parent).takeWhile(_ != null).toList
    tokens.foreach(t => t.cancelHooks.synchronized(t.cancelHooks += hook))
    if isCancelled then
      hook()
    () => tokens.foreach(t => t.cancelHooks.synchronized(t.cancelHooks -= hook))

  /**
    * Stop the tasks of a query that failed. Allocates nothing unless hooks are registered, as it
    * runs right after an OutOfMemoryError
    */
  def abandon(): Unit =
    stopped = true
    // Tasks blocked on remote queries would keep the failed query's close waiting
    if cancelHooks.nonEmpty then
      runHooks()

  /** Whether the query, or the one it runs inside, was cancelled */
  def isCancelled: Boolean = interrupted || (parent != null && parent.isCancelled)

  private def isStopped: Boolean = stopped || (parent != null && parent.isStopped)

  // The owner is closing the query's operators: it waits for their tasks whatever happens
  @volatile
  private var closing = false

  private def isClosing: Boolean = closing && (Thread.currentThread() eq owner)

  private def check(): Unit =
    if isClosing then
      return
    if (Thread.currentThread() eq owner) && TaskRunner.takeInterrupt() then
      cancel()
    if isStopped then
      throw error()
    if progress != null then
      progress.reportIfDue()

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
      try
        if t == null || t.resources == null then
          body
        else
          CpuCharge.run(t.resources)(body)
      finally ambient.set(prev)

  // Whether the current thread works for its query only while a library calls back on it
  private val lent = ThreadLocal[java.lang.Boolean]()

  /**
    * Run `body` for query `t` on a thread of no query, such as a library's prefetch thread: a
    * cancel of `t` stops the remote reads of `body`, while an interrupt of the thread, which the
    * library sends when another of its reads fails, fails only `body` and doesn't cancel `t`
    */
  def lending[A](t: QueryToken)(body: => A): A =
    if t == null || ambient.get() != null then
      body
    else
      lent.set(true)
      try withCurrent(t)(body)
      finally lent.remove()

  /** Whether the current thread runs [[lending]] */
  private[exec] def isLent: Boolean = lent.get() != null

  /** `task`, run as part of the query of the thread calling this */
  private[exec] def inherit[A](task: () => A): () => A =
    val t = ambient.get()
    if t == null then
      task
    else if t.profile == null then
      () => withCurrent(t)(task())
    else
      val counted = OperatorStats.inherit(task)
      () => withCurrent(t)(counted())

  /**
    * Stop here if the current thread's query was cancelled or failed. Called per batch, and every
    * few thousand rows in loops over whole inputs
    */
  def check(): Unit =
    QueryCancel.check()
    val t = ambient.get()
    if t != null then
      t.check()

  /**
    * Run `wait`, turning an interrupt into the query's cancellation. While the query closes its
    * operators, the cancellation is recorded and the wait goes on, so that nothing closes under
    * tasks that still run
    */
  private[exec] def awaiting[A](wait: () => A): A =
    var result: Option[A] = None
    while result.isEmpty do
      try
        result = Some(OperatorStats.waiting(wait()))
      catch
        case e: InterruptedException =>
          val t = ambient.get()
          if t == null || isLent then
            throw e
          t.cancel()
          if !t.isClosing then
            throw t.error()
    result.get

  /**
    * Run `body` as a query. When it was interrupted, it fails with QUERY_CANCELLED, with the
    * interrupt flag set again for the caller, even when `body` caught the cancellation and returned
    */
  def asQuery[A](body: QueryToken => A): A =
    val t = open()
    resume(t)(body(t))

  /** [[asQuery]], counting what the query uses in `resources` */
  private[engine] def asCountedQuery[A](resources: QueryResources)(body: QueryToken => A): A =
    val t = open()
    t.resources = resources
    resume(t)(body(t))

  /**
    * Add the rows and bytes that a scan of the current thread's query is about to read; None: not
    * known. Fails if the query may not read them
    */
  private[exec] def countInput(input: => (Option[Long], Option[Long])): Unit =
    val t = current
    if t != null && t.resources != null then
      val (rows, bytes) = input
      t.resources.addInput(rows, bytes)
      t.resources.meter.check()

  /** Whether something limits what the current thread's query reads */
  private[exec] def hasMeter: Boolean =
    val t = current
    t != null && t.resources != null && (t.resources.meter ne InputMeter.none)

  /**
    * Tell the limits of the current thread's query of `bytes` that a scan read without counting
    * them before ([[countInput]]). Fails if the query may not read on
    */
  private[exec] def meterInput(bytes: Long): Unit =
    val t = current
    if t != null && t.resources != null then
      t.resources.meter.read(bytes)
      t.resources.meter.check()

  /** A token for a query run in several steps, each through [[resume]] */
  private[engine] def open(): QueryToken = QueryToken(current)

  /** Run `body` as a step of query `t`, failing as [[asQuery]] does */
  private[engine] def resume[A](t: QueryToken)(body: => A): A =
    try
      val r = withCurrent(t)(body)
      if t.interrupted then
        throw t.error()
      r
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

  /** Close a query's operators on its own thread, waiting for their tasks ([[awaiting]]) */
  def closing[A](t: QueryToken)(body: => A): A =
    // A flag left set (e.g. by an interrupted file read) would abort the first wait
    if TaskRunner.takeInterrupt() then
      t.cancel()
    t.closing = true
    try body
    finally t.closing = false

end QueryToken
