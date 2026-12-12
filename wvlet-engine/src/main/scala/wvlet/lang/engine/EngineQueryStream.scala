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

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.exec.TaskGroup
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema

/**
  * A query left open after its first batch, whose reader pulls the next batches one call at a time
  * ([[WvletEngine.openStream]]). Each pull re-enters the query's task group, token, and memory
  * context and fails as [[WvletEngine.runQuery]] does; a failure, the end of the rows, or [[close]]
  * closes the query. Pulls and [[close]] must not run concurrently
  */
final class EngineQueryStream private[engine] (
    op: Operator,
    memory: MemoryContext,
    token: QueryToken,
    group: TaskGroup | Null,
    spillDirectory: String,
    latin1Strings: Boolean
) extends AutoCloseable:
  private var first: Batch | Null       = null
  private var finished                  = false
  private var closed                    = false
  private var failure: Throwable | Null = null

  def schema: Schema = op.schema

  /** Whether the query may produce more batches */
  def isRunning: Boolean = !finished

  private[engine] def start(): Unit =
    first = pull(op.next())
    if first == null then
      finish(abandon = false)

  /** The next batch, or null after the last one */
  def next(): Batch | Null =
    if closed then
      throw StatusCode.INVALID_ARGUMENT.newException("The query result is closed")
    if failure != null then
      throw failure.nn
    if first != null then
      val b = first
      first = null
      b
    else if finished then
      null
    else
      val b = pull(op.next())
      if b == null then
        finish(abandon = false)
      b

  /**
    * The remaining batches as a [[SpooledResult]], up to `memoryBudgetBytes` in memory and the rest
    * on disk, closing the query
    */
  def spoolRest(memoryBudgetBytes: Long, directory: Option[String]): SpooledResult =
    if closed then
      throw StatusCode.INVALID_ARGUMENT.newException("The query result is closed")
    val r = pull {
      SpooledResult.drain(
        schema,
        () => next(),
        memory,
        memoryBudgetBytes,
        directory.getOrElse(spillDirectory),
        latin1Strings
      )
    }
    close()
    r

  // A failure is kept, so that later reads raise it too
  private def pull[A](body: => A): A =
    token.adopt()
    try
      TaskGroup.withGroup(group) {
        QueryToken.resume(token) {
          try
            MemoryContext.withCurrent(memory)(body)
          catch
            case e: Throwable =>
              token.abandon()
              memory.abandon()
              finish(abandon = false)
              throw EngineQueryStream.queryError(memory, e)
        }
      }
    catch
      case e: Throwable =>
        if failure == null then
          failure = e
        throw e

  private def finish(abandon: Boolean): Unit =
    if !finished then
      finished = true
      first = null
      token.adopt()
      if abandon then
        token.abandon()
      try
        TaskGroup.withGroup(group) {
          QueryToken.withCurrent(token) {
            MemoryContext.withCurrent(memory) {
              QueryToken.closing(token)(op.close())
            }
          }
        }
      finally memory.close()

  /** Stop the query and release its memory; reading after it fails */
  override def close(): Unit =
    if !closed then
      closed = true
      finish(abandon = true)

end EngineQueryStream

object EngineQueryStream:
  /** A failure of a query as [[WvletEngine.runQuery]] reports it */
  private[engine] def queryError(memory: MemoryContext, e: Throwable): Throwable =
    e match
      case e: OutOfMemoryError =>
        MemoryContext.outOfHeap(memory, e)
      case e: ArithmeticException =>
        NumberOutOfRange(e)
      case _ =>
        e
