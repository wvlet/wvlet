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

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * Runs work as tasks of `runner` and hands each result to `done` on the calling thread, in the
  * order the work was submitted. Each task reserves the bytes it says it holds until its result is
  * taken: at most `capBytes` in flight, in at most `maxInFlight` tasks. [[submit]] waits for the
  * oldest past that.
  *
  * Used by one thread. A task no thread has started is run by the thread that waits for it
  * ([[ComputeOnce]]), so a caller that is itself a task of `runner` never waits for a task queued
  * behind it
  */
private[exec] final class OrderedTasks[A](
    runner: TaskRunner,
    memory: MemoryContext,
    capBytes: Long,
    maxInFlight: Int,
    done: A => Unit
):
  // Tells queued tasks not to start
  @volatile
  private var stopped = false

  private final class Task(val bytes: Long, held: MemoryContext, compute: () => A):
    private val once                            = ComputeOnce(compute)
    private var handle: TaskRunner.Handle[Unit] = null

    def start(): Unit = handle = runner.submit(() => once.runUnless(() => stopped))

    def isDone: Boolean = once.isDone

    /** The result, computed here unless the task has started */
    def get(): A = once.get()

    def cancel(): Unit =
      if handle != null then
        handle.cancel()

    def awaitIfStarted(): Unit = once.awaitIfStarted()

    def release(): Unit =
      cancel()
      held.release()

  private val inFlight = mutable.Queue.empty[Task]
  private var bytes    = 0L

  /** The bytes of the tasks in flight */
  def inFlightBytes: Long = bytes

  /**
    * Run `compute`, which holds `taskBytes`, in a task. False, with nothing left in flight, when
    * that passes the cap alone or the query has no room for it: the caller then computes it
    */
  def submit(taskBytes: Long)(compute: () => A): Boolean =
    // What ended tasks held returns now, not when a limit is reached
    while inFlight.nonEmpty && inFlight.head.isDone do
      takeOldest()
    if taskBytes > capBytes then
      drain()
      return false
    while inFlight.nonEmpty && (inFlight.size >= maxInFlight || bytes + taskBytes > capBytes) do
      takeOldest()
    val held = memory.child()
    if !held.reserveIfRoom(taskBytes) then
      drain()
      false
    else
      val t = Task(taskBytes, held, compute)
      // In the queue first, so that a failed submit leaves nothing behind that abort misses
      inFlight.enqueue(t)
      bytes += taskBytes
      t.start()
      true

  // The task stays in the queue until it has ended: a wait that is interrupted leaves it to abort
  private def takeOldest(): Unit =
    val result = inFlight.head.get()
    val t      = inFlight.dequeue()
    bytes -= t.bytes
    t.release()
    done(result)

  /** Take every result in flight, raising the first failure (call [[abort]] then) */
  def drain(): Unit =
    while inFlight.nonEmpty do
      takeOldest()

  /**
    * Give up the tasks in flight (after a failure): no queued one starts, the running ones are
    * waited for, and the reservations return. Raises nothing and takes no result
    */
  def abort(): Unit =
    stopped = true
    var interrupted = false
    inFlight.foreach(_.cancel())
    inFlight.foreach { t =>
      var ended = false
      while !ended do
        try
          t.awaitIfStarted()
          ended = true
        catch
          // An interrupt ends only the wait, and it clears the interrupt flag
          case _: InterruptedException =>
            interrupted = true
          case NonFatal(_) =>
      t.release()
    }
    inFlight.clear()
    bytes = 0L
    if interrupted then
      TaskRunner.restoreInterrupt()

end OrderedTasks
