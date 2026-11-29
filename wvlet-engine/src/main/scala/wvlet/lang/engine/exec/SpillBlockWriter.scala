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

import wvlet.lang.engine.vector.*

import scala.collection.mutable

/**
  * Writes batches to one spill file as blocks encoded by tasks of `runner`, appended in the order
  * they were added. At most `runner.parallelism` blocks are in flight. Used by one thread;
  * [[flush]] and [[abort]] wait for every block in flight.
  *
  * A block no task has started is encoded by the calling thread when its turn comes (each block is
  * a [[ComputeOnce]]), so a caller that is itself a task of `runner` never waits for a task queued
  * behind it. Its queued task is then cancelled, which drops its reference to the block: otherwise
  * the rows of every block the caller encoded would stay on the heap until a worker dequeued the
  * task
  */
final class SpillBlockWriter(file: SpillFile, schema: Schema, runner: TaskRunner):
  import AggSpillRouter.Block

  private val maxInFlight = math.max(1, runner.parallelism)

  private final class Pending(input: Seq[Batch]):
    // Dropped once encoded
    private var batches = input
    private val encoded = ComputeOnce { () =>
      val b = Batch.concat(schema, batches)
      batches = null
      Block(SpillBlocks.encode(b, file.latin1Strings), b.size, MemoryContext.estimatedBytes(b))
    }

    private val handle = runner.submit(() => encoded.run())

    /** The encoded block, encoding it here unless a task has started it */
    def get(): Block =
      try encoded.get()
      finally handle.cancel()

    /** Wait for the task if it started; one that hasn't never encodes anything */
    def drop(): Unit =
      handle.cancel()
      try
        handle.get()
      catch
        case _: Throwable =>

  private val queue = mutable.Queue.empty[Pending]

  /** Encode `batches` as one block */
  def add(batches: Seq[Batch]): Unit =
    while queue.size >= maxInFlight do
      writeOldest()
    queue.enqueue(Pending(batches))

  private def writeOldest(): Unit =
    val b = queue.dequeue().get()
    file.appendBlock(b.bytes, b.rows, b.estimatedBytes)

  /** Append every block in flight */
  def flush(): Unit =
    while queue.nonEmpty do
      writeOldest()

  /** Wait for every encoding task without writing more (after a failure) */
  def abort(): Unit =
    while queue.nonEmpty do
      queue.dequeue().drop()

end SpillBlockWriter
