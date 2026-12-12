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

import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.exec.SpillCompat
import wvlet.lang.engine.exec.SpillFile
import wvlet.lang.engine.exec.SpillSpace
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema

import scala.collection.mutable

/**
  * The output of a query, kept for a reader after the query ended: its first batches in memory, up
  * to a budget, and the rest in a spill file of a space this result owns, so that the space
  * outlives the query's own. [[close]] deletes the file.
  */
final class SpooledResult private (
    val schema: Schema,
    private var head: Seq[Batch],
    space: SpillSpace | Null,
    file: SpillFile | Null,
    /** The rows of the query */
    val rowCount: Long
) extends AutoCloseable:
  @volatile
  private var closed = false

  /** The rows written to the spill file */
  def spilledRows: Long =
    if file == null then
      0L
    else
      file.rows

  /** Whether [[close]] was called */
  def isClosed: Boolean = closed

  /**
    * The batches in order: the ones in memory, then the spill file's, decoded one block at a time.
    * Reading after [[close]] fails
    */
  def batches: Iterator[Batch] =
    val inMemory = head
    val spilled  =
      if file == null then
        Iterator.empty
      else
        Iterator(()).flatMap(_ => file.read())
    inMemory.iterator ++ spilled

  override def close(): Unit =
    if !closed then
      closed = true
      head = Nil
      if space != null then
        space.close()

end SpooledResult

object SpooledResult:
  // Batches are written to the spill file in blocks of about this size, the memory a reader holds
  private val blockBytes = 4L << 20

  /**
    * Drain `op` into a result holding up to `memoryBudgetBytes` in memory (reserved in `memory`, as
    * [[MemoryContext.drain]] reserves them) and the rest in files under `directory`. Where files
    * can't be written ([[SpillCompat.isSupported]]), every batch stays in memory
    */
  private[engine] def drain(
      op: Operator,
      memory: MemoryContext,
      memoryBudgetBytes: Long,
      directory: String,
      latin1Strings: Boolean
  ): SpooledResult =
    val schema                   = op.schema
    val head                     = Seq.newBuilder[Batch]
    var headBytes                = 0L
    var rows                     = 0L
    var space: SpillSpace | Null = null
    var file: SpillFile | Null   = null
    val pending                  = mutable.ArrayBuffer.empty[Batch]
    var pendingBytes             = 0L

    def flush(): Unit =
      if pending.nonEmpty then
        file.nn.append(Batch.concat(schema, pending.toSeq))
        pending.clear()
        pendingBytes = 0L

    try
      var b = op.next()
      while b != null do
        memory.checkKilled()
        QueryToken.check()
        val c     = b.compact()
        val bytes = MemoryContext.estimatedBytes(c)
        rows += c.size
        if file == null && (!SpillCompat.isSupported || headBytes + bytes <= memoryBudgetBytes) then
          memory.reserve(c)
          head += c
          headBytes += bytes
        else
          if file == null then
            val s = SpillCompat.newSpace(directory, latin1Strings)
            space = s
            file = s.newFile(schema)
          pending += c
          pendingBytes += bytes
          if pendingBytes >= blockBytes then
            flush()
        b = op.next()
      flush()
      if file != null then
        file.nn.finish()
      SpooledResult(schema, head.result(), space, file, rows)
    catch
      case e: Throwable =>
        if space != null then
          space.nn.close()
        throw e
    end try

  end drain

end SpooledResult
