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
package wvlet.lang.engine.distributed

import wvlet.lang.engine.catalog.*
import wvlet.lang.engine.catalog.lstore.SegmentLookup
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.runtime.RuntimePlan.*
import wvlet.lang.engine.vector.*

/** Task `task` of `tasks` of a stage, and where it reads its exchange inputs */
final case class TaskSlice(
    task: Int,
    tasks: Int,
    // For each producer stage the task reads: its (producer task, bucket) streams, in read order
    inputs: Map[Int, IndexedSeq[(ProducerTask, Int)]],
    producers: ExchangeProducers,
    idle: () => Unit,
    // Cut every scan into chunks of this many rows, dealt to tasks in turn (for tests)
    chunkRows: Option[Int] = None,
    // Read each exchange input's producer tasks in parallel (distributed_parallel_exchange_reads)
    parallelReads: Boolean = false
)

/**
  * Binds a stage fragment decoded by a worker to one of its tasks: each [[ExchangeInput]] becomes
  * an [[ExchangeSource]] over the task's streams, each other scan reads the task's slice of its
  * source ([[SlicedSource]]), and VALUES rows are read by task 0 only. The scan of a `Nearest` with
  * `index` reads whole files, as their vector index has the rows of a file
  */
object TaskBinder:
  def bind(p: RuntimePlan, slice: TaskSlice): RuntimePlan =
    p match
      case s @ Scan(e: ExchangeInput, _, _, _) =>
        s.copy(source =
          new ExchangeSource(
            e.name,
            e.schema,
            slice.inputs(e.stage),
            slice.producers,
            ExchangeReader.DefaultFetchBytes,
            slice.idle,
            e.mergeKey,
            slice.parallelReads
          )
        )
      case s: Scan =>
        s.copy(source = SlicedSource(s.source, slice.task, slice.tasks, slice.chunkRows))
      case v: Values =>
        if slice.task == 0 then
          v
        else
          v.copy(rows =
            Batch.empty(Schema(v.rows.columns.toIndexedSeq.map(c => Field("", c.ptype))))
          )
      case n: Nearest if n.index =>
        n.copy(child = bindFiles(n.child, slice))
      case other =>
        other.withChildren(other.children.map(bind(_, slice)))

  private def bindFiles(p: RuntimePlan, slice: TaskSlice): RuntimePlan =
    p match
      case s: Scan =>
        SegmentLookup.filesOfTask(s.source, slice.task, slice.tasks) match
          case Some(files) =>
            s.copy(source = files)
          case None =>
            bind(s, slice)
      case other =>
        other.withChildren(other.children.map(bindFiles(_, slice)))

end TaskBinder

/**
  * The rows of `inner` that task `slice` of `of` reads: the parts of its scan splits (Parquet row
  * groups) whose index modulo `of` is `slice`, or all rows for task 0 when the source doesn't
  * split. With `chunkRows`, every task reads the whole source and keeps the chunks of that many
  * rows whose index modulo `of` is its slice. Part order and chunk cuts depend only on the source,
  * so every attempt of a task reads the same rows in the same order. Parts with buckets
  * ([[ScanSplits.buckets]], of a [[BucketedSource]]) go by bucket instead: those whose bucket
  * modulo `of` is `slice`, and parts without one (NULLs, bucket -1) to task 0
  */
final class SlicedSource(val inner: TableSource, slice: Int, of: Int, chunks: Option[Int])
    extends TableSource:
  // A bucketed source is read by its parts' buckets, never in chunks
  private val chunkRows =
    inner match
      case _: BucketedSource =>
        None
      case _ =>
        chunks

  def name: String   = inner.name
  def schema: Schema = inner.schema

  def scan(spec: ScanSpec): Iterator[Batch] =
    scanSplits(spec) match
      case Some(s) =>
        val it = s.parts.iterator.flatMap(_())
        new Iterator[Batch]:
          private var closed   = false
          def hasNext: Boolean =
            val more = it.hasNext
            if !more && !closed then
              closed = true
              s.close()
            more

          def next(): Batch = it.next()
      case None =>
        chunkRows match
          case None =>
            if slice == 0 then
              inner.scan(spec)
            else
              Iterator.empty
          case Some(n) =>
            var index = -1L
            inner
              .scan(spec)
              .flatMap { b =>
                Iterator.range(0, b.size, n).map(from => b.slice(from, math.min(from + n, b.size)))
              }
              .filter { _ =>
                index += 1
                index % of == slice
              }

  override def scanSplits(spec: ScanSpec): Option[ScanSplits] =
    if chunkRows.nonEmpty then
      None
    else
      inner
        .scanSplits(spec)
        .map { s =>
          val mine =
            if s.buckets.nonEmpty then
              s.parts.indices.filter(i => math.max(s.buckets(i), 0) % of == slice)
            else
              s.parts.indices.filter(_ % of == slice)
          if mine.isEmpty then
            // One empty part, so that the scan still reads as split
            ScanSplits(IndexedSeq(() => Iterator.empty), s.close, IndexedSeq(0L))
          else
            ScanSplits(
              mine.map(s.parts),
              s.close,
              if s.rows.isEmpty then
                IndexedSeq.empty
              else
                mine.map(s.rows)
              ,
              if s.bytes.isEmpty then
                IndexedSeq.empty
              else
                mine.map(s.bytes)
              ,
              remote = s.remote,
              exactRows = s.exactRows
            )
        }

  override def canSplit: Boolean                          = inner.canSplit && chunkRows.isEmpty
  override def supportsFilter: Boolean                    = inner.supportsFilter
  override def canFilterOn(column: String): Boolean       = inner.canFilterOn(column)
  override def supportsRowFilter: Boolean                 = inner.supportsRowFilter
  override def canRowFilterOn(column: String): Boolean    = inner.canRowFilterOn(column)
  override def canCompareRealsOn(column: String): Boolean = inner.canCompareRealsOn(column)
  override def takesKeyFilters: Boolean                   = inner.takesKeyFilters
  override def takesKeyRanges: Boolean                    = inner.takesKeyRanges
  override def takesStringKeys(column: String): Boolean   = inner.takesStringKeys(column)
  override def supportsKeySetRowGroups: Boolean           = inner.supportsKeySetRowGroups
  override def columnRange(column: String): Option[(Long, Long)]   = inner.columnRange(column)
  override def realRange(column: String): Option[(Double, Double)] = inner.realRange(column)
  override def estimatedRows: Option[Long]                         = inner.estimatedRows
  override def isInput: Boolean                                    = inner.isInput
  // The task of slice 0 counts a source that is read whole by each task
  override def scanned(spec: ScanSpec): (Option[Long], Option[Long]) =
    if slice == 0 then
      inner.scanned(spec)
    else
      (Some(0L), Some(0L))

  override def estimatedDistinct(column: String): Option[Double] = inner.estimatedDistinct(column)
  override def valueCounts(column: String): Option[ValueCounts]  = inner.valueCounts(column)
  override def keyRunLength(column: String): Option[Double]      = inner.keyRunLength(column)
  override def uniqueKeys: Seq[Seq[String]]                      = inner.uniqueKeys
  override def noNulls(column: String): Boolean                  = inner.noNulls(column)
  override def explainDetail(indent: Int): Option[String]        = inner.explainDetail(indent)
  override def key: Any                                          = (inner.key, slice, of)

end SlicedSource
