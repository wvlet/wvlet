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

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.ScanSplits
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.SortKey
import wvlet.lang.engine.exec.SortSpill
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.vector.*

import scala.collection.mutable

/** Where a consumer fetches pages of one producer task: a live attempt, or committed output */
trait PageFetcher:
  /** Pages of `bucket` from `token` on, up to about `maxBytes`, acknowledging those below it */
  def fetch(bucket: Int, token: Long, maxBytes: Long): FetchResult

  /**
    * What [[fetch]] answers from token 0 for each of `buckets`, in one round trip, up to about
    * `maxBytes` in all: answers for a prefix of `buckets`. Empty when this fetcher reads one bucket
    * per call
    */
  def fetchStarts(buckets: IndexedSeq[Int], maxBytes: Long): IndexedSeq[FetchResult] =
    IndexedSeq.empty

  /** The consumer read all it needs: a final acknowledgement */
  def done(): Unit = ()

object PageFetcher:
  /** Fetch from attempt `buffer` in this process, as `consumer` */
  def of(buffer: ExchangeBuffer, consumer: String): PageFetcher =
    new PageFetcher:
      def fetch(bucket: Int, token: Long, maxBytes: Long): FetchResult = buffer.fetch(
        consumer,
        bucket,
        token,
        maxBytes
      )

      override def fetchStarts(buckets: IndexedSeq[Int], maxBytes: Long): IndexedSeq[FetchResult] =
        buffer.fetchStarts(consumer, buckets, maxBytes)

      override def done(): Unit = buffer.finishReader(consumer)

  /** Fetch from a committed attempt's spooled output */
  def of(output: CommittedOutput): PageFetcher =
    (bucket: Int, token: Long, maxBytes: Long) => output.fetch(bucket, token, maxBytes)

/**
  * The producers of an exchange input, as the coordinator knows them: where to fetch each task's
  * pages now. Asked again when an attempt is lost
  */
trait ExchangeProducers:
  def fetcher(task: ProducerTask): PageFetcher

/**
  * Reads the pages of `buckets` from each producer task of `tasks`, one (task, bucket) stream after
  * another, exactly once and in seq order (`design/distributed.md`, Pull protocol).
  *
  * Each stream keeps `next`, the seq it needs: a page with seq == next is accepted, one below is a
  * duplicate (a retry, a replay, or another attempt) and skipped, and one above is a gap, so the
  * reader fetches again from `next`. On an unknown attempt it asks `producers` for another fetcher
  * and keeps `next`, which relies on replayable producers (Determinism). A reader that stops early
  * calls [[close]] for the final acknowledgements. `idle` runs when a live producer has no page
  * ready yet.
  *
  * Starting a producer task's streams, the reader asks for the first pages of all of them at once
  * ([[PageFetcher.fetchStarts]]); each answer is the one a fetch from token 0 gives.
  */
final class ExchangeReader(
    schema: Schema,
    streams: IndexedSeq[(ProducerTask, Int)],
    producers: ExchangeProducers,
    maxBytes: Long,
    idle: () => Unit
):

  private var current              = 0
  private var fetcher: PageFetcher = null
  private var next                 = 0L
  private var pending              = Iterator.empty[ExchangePage]
  // The stream ends once `next` reaches this token of a finished producer (-1: not known yet)
  private var endAt = -1L
  // Answers read ahead for streams of the current producer task, by stream index, and the index
  // of the first stream not asked for yet
  private val starts     = scala.collection.mutable.LongMap.empty[FetchResult.Pages]
  private var startsUpTo = 0

  /** Pages skipped as duplicates, and fetches refused for a gap: for tests and statistics */
  var duplicates: Long = 0L
  var gaps: Long       = 0L

  /** The seq the current stream needs next */
  def nextSeq: Long = next

  /** The rows of the next accepted page, or None after the last stream */
  def nextBatch(): Option[Batch] =
    var out: Option[Batch] = None
    while out.isEmpty && current < streams.length do
      if pending.hasNext then
        out = accept(pending.next())
      else if endAt >= 0 && next >= endAt then
        endStream()
      else
        fetchMore()
    out

  /** Send the final acknowledgement to every producer task not read to the end */
  def close(): Unit =
    if current < streams.length then
      if fetcher != null then
        fetcher.done()
      starts.clear()
      streams
        .drop(current)
        .map(_._1)
        .distinct
        .foreach { t =>
          if fetcher == null || t != streams(current)._1 then
            producers.fetcher(t).done()
        }
      current = streams.length
      fetcher = null
      pending = Iterator.empty

  /**
    * Stop reading: send the final acknowledgement to the producer task being read only, as finding
    * one that hasn't started would wait for it
    */
  def stop(): Unit =
    if fetcher != null then
      fetcher.done()
      fetcher = null
    starts.clear()
    current = streams.length
    pending = Iterator.empty

  /** All rows, page by page. Closing them stops the reader */
  def batches: Iterator[Batch] & AutoCloseable =
    val rows = Iterator.continually(nextBatch()).takeWhile(_.isDefined).map(_.get)
    ExchangeSource.closeable(rows)(stop())

  private def accept(page: ExchangePage): Option[Batch] =
    val (task, bucket) = streams(current)
    val k              = page.key
    if k.query != task.query || k.stage != task.stage || k.task != task.task || k.bucket != bucket
    then
      throw StatusCode
        .CORRUPTED_EXCHANGE_PAGE
        .newException(s"Read page ${k} for ${task.pageKey(bucket, next)}")
    if k.seq == next then
      next += 1
      Some(page.batch(schema))
    else if k.seq < next then
      duplicates += 1
      None
    else
      // A gap: drop the rest of this answer and fetch from `next` again
      gaps += 1
      pending = Iterator.empty
      None

  private def fetchMore(): Unit =
    val (task, bucket) = streams(current)
    if fetcher == null then
      fetcher = producers.fetcher(task)
    if next == 0 && current >= startsUpTo then
      readStarts(task)
    val answer =
      starts.remove(current) match
        case Some(p) =>
          p
        case _ =>
          fetcher.fetch(bucket, next, maxBytes)
    answer match
      case FetchResult.Pages(pages, after, finished) =>
        pending = pages.iterator
        endAt =
          if finished then
            after
          else
            -1L
        if pages.isEmpty && !finished then
          idle()
      case FetchResult.UnknownAttempt =>
        fetcher = producers.fetcher(task)
        endAt = -1L
      case FetchResult.Gone =>
        throw StatusCode
          .QUERY_EXECUTION_FAILURE
          .newException(
            s"Exchange page ${task.pageKey(bucket, next)} was released; the query must run again"
          )

  end fetchMore

  // Read the first pages of the streams of `task` from the current one on, in one call. Only
  // answers with a page or the end are kept; others are fetched again as the stream comes up
  private def readStarts(task: ProducerTask): Unit =
    var end = current
    while end < streams.length && streams(end)._1 == task do
      end += 1
    startsUpTo = current + 1
    if end - current > 1 then
      val answers = fetcher.fetchStarts(streams.slice(current, end).map(_._2), maxBytes)
      // A fetcher that reads one bucket per call: no more asking for this task
      if answers.isEmpty then
        startsUpTo = end
      var useful = false
      answers
        .zipWithIndex
        .foreach {
          case (p @ FetchResult.Pages(pages, _, finished), i) if pages.nonEmpty || finished =>
            starts(current + i) = p
            useful = true
          case _ =>
        }
      // Nothing yet (a live producer): ask again at the next stream rather than fetching each
      if useful then
        startsUpTo = current + answers.size

  private def endStream(): Unit =
    val (task, _) = streams(current)
    current += 1
    next = 0L
    endAt = -1L
    pending = Iterator.empty
    if current >= streams.length || streams(current)._1 != task then
      fetcher.done()
      fetcher = null

end ExchangeReader

object ExchangeReader:
  /** Bytes asked per fetch */
  final val DefaultFetchBytes: Long = 8L << 20

  /** Reads `buckets` from every producer task of `tasks`, task by task */
  def apply(
      schema: Schema,
      tasks: IndexedSeq[ProducerTask],
      buckets: IndexedSeq[Int],
      producers: ExchangeProducers,
      maxBytes: Long = DefaultFetchBytes,
      idle: () => Unit
  ): ExchangeReader = new ExchangeReader(schema, streams(tasks, buckets), producers, maxBytes, idle)

  /** Every (producer task, bucket) stream of `buckets` from `tasks`, task by task */
  def streams(
      tasks: IndexedSeq[ProducerTask],
      buckets: IndexedSeq[Int]
  ): IndexedSeq[(ProducerTask, Int)] =
    for
      t <- tasks
      b <- buckets
    yield (t, b)

/**
  * A consumer task's input from an exchange: the rows of its (producer task, bucket) `streams`,
  * read in order by an [[ExchangeReader]] per scan. A consumer task scans it once: under `none` the
  * scan's final acknowledgements release the pages, and a second scan fails as *gone*.
  *
  * With `mergeKey` (a column, or -1), each stream comes sorted by that column, and the scan reads
  * every stream at once, merging them in its order ([[merged]]), for a merge join.
  *
  * With `parallel` (`distributed_parallel_exchange_reads`) and no merge key, [[scanSplits]] cuts
  * the scan into a part per producer task, each with a reader of its own, so the operators above
  * run on several threads. A producer task's streams stay in one part: its final acknowledgement
  * covers all its buckets. The parts' batches in part order are those of `scan`
  */
final class ExchangeSource(
    val name: String,
    val schema: Schema,
    streams: IndexedSeq[(ProducerTask, Int)],
    producers: ExchangeProducers,
    maxBytes: Long,
    idle: () => Unit,
    val mergeKey: Int = -1,
    parallel: Boolean = false
) extends TableSource:
  override def isInput: Boolean = false

  // The streams of each producer task, in read order
  private lazy val groups: IndexedSeq[IndexedSeq[(ProducerTask, Int)]] =
    val out = IndexedSeq.newBuilder[IndexedSeq[(ProducerTask, Int)]]
    var i   = 0
    while i < streams.length do
      var j = i + 1
      while j < streams.length && streams(j)._1 == streams(i)._1 do
        j += 1
      out += streams.slice(i, j)
      i = j
    out.result()

  private def read(part: IndexedSeq[(ProducerTask, Int)]): ExchangeReader =
    new ExchangeReader(schema, part, producers, maxBytes, idle)

  def scan(spec: ScanSpec): Iterator[Batch] =
    val rows =
      if mergeKey >= 0 then
        merged()
      else
        read(streams).batches
    project(rows, spec)

  private def project(rows: Iterator[Batch] & AutoCloseable, spec: ScanSpec): Iterator[Batch] =
    spec.columns match
      case None =>
        rows
      case Some(cols) =>
        val idx = cols.map(c => schema.names.indexOf(c)).toArray
        ExchangeSource.closeable(rows.map(_.select(idx)))(rows.close())

  override def sortedOn(column: String): Boolean = mergeKey >= 0 && schema(mergeKey).name == column

  override def mergeOrdered(column: String): Boolean = sortedOn(column)

  /**
    * The rows of every stream, merged by the merge key with a reader per stream, each fetching its
    * share of `maxBytes`. A NULL key sorts first, as the producers' sort puts it; a merge join
    * skips NULL keys wherever they come. A producer task's final acknowledgement waits until each
    * of its streams has ended, and goes to its current fetcher. Closing the rows ends every stream,
    * as a merge join that stops reading one input early does
    */
  private def merged(): Iterator[Batch] & AutoCloseable =
    val remaining = mutable.Map.empty[ProducerTask, Int]
    streams.foreach((t, _) => remaining(t) = remaining.getOrElse(t, 0) + 1)
    val shared =
      new ExchangeProducers:
        def fetcher(task: ProducerTask): PageFetcher =
          val f = producers.fetcher(task)
          new PageFetcher:
            def fetch(bucket: Int, token: Long, maxBytes: Long): FetchResult = f.fetch(
              bucket,
              token,
              maxBytes
            )
            override def done(): Unit =
              val last = remaining.synchronized {
                remaining(task) -= 1
                remaining(task) == 0
              }
              if last then
                producers.fetcher(task).done()
    val bytes   = math.max(maxBytes / math.max(streams.size, 1), ExchangeSource.MinStreamFetchBytes)
    val readers = streams.map(s => new ExchangeReader(schema, IndexedSeq(s), shared, bytes, idle))
    val key     = ColRef(mergeKey, schema(mergeKey).ptype, schema(mergeKey).name)
    val merge   = SortSpill.Merge(
      schema,
      IndexedSeq(SortKey(key, true, true)),
      readers.map(_.batches),
      Long.MaxValue
    )
    ExchangeSource.closeable(merge)(readers.foreach(_.close()))

  end merged

  override def canSplit: Boolean = parallel && mergeKey < 0 && groups.size > 1

  override def scanSplits(spec: ScanSpec): Option[ScanSplits] =
    Option.when(canSplit) {
      val readers = new Array[ExchangeReader](groups.size)
      ScanSplits(
        groups
          .indices
          .map { i => () =>
            val r = read(groups(i))
            readers.synchronized {
              readers(i) = r
            }
            project(r.batches, spec)
          },
        // Final acknowledgements of parts stopped early, or never started (a satisfied LIMIT)
        () =>
          groups
            .indices
            .foreach { i =>
              readers.synchronized(readers(i)) match
                case null =>
                  read(groups(i)).close()
                case r =>
                  r.close()
            }
      )
    }

end ExchangeSource

object ExchangeSource:
  private[distributed] def closeable(rows: Iterator[Batch])(onClose: => Unit): Iterator[Batch] &
    AutoCloseable =
    new Iterator[Batch] with AutoCloseable:
      def hasNext: Boolean = rows.hasNext
      def next(): Batch    = rows.next()
      def close(): Unit    = onClose

  /** The least bytes a merged read asks per stream ([[ExchangeSource.mergeKey]]) */
  final val MinStreamFetchBytes: Long = 256L << 10

  /** The rows of `buckets` from every producer task of `tasks` */
  def apply(
      name: String,
      schema: Schema,
      tasks: IndexedSeq[ProducerTask],
      buckets: IndexedSeq[Int],
      producers: ExchangeProducers,
      maxBytes: Long = ExchangeReader.DefaultFetchBytes,
      idle: () => Unit
  ): ExchangeSource =
    new ExchangeSource(
      name,
      schema,
      ExchangeReader.streams(tasks, buckets),
      producers,
      maxBytes,
      idle
    )
