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

import wvlet.lang.api.WvletLangException
import wvlet.lang.api.search.*
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.FileWithSegment
import wvlet.lang.engine.catalog.lstore.SegmentLookup
import wvlet.lang.engine.catalog.lstore.TableFiles
import wvlet.lang.engine.catalog.lstore.TextIndexLookup
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.index.TextSegment
import wvlet.uni.log.LogSupport

import java.util.Arrays
import java.util.PriorityQueue

/**
  * A full-text search over an L-Store table that reads the text index of each file that has one,
  * and scans the others: `children` are the [[SearchMatchOp]]s over the files between those of
  * `files` with an index. It returns the rows and scores of a [[SearchScoreOp]] over the whole
  * table, in the same order, and reads its other columns only from the row groups with such rows.
  *
  * @param scan
  *   the scan of the whole table that this replaces
  * @param statistics
  *   what each of `children` adds the statistics of its rows to
  * @param columns
  *   the columns of `scan` that it returns before the score
  */
class SearchIndexOp private (
    scan: ScanOp,
    files: IndexedSeq[TableFiles[TextSegment]],
    fields: IndexedSeq[Int],
    override val children: Seq[Operator],
    statistics: Seq[SearchStatisticsSum],
    val spec: SearchSpec,
    texts: IndexedSeq[VExpr],
    columns: Array[Int],
    val schema: Schema,
    val top: Option[Long],
    runner: TaskRunner
) extends Operator
    with LogSupport:
  import SearchIndexOp.*

  private val indexed: IndexedSeq[FileWithSegment[TextSegment]] = files.collect {
    case TableFiles.Indexed(f) =>
      f
  }

  override protected def details: String =
    val scanned =
      files
        .collect { case TableFiles.Unindexed(_, n) =>
          n
        }
        .sum
    s"(${spec.display}, index files=${indexed.size}, scanned files=${scanned}${top
        .map(k => s", top=${k}")
        .getOrElse("")})"

  /** The same search returning `keep` of its columns, by inputs pruned to those */
  def withColumns(keep: Array[Int], inputs: Seq[Operator]): SearchIndexOp = SearchIndexOp(
    scan,
    files,
    fields,
    inputs,
    statistics,
    spec,
    texts,
    keep.map(columns(_)),
    Schema(keep.toIndexedSeq.map(schema(_)) :+ schema.fields.last),
    top,
    runner
  )

  /** The same search with other operators for the same inputs, running its own work as tasks */
  def withChildren(inputs: Seq[Operator], runner: TaskRunner): SearchIndexOp = SearchIndexOp(
    scan,
    files,
    fields,
    inputs,
    statistics,
    spec,
    texts,
    columns,
    schema,
    top,
    runner
  )

  private val memory                  = MemoryContext.current.child()
  private var result: Iterator[Batch] = null

  protected def nextBatch(): Batch =
    if result == null then
      // How much of the index and the files the search reads isn't counted
      QueryToken.countInput(None, _ => None)
      result = search().iterator.filter(_.size > 0)
    if result.hasNext then
      result.next()
    else
      result = Iterator.empty
      memory.release()
      null

  private def search(): Seq[Batch] =
    val inputs                   = children.iterator.zip(statistics)
    val parts: Array[Searchable] =
      files
        .map {
          case TableFiles.Indexed(f) =>
            Indexed(f)
          case _: TableFiles.Unindexed[?] =>
            val (input, sum) = inputs.next()
            scanned(input, sum)
        }
        .toArray
    SegmentLookup.checkFiles(scan.source)
    var found: Option[Seq[Batch]] = None
    // Every failure turns files into scanned rows
    while found.isEmpty do
      try
        found = Some(searchAll(parts.toIndexedSeq))
      catch
        case e: DamagedIndexes =>
          e.files
            .foreach { (part, file) =>
              warn(
                s"Scanning ${file.source.name}, as a text index file is damaged: ${e.getMessage}"
              )
              file.forgetSegment()
              val sum = SearchStatisticsSum(spec)
              val op  = matches(scan.withSource(file.source), spec, texts, columns, false, sum)
              parts(part) = scanned(op, sum)
            }
    found.get

  end search

  private def scanned(op: Operator, sum: SearchStatisticsSum): Scanned =
    val rows = memory.materialize(op)
    Scanned(rows, sum.result)

  private def searchAll(parts: IndexedSeq[Searchable]): Seq[Batch] =
    val chunks = parts
      .zipWithIndex
      .flatMap {
        case (Indexed(f), part) =>
          f.segment.chunks.indices.map(Chunk(part, f, _))
        case _ =>
          Nil
      }
    val sources =
      readingAll(chunks) { i =>
        val postings = chunks(i).postings(fields)
        // Made first, as it reads what the search needs
        val matcher = SearchMatcher(spec.parsed, postings)
        (matcher, matcher.statistics)
      }
    val scannedStatistics = parts.collect { case Scanned(_, s) =>
      s
    }
    val bm25 = Bm25(
      (scannedStatistics ++ sources.map(_._2)).foldLeft(SearchStatistics.empty(spec.parsed))(_ + _)
    )
    val best          = BestScores(top.filter(_ > 0))
    val scannedScores = parts.map {
      case Scanned(rows, _) =>
        val hits   = rows.column(rows.numColumns - 1)
        val scores =
          Array.tabulate(rows.size)(i => SearchHits.score(hits.get(i).asInstanceOf[String], bm25))
        best.add(scores)
        scores
      case _ =>
        Array.emptyDoubleArray
    }
    val hits    = readingAll(chunks)(i => best.search(sources(i)._1, bm25))
    val least   = best.least
    val readers =
      TaskRunner
        .inParallel(runner, parts.size) { p =>
          parts(p) match
            case Scanned(rows, _) =>
              val scores = scannedScores(p)
              val at     = scores.indices.filter(scores(_) >= least).toArray
              IndexedSeq(() =>
                Batch(
                  Array.tabulate(columns.length)(rows.column(_).gather(at, at.length)) :+
                    DoubleVec(at.map(scores(_)), null),
                  at.length
                )
              )
            case Indexed(f) =>
              val of     = chunks.indices.filter(chunks(_).part == p)
              val rows   = Array.newBuilder[Int]
              val scores = Array.newBuilder[Double]
              of.foreach { c =>
                val first = f.segment.chunks(chunks(c).chunk).firstRow.toInt
                val h     = hits(c)
                var i     = 0
                while i < h.size do
                  if h.scores(i) >= least then
                    rows += first + h.rows(i)
                    scores += h.scores(i)
                  i += 1
              }
              readersOf(f, rows.result(), scores.result())
        }
        .flatten
    TaskRunner
      .inParallel(runner, readers.size) { i =>
        val b = readers(i)()
        memory.reserve(b)
        b
      }
      .flatMap(b =>
        (0 until b.size by Batch.DefaultSize).map { from =>
          if b.size <= Batch.DefaultSize then
            b
          else
            val at = Array.range(from, math.min(b.size, from + Batch.DefaultSize))
            Batch(Array.tabulate(b.numColumns)(b.column(_).gather(at, at.length)), at.length)
        }
      )

  end searchAll

  // Reads the returned columns of the rows of a file
  private def readersOf(
      f: FileWithSegment[TextSegment],
      rows: Array[Int],
      scores: Array[Double]
  ): IndexedSeq[() => Batch] =
    if rows.isEmpty then
      IndexedSeq.empty
    else if columns.isEmpty then
      IndexedSeq(() => Batch(Array[Vec](DoubleVec(scores, null)), rows.length))
    else
      val names = columns.map(scan.sourceColumnName(_)).toSeq
      // A source reads a column once
      val once = names.distinct
      val at   = names.map(once.indexOf(_)).toArray
      f.readers(rows, ScanSpec(columns = Some(once), footerCache = scan.footerCache))
        .map { (from, read) => () =>
          val b = read()
          Batch(
            at.map(b.column(_)) :+ DoubleVec(Arrays.copyOfRange(scores, from, from + b.size), null),
            b.size
          )
        }

  // Runs `read` for all chunks, and fails with all files whose index is damaged
  private def readingAll[A](chunks: IndexedSeq[Chunk])(read: Int => A): IndexedSeq[A] =
    val results =
      TaskRunner.inParallel(runner, chunks.size) { i =>
        try
          Right(read(i))
        catch
          case e: WvletLangException if SegmentLookup.isDamaged(e) =>
            Left(e)
          case e: IndexOutOfBoundsException =>
            Left(SegmentLookup.damaged(e))
      }
    val damaged = chunks
      .zip(results)
      .collect { case (c, Left(_)) =>
        c.part -> c.file
      }
    results
      .collectFirst { case Left(e) =>
        e
      }
      .foreach(e => throw DamagedIndexes(damaged.distinctBy(_._1), e))
    results.collect { case Right(a) =>
      a
    }

end SearchIndexOp

object SearchIndexOp:
  /** Files whose rows a search has read, or can look up */
  private sealed trait Searchable

  /** Matching rows, with their hits as the last column, of files with these statistics */
  private case class Scanned(rows: Batch, statistics: SearchStatistics) extends Searchable
  private case class Indexed(file: FileWithSegment[TextSegment])        extends Searchable

  /** The files, each with its position among the searched ones, whose index can't be read */
  private class DamagedIndexes(
      val files: Seq[(Int, FileWithSegment[TextSegment])],
      cause: Throwable
  ) extends RuntimeException(cause.getMessage, cause)

  /** Part `chunk` of `file`, which is the `part`-th of the searched ones */
  private case class Chunk(part: Int, file: FileWithSegment[TextSegment], chunk: Int):
    /** Its postings, for one thread */
    def postings(fields: IndexedSeq[Int]): PostingsSource = file
      .segment
      .chunks(chunk)
      .source(fields, file.hiddenRows)

  /** Matching rows of a chunk in order, with their scores */
  private class Hits:
    var size: Int             = 0
    var rows: Array[Int]      = new Array[Int](16)
    var scores: Array[Double] = new Array[Double](16)

    def add(row: Int, score: Double): Unit =
      if size == rows.length then
        rows = Arrays.copyOf(rows, size * 2)
        scores = Arrays.copyOf(scores, size * 2)
      rows(size) = row
      scores(size) = score
      size += 1

  /** The `top` best scores found on any thread */
  private class BestScores(top: Option[Long]):
    private val scores = PriorityQueue[java.lang.Double]()

    /** Only rows that score at least this can be among the best. Never falls */
    @volatile
    var least: Double = Double.NegativeInfinity

    private def isAdded(q: PriorityQueue[java.lang.Double], score: Double): Boolean =
      if q.size < top.get then
        q.add(score)
      else if score > q.peek then
        q.poll()
        q.add(score)
      else
        false

    def add(found: Iterable[Double]): Unit =
      if top.isDefined then
        synchronized {
          found.foreach(isAdded(scores, _))
          if scores.size >= top.get then
            least = math.max(least, scores.peek)
        }

    /** The matching rows that can be among the best, and some that turned out not to be */
    def search(matcher: SearchMatcher, bm25: Bm25): Hits =
      val hits = Hits()
      if top.isEmpty then
        while matcher.next() do
          hits.add(matcher.row, matcher.score(bm25))
      else
        val own   = PriorityQueue[java.lang.Double]()
        var bound = least
        while matcher.nextAtLeast(bm25, bound) do
          val score = matcher.score(bm25)
          if score >= bound then
            hits.add(matcher.row, score)
            if isAdded(own, score) then
              bound = math.max(least, bound)
              if own.size >= top.get then
                bound = math.max(bound, own.peek)
                raise(bound)
        val best = Array.newBuilder[Double]
        own.forEach(x => best += x)
        add(best.result())
      hits

    private def raise(bound: Double): Unit = synchronized {
      least = math.max(least, bound)
    }

  end BestScores

  /**
    * The search `spec` in the columns `texts` of `input`, reading a text index. None when `input`
    * isn't a scan of all rows of an L-Store table with an index of these columns
    */
  def of(
      input: Operator,
      spec: SearchSpec,
      texts: IndexedSeq[VExpr],
      schema: Schema,
      parallel: Boolean,
      top: Option[Long]
  ): Option[SearchIndexOp] =
    input match
      case scan: ScanOp
          if scan.filter.isEmpty && scan.rowFilter.isEmpty && scan.runtimeFilters.isEmpty &&
            spec.parsed.root.isDefined =>
        val names = texts.collect { case c: ColRef =>
          scan.sourceColumnName(c.index)
        }
        if names.size < texts.size then
          None
        else
          TextIndexLookup
            .filesOf(scan.source, names, spec.analyzer)
            .map { (files, fields) =>
              val columns = scan.schema.fields.indices.toArray
              val inputs  = files.collect { case TableFiles.Unindexed(source, _) =>
                val sum = SearchStatisticsSum(spec)
                matches(scan.withSource(source), spec, texts, columns, parallel, sum) -> sum
              }
              SearchIndexOp(
                scan,
                files,
                fields,
                inputs.map(_._1),
                inputs.map(_._2),
                spec,
                texts,
                columns,
                schema,
                top,
                TaskRunner.Sequential
              )
            }
      case _ =>
        None

  private def matches(
      scan: ScanOp,
      spec: SearchSpec,
      texts: IndexedSeq[VExpr],
      columns: Array[Int],
      parallel: Boolean,
      sum: SearchStatisticsSum
  ): SearchMatchOp = SearchMatchOp(scan, spec, texts, sum, columns, parallel)

end SearchIndexOp
