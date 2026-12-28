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
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.lstore.FileWithSegment
import wvlet.lang.engine.catalog.lstore.SegmentLookup
import wvlet.lang.engine.catalog.lstore.TableFiles
import wvlet.lang.engine.catalog.lstore.VectorIndexLookup
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.plan.VExprs
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.index.VectorCluster
import wvlet.lang.lstore.index.VectorMetric
import wvlet.lang.lstore.index.VectorQuery
import wvlet.lang.lstore.index.VectorSegment
import wvlet.uni.log.LogSupport

import java.util.BitSet
import java.util.PriorityQueue
import scala.collection.mutable

/**
  * How much of an index a search reads
  *
  * @param share
  *   the part of the clusters to visit at least
  * @param minScored
  *   the number of rows to score at least, by visiting more clusters when a filter leaves few rows
  *   in each
  * @param candidates
  *   how many of the scored rows to score again by their 8-bit vectors
  * @param ranked
  *   how many of those to rank by their stored vectors
  */
case class NearestEffort(share: Double, minScored: Long, candidates: Int, ranked: Int)

object NearestEffort:
  val DefaultShare: Double = 0.1

  /** Reads and ranks every row, for the result of a scan */
  val All: NearestEffort = NearestEffort(1.0, Long.MaxValue, Int.MaxValue, Int.MaxValue)

  def of(k: Int, share: Option[Double]): NearestEffort = NearestEffort(
    share.getOrElse(DefaultShare),
    minScored = math.max(20000L, 200L * k),
    candidates = math.max(100, 10 * k),
    ranked = math.max(20, 2 * k)
  )

/**
  * A nearest-neighbor search over an L-Store table that reads the vector index of each file that
  * has one, and scans the others: `children` are the [[NearestOp]]s over the files between those of
  * `files` with an index. As a [[NearestOp]], it returns rows with their exact distances in input
  * order, for a stable sort by distance to pick the first k. Which rows these are is approximate,
  * but they are live, pass the filter, and are k whenever there are k
  * (`WvletFormal/LogCatalog/VectorSegments.lean`).
  *
  * @param scan
  *   the scan of the whole table that this replaces, without its filter
  * @param cond
  *   the filter, over the columns of `scan`
  * @param vector
  *   the column of `scan` with the vectors
  * @param columns
  *   the columns of `scan` that it returns before the distance
  */
class NearestIndexOp private (
    scan: ScanOp,
    files: IndexedSeq[TableFiles[VectorSegment]],
    override val children: Seq[Operator],
    cond: Option[VExpr],
    vector: Int,
    columns: Array[Int],
    val spec: NearestSpec,
    query: VectorQuery,
    effort: NearestEffort,
    distance: Field,
    runner: TaskRunner
) extends Operator
    with LogSupport:
  import NearestIndexOp.*

  val schema: Schema = Schema(columns.toIndexedSeq.map(scan.schema(_)) :+ distance)

  private val k = spec.k.toInt

  override protected def details: String =
    val indexed = files.count(_.isInstanceOf[TableFiles.Indexed[?]])
    val scanned =
      files
        .collect { case TableFiles.Unindexed(_, n) =>
          n
        }
        .sum
    s"(${spec.display}, approximate, effort=${effort
        .share}, index files=${indexed}, scanned files=${scanned})"

  private def copied(
      children: Seq[Operator] = children,
      columns: Array[Int] = columns,
      runner: TaskRunner = runner
  ): NearestIndexOp = NearestIndexOp(
    scan,
    files,
    children,
    cond,
    vector,
    columns,
    spec,
    query,
    effort,
    distance,
    runner
  )

  /** The same search returning `keep` of its columns, by inputs pruned to those */
  def withColumns(keep: Array[Int], inputs: Seq[Operator]): NearestIndexOp = copied(
    inputs,
    keep.map(columns(_))
  )

  /** The same search with other operators for the same inputs, running its own work as tasks */
  def withChildren(inputs: Seq[Operator], runner: TaskRunner): NearestIndexOp = copied(
    inputs,
    runner = runner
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

  override def close(): Unit =
    memory.release()
    super.close()

  private def search(): Seq[Batch] =
    val inputs                   = children.iterator
    val parts: Array[Searchable] =
      files
        .map {
          case TableFiles.Indexed(f) =>
            Indexed(f)
          case _: TableFiles.Unindexed[?] =>
            Scanned(memory.materialize(inputs.next()))
        }
        .toArray
    SegmentLookup.checkFiles(scan.source)
    filter(
      parts.collect { case i: Indexed =>
        i
      }
    )
    var found: Option[Seq[Batch]] = None
    // Every failure turns files into scanned rows
    while found.isEmpty do
      try
        found = Some(searchAll(parts.toIndexedSeq))
      catch
        case e: DamagedIndexes =>
          e.parts
            .foreach { part =>
              parts(part) match
                case Indexed(file) =>
                  warn(
                    s"Scanning ${file.source.name}, as its vector index is damaged: ${e.getMessage}"
                  )
                  file.forgetSegment()
                  parts(part) = scanned(file.source)
                case _ =>
            }
    found.get

  end search

  private def scanned(source: TableSource): Scanned = Scanned(
    memory.materialize(exact(scan.withSource(source), cond, vector, columns, spec, distance, false))
  )

  /** Finds the rows that pass the filter, by reading only its columns */
  private def filter(files: IndexedSeq[Indexed]): Unit = cond.foreach { cond =>
    val refs = mutable.BitSet.empty
    VExprs.collectRefs(cond, refs)
    val read = refs.toArray
    val at   = Array.fill(scan.schema.size)(-1)
    read.indices.foreach(i => at(read(i)) = i)
    val filter = VExprs.remap(cond, at)
    val names  = read.map(scan.sourceColumnName(_)).toSeq
    val once   = names.distinct
    val schema = Schema(read.toIndexedSeq.map(scan.schema(_)) :+ Field("row", PType.Int64))
    // Not the deleted rows: the filter may fail for one
    val tasks =
      TaskRunner
        .inParallel(runner, files.size) { f =>
          val i    = files(f)
          val all  = Array.range(0, i.file.rowCount)
          val live =
            if i.hidden == null then
              all
            else
              all.filterNot(i.isHidden)
          i.file.readers(live, scanSpec(once)).map((from, read) => (i, live, from, read))
        }
        .flatten
    val passing =
      TaskRunner.inParallel(runner, tasks.size) { t =>
        val (_, live, from, read) = tasks(t)
        val b                     = read()
        val rows = LongVec(PType.Int64, Array.tabulate(b.size)(i => live(from + i).toLong), null)
        val in   = Batch(names.map(n => b.column(once.indexOf(n))).toArray[Vec] :+ rows, b.size)
        val op   = FilterOp(BatchesOp(schema, Seq(in)), filter, Array(schema.size - 1))
        val out  = Array.newBuilder[Int]
        var kept = op.next()
        while kept != null do
          (0 until kept.size).foreach(i => out += kept.column(0).get(i).asInstanceOf[Long].toInt)
          kept = op.next()
        out.result()
      }
    files.foreach { i =>
      val set = BitSet(i.file.rowCount)
      tasks
        .indices
        .foreach(t =>
          if tasks(t)._1 eq i then
            passing(t).foreach(set.set(_))
        )
      i.passing = set
    }
  }

  private def scanSpec(names: Seq[String]): ScanSpec = ScanSpec(
    columns = Some(names),
    footerCache = scan.footerCache,
    flatFloatLists = scan.flatFloatLists
  )

  private def searchAll(parts: IndexedSeq[Searchable]): Seq[Batch] =
    val chunks = parts
      .zipWithIndex
      .flatMap {
        case (i: Indexed, part) =>
          i.file.segment.chunks.map(Chunk(part, i, _))
        case _ =>
          Nil
      }
    // The clusters of all chunks, the one whose center is nearest first
    val clusters = readingAll(chunks, chunks.indices) { c =>
      val chunk = chunks(c).chunk
      // Also reads the rows in no cluster, so that a damaged head fails here
      chunk.exactRows
      IndexedSeq.tabulate(chunk.clusterCount)(i => (c, i, chunk.centroidScore(i, query)))
    }.flatten.sortBy(-_._3)
    val (near, isAll) = candidates(chunks, clusters)
    // The rows to rank by their stored vectors, per file
    val rows = Array.fill(parts.size)(mutable.ArrayBuffer.empty[Int])
    def add(c: Chunk, r: Iterable[Int]): Unit = rows(c.part) ++= r.map(_ + c.first)
    near.foreach(x => add(chunks(x.chunk), Seq(x.cluster.rows(x.row))))
    chunks.foreach(c => add(c, c.chunk.exactRows.filter(c.accepts)))
    if isAll && near.size < effort.ranked then
      // They have equal distances, so the first k are enough
      var missing = k
      chunks.foreach { c =>
        val last = c.chunk.lastRows.iterator.filter(c.accepts).take(missing).toArray
        add(c, last)
        missing -= last.length
      }
    val names                     = (columns :+ vector).map(scan.sourceColumnName(_)).toSeq
    val once                      = names.distinct
    val at                        = names.map(once.indexOf(_)).toArray
    val readers: Seq[() => Batch] =
      TaskRunner
        .inParallel(runner, parts.size) { p =>
          parts(p) match
            case Scanned(b) =>
              Seq(() => b)
            case i: Indexed =>
              val sorted = rows(p).toArray.sorted
              if sorted.isEmpty then
                Nil
              else
                i.file.readers(sorted, scanSpec(once)).map((_, read) => () => ranked(read(), at))
        }
        .flatten
    TaskRunner.inParallel(runner, readers.size)(readers(_)())

  end searchAll

  /** The k nearest rows of `b`, whose columns `at` are the returned ones and the vectors */
  private def ranked(b: Batch, at: Array[Int]): Batch =
    val distances = spec.distances(b.column(at.last), b.size).asInstanceOf[DoubleVec]
    val known     = Array.range(0, b.size).filterNot(distances.isNull(_))
    val best      = NearestOp.smallest(distances.values, known, k)
    // The vectors may be parts of the array of a row group
    val out = Batch(at.init.map(b.column(_)) :+ distances, b.size)
      .gather(best, best.length)
      .compact()
    memory.reserve(out)
    out

  /**
    * The live rows that pass the filter which seem nearest in the visited clusters, and whether
    * these are all clusters
    */
  private def candidates(
      chunks: IndexedSeq[Chunk],
      clusters: IndexedSeq[(Int, Int, Double)]
  ): (IndexedSeq[Candidate], Boolean) =
    val wanted =
      math.min(clusters.size.toLong, math.ceil(effort.share * clusters.size).toLong).toInt
    val best = Best(effort.candidates)
    // The clusters of the candidates
    val held    = memory.child()
    var visited = 0
    var scored  = 0L
    while visited < clusters.size && (visited < wanted || scored < effort.minScored) do
      val until = math.min(
        clusters.size.toLong,
        visited.toLong + math.max(1, math.max(wanted, visited))
      )
      val round = clusters.slice(visited, until.toInt)
      val tasks = math.max(1, math.min(round.size, 4 * runner.parallelism))
      val found =
        readingAll(chunks, 0 until tasks, i => round(i)._1) { t =>
          val own   = Best(effort.candidates)
          var count = 0L
          var i     = t
          while i < round.size do
            val (c, n, _) = round(i)
            val chunk     = chunks(c)
            val cluster   = reading(c)(chunk.chunk.cluster(n))
            cluster.estimate(query, chunk.accepts) { (row, score) =>
              count += 1
              own.add(score, c, cluster, row)
            }
            i += tasks
          (own, count)
        }
      found.foreach { (own, count) =>
        best.addAll(own)
        scored += count
      }
      held.reserve(math.max(0L, best.retainedBytes - held.reservedBytes))
      visited = until.toInt
    end while
    val all = best.result
    val top =
      if all.size <= effort.ranked then
        all
      else
        val scores =
          readingAll(chunks, all.indices, i => all(i).chunk)(i =>
            all(i).cluster.score(query, all(i).row)
          )
        all.indices.sortBy(i => -scores(i)).take(effort.ranked).map(all(_))
    held.release()
    (top, visited == clusters.size)

  end candidates

  /** Runs `body`, which reads the index of chunk `c` */
  private def reading[A](c: Int)(body: => A): A =
    try
      body
    catch
      case e: WvletLangException if SegmentLookup.isDamaged(e) =>
        throw DamagedChunk(c, e)
      case e: IndexOutOfBoundsException =>
        throw DamagedChunk(c, SegmentLookup.damaged(e))

  // Runs `read` for all of `items`, and fails with the files whose index is damaged. An item reads
  // the chunk `chunkOf(item)`, unless `read` tells another one
  private def readingAll[A](
      chunks: IndexedSeq[Chunk],
      items: Range,
      chunkOf: Int => Int = identity
  )(read: Int => A): IndexedSeq[A] =
    val results =
      TaskRunner.inParallel(runner, items.size) { i =>
        try
          Right(reading(chunkOf(items(i)))(read(items(i))))
        catch
          case e: DamagedChunk =>
            Left(e)
      }
    val damaged = results.collect { case Left(e) =>
      e
    }
    damaged
      .headOption
      .foreach(e => throw DamagedIndexes(damaged.map(d => chunks(d.chunk).part).distinct, e))
    results.collect { case Right(a) =>
      a
    }

end NearestIndexOp

object NearestIndexOp:
  /** A search for more rows scans: it would read much of the table anyway */
  val MaxK: Int = 1000

  /** Files whose rows a search has read, or can look up */
  private sealed trait Searchable

  /** The nearest rows of files with their distances */
  private case class Scanned(rows: Batch) extends Searchable

  private case class Indexed(file: FileWithSegment[VectorSegment]) extends Searchable:
    /** The rows that pass the filter; null without a filter */
    var passing: BitSet = null
    lazy val hidden     = file.hiddenRows.orNull

    def isHidden(row: Int): Boolean = hidden != null && hidden.get(row)
    def accepts(row: Int): Boolean  = (passing == null || passing.get(row)) && !isHidden(row)

  /** A chunk of the `part`-th of the searched files */
  private class Chunk(val part: Int, file: Indexed, val chunk: wvlet.lang.lstore.index.VectorChunk):
    val first: Int              = chunk.firstRow.toInt
    val accepts: Int => Boolean = row => file.accepts(first + row)

  private class DamagedChunk(val chunk: Int, cause: Throwable)
      extends RuntimeException(cause.getMessage, cause)

  /** The positions of the files among the searched ones whose index can't be read */
  private class DamagedIndexes(val parts: Seq[Int], cause: Throwable)
      extends RuntimeException(cause.getMessage, cause)

  /** Row `row` of `cluster`, of the `chunk`-th chunk */
  private class Candidate(
      val score: Double,
      val chunk: Int,
      val cluster: VectorCluster,
      val row: Int
  )

  /** The `limit` candidates with the highest scores */
  private class Best(limit: Int):
    private val queue = PriorityQueue[Candidate]((a, b) =>
      java.lang.Double.compare(a.score, b.score)
    )

    def add(score: Double, chunk: Int, cluster: VectorCluster, row: Int): Unit =
      if queue.size < limit then
        queue.add(Candidate(score, chunk, cluster, row))
      else if score > queue.peek.score then
        queue.poll()
        queue.add(Candidate(score, chunk, cluster, row))

    def addAll(other: Best): Unit = other
      .queue
      .forEach(c => add(c.score, c.chunk, c.cluster, c.row))

    /** The memory that the clusters of the candidates take, in bytes */
    def retainedBytes: Long =
      val clusters = java.util.IdentityHashMap[VectorCluster, VectorCluster]()
      queue.forEach(c => clusters.put(c.cluster, c.cluster): Unit)
      var bytes = 0L
      clusters.keySet.forEach(c => bytes += c.retainedBytes)
      bytes

    def result: IndexedSeq[Candidate] = queue.toArray(Array.empty[Candidate]).toIndexedSeq

  /**
    * The search `spec` for the vectors in the column `vector` of `scan` among the rows that `cond`
    * accepts, reading a vector index. None when the source has no index of the column by the
    * metric, or the index can't tell which rows are nearest. `scanned` makes the [[NearestOp]] over
    * files that the index doesn't cover
    */
  def of(
      scan: ScanOp,
      cond: Option[VExpr],
      vector: Int,
      columns: Array[Int],
      spec: NearestSpec,
      distance: Field,
      effort: Option[NearestEffort] = None
  )(scanned: TableSource => Operator): Option[NearestIndexOp] =
    val refs = mutable.BitSet.empty
    cond.foreach(VExprs.collectRefs(_, refs))
    val isPlain = scan.rowFilter.isEmpty && scan.runtimeFilters.isEmpty
    if !isPlain || spec.query == null || spec.k > MaxK || (cond.isDefined && refs.isEmpty) then
      None
    else
      for
        metric <- VectorMetric.of(spec.metric.name)
        query  <- VectorQuery.of(spec.query.toArray, metric)
        found  <- VectorIndexLookup.filesOf(scan.source, scan.sourceColumnName(vector), metric)
        // A row of another length is an error of the scan, unless the filter drops it
        files = found.map {
          case TableFiles.Indexed(f)
              if f.segment.chunks.exists(c => c.dimension > 0 && c.dimension != query.dimension) =>
            TableFiles.Unindexed[VectorSegment](f.source, 1)
          case other =>
            other
        }
        if files.exists(_.isInstanceOf[TableFiles.Indexed[?]])
      yield
        val inputs = files.collect { case TableFiles.Unindexed(source, _) =>
          scanned(source)
        }
        NearestIndexOp(
          scan,
          files,
          inputs,
          cond,
          vector,
          columns,
          spec,
          query,
          effort.getOrElse(NearestEffort.of(spec.k.toInt, spec.effort)),
          distance,
          TaskRunner.Sequential
        )
    end if

  end of

  private def exact(
      scan: ScanOp,
      cond: Option[VExpr],
      vector: Int,
      columns: Array[Int],
      spec: NearestSpec,
      distance: Field,
      parallel: Boolean
  ): NearestOp = NearestOp(
    cond.fold[Operator](scan)(FilterOp(scan, _)),
    spec,
    ColRef(vector, scan.schema(vector).ptype, scan.schema(vector).name),
    columns,
    parallel,
    distance
  )

end NearestIndexOp
