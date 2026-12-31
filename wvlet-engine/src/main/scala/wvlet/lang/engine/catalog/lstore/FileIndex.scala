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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.lstore.LogSegmentCodec
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.LogValue.*

import scala.collection.mutable

/**
  * A data file a root covers, without its row: its id, the seq its rows date from when a rewrite
  * added it, and the seq that removed it (`Long.MaxValue` for one live at the root's seq)
  */
case class IndexedFile(id: FileId, since: Option[Long], removed: Long = Long.MaxValue):
  /** The seq the file's rows date from */
  def dated: Long = since.getOrElse(id.seq)

  /** Whether the file is live at `seq`, before removals after the root */
  def visibleAt(seq: Long): Boolean = id.seq <= seq && seq < removed

/**
  * The ids of the files of one root partition set, in id order, as runs of ids that differ in one
  * field by a constant step. It decides liveness without the partition set
  */
class FileIndex private (private val runs: IndexedSeq[FileIndex.Run]):
  /** The number of files */
  val size: Long = runs.iterator.map(_.length.toLong).sum

  /** The number of runs */
  def runCount: Int = runs.size

  /** The file with id `f` */
  def lookup(f: FileId): Option[IndexedFile] =
    val ord = summon[Ordering[FileId]]
    // The last run that starts at or before `f`
    var lo = 0
    var hi = runs.size
    while lo < hi do
      val mid = (lo + hi) >>> 1
      if ord.lteq(runs(mid).first, f) then
        lo = mid + 1
      else
        hi = mid
    Option.when(lo > 0)(runs(lo - 1)).flatMap(_.find(f))

  /** Every file, in id order */
  def files: Iterator[IndexedFile] = runs
    .iterator
    .flatMap(r => Iterator.range(0, r.length).map(r.apply))

object FileIndex:
  private val formatVersion = 1
  private val relation      = "file_ids"

  // The field of the ids a run steps
  private val StepSeq = 0
  private val StepTx  = 1
  private val StepOp  = 2
  private val StepN   = 3

  /** `length` files from `first`, whose field `axis` grows by `step` */
  private[lstore] case class Run(
      first: FileId,
      axis: Int,
      step: Long,
      length: Int,
      since: Option[Long],
      removed: Long
  ):
    def apply(i: Int): IndexedFile =
      val d  = step * i
      val id =
        axis match
          case StepSeq =>
            first.copy(seq = first.seq + d)
          case StepTx =>
            first.copy(tx = first.tx + d.toInt)
          case StepOp =>
            first.copy(op = first.op + d.toInt)
          case _ =>
            first.copy(n = first.n + d.toInt)
      IndexedFile(id, since, removed)

    def find(f: FileId): Option[IndexedFile] =
      val d = field(f, axis) - field(first, axis)
      Option
        .when(d >= 0 && d % step == 0 && d / step < length)(apply((d / step).toInt))
        .filter(_.id == f)

  private def field(f: FileId, axis: Int): Long =
    axis match
      case StepSeq =>
        f.seq
      case StepTx =>
        f.tx
      case StepOp =>
        f.op
      case _ =>
        f.n

  // The one field in which `b` is after `a`, all others equal
  private def stepOf(a: FileId, b: FileId): Option[(Int, Long)] = (StepSeq to StepN).filter(x =>
    field(a, x) != field(b, x)
  ) match
    case Seq(x) =>
      Some(x -> (field(b, x) - field(a, x)))
    case _ =>
      None

  /** The index of `files`, which are in id order without repeats */
  def of(files: Iterable[IndexedFile]): FileIndex =
    val runs = IndexedSeq.newBuilder[Run]
    var open = Option.empty[(Run, FileId)]
    files.foreach { f =>
      val single   = Run(f.id, StepN, 1, 1, f.since, f.removed)
      val extended = open
        .filter((r, _) => r.since == f.since && r.removed == f.removed)
        .flatMap((r, last) =>
          stepOf(last, f.id).collect {
            case (axis, step) if r.length == 1 || (axis == r.axis && step == r.step) =>
              r.copy(axis = axis, step = step, length = r.length + 1)
          }
        )
      if extended.isEmpty then
        open.foreach((r, _) => runs += r)
      open = Some(extended.getOrElse(single) -> f.id)
    }
    open.foreach((r, _) => runs += r)
    FileIndex(runs.result())

  /**
    * The segment payload: `[["file_ids",
    * [[seq, tx, op, n, axis, step, length, since, removed] ...]]]`, where `seq` is the difference
    * from the run before, and `since` (or nil) and `removed` (nil: live) are differences from the
    * run's own seq
    */
  def encode(index: FileIndex): Array[Byte] = LogSegmentCodec.encode(formatVersion, value(index))

  private def value(index: FileIndex): LogValue =
    var prev = 0L
    val runs = index
      .runs
      .map { r =>
        val f     = r.first
        val delta = f.seq - prev
        prev = f.seq
        ArrayValue(
          Seq(
            LongValue(delta),
            LongValue(f.tx),
            LongValue(f.op),
            LongValue(f.n),
            LongValue(r.axis),
            LongValue(r.step),
            LongValue(r.length),
            r.since.fold(NullValue)(s => LongValue(f.seq - s)),
            if r.removed == Long.MaxValue then
              NullValue
            else
              LongValue(r.removed - f.seq)
          )
        )
      }
    ArrayValue(Seq(ArrayValue(Seq(StringValue(relation), ArrayValue(runs)))))

  def decode(bytes: Array[Byte]): FileIndex =
    def bad(v: Any): Nothing =
      throw StatusCode.UNSUPPORTED_LOG_FORMAT.newException(s"Invalid file index: ${v}")
    val (version, payload) = LogSegmentCodec.decode(bytes)
    if version != formatVersion then
      bad(s"format ${version}")
    payload match
      case ArrayValue(Seq(ArrayValue(Seq(StringValue(`relation`), ArrayValue(rs))))) =>
        var prev = 0L
        val runs = rs.map {
          case ArrayValue(
                Seq(
                  LongValue(delta),
                  LongValue(tx),
                  LongValue(op),
                  LongValue(n),
                  LongValue(axis),
                  LongValue(step),
                  LongValue(length),
                  since,
                  removed
                )
              ) if axis >= StepSeq && axis <= StepN && step > 0 && length > 0 =>
            val seq = prev + delta
            prev = seq
            Run(
              FileId(seq, tx.toInt, op.toInt, n.toInt),
              axis.toInt,
              step,
              length.toInt,
              since match
                case NullValue =>
                  None
                case LongValue(d) =>
                  Some(seq - d)
                case other =>
                  bad(other)
              ,
              removed match
                case NullValue =>
                  Long.MaxValue
                case LongValue(d) =>
                  seq + d
                case other =>
                  bad(other)
            )
          case other =>
            bad(other)
        }
        FileIndex(runs.toIndexedSeq)
      case other =>
        bad(other)
    end match

  end decode

end FileIndex

/**
  * Reads file indexes from the database's storage, keeping recently used ones: an index never
  * changes. A missing or damaged index fails the caller, which must not take its files as removed
  */
class FileIndexes(storage: LogStorage, maxCached: Int = 64):
  private val cache = mutable.LinkedHashMap.empty[String, FileIndex]

  def of(ref: SegmentRef): FileIndex = cached(ref.path).getOrElse {
    val index = FileIndex.decode(RootFiles.read(storage, ref.path, ref.checksum, "File index"))
    cache.synchronized {
      if cache.size >= maxCached then
        cache.remove(cache.head._1)
      cache(ref.path) = index
    }
    index
  }

  // Re-inserting a hit keeps the most recently used ones
  private def cached(path: String): Option[FileIndex] = cache.synchronized(
    cache
      .remove(path)
      .map { i =>
        cache(path) = i
        i
      }
  )

end FileIndexes

/** Reads files a root names, which are checked when first read */
private[lstore] object RootFiles:
  def read(storage: LogStorage, path: String, checksum: Long, what: String): Array[Byte] =
    val bytes = storage
      .read(path)
      .getOrElse(
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(
            s"${what} ${path} of the adopted root is missing. If the database was open for long, " +
              "open it again; otherwise run `wvlet catalog check`"
          )
      )
    checked(bytes, path, checksum, what)

  /**
    * `bytes`, which were read from `path`. Fails unless they have the checksum its pointer records
    */
  def checked(bytes: Array[Byte], path: String, checksum: Long, what: String): Array[Byte] =
    if PartitionSets.checksum(bytes) != checksum then
      throw StatusCode
        .CORRUPTED_LOG_RECORD
        .newException(s"${what} ${path} fails its checksum; run `wvlet catalog check`")
    bytes

end RootFiles
