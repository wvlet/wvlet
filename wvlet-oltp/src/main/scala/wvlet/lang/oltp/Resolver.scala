package wvlet.lang.oltp

import wvlet.uni.log.LogSupport

import scala.collection.mutable
import scala.util.control.NonFatal

/** The isolation level a transaction commits under */
enum Isolation:
  /** Snapshot isolation: rejects a transaction when a key it writes was written after its reads */
  case SI

  /**
    * Serializable snapshot isolation: rejects a transaction when a key it read was written after
    * its reads. Blind writes don't conflict, as in FoundationDB.
    */
  case SSI

/**
  * The commit-time conflict check of `formal/WvletFormal/Oltp/Commit.lean`: key-range resolvers,
  * one per range between `splits`. Each records the keys that committed transactions wrote, with
  * their versions, and checks the part of a request in its range: the read set under SSI, the write
  * set under SI. A request commits only if every resolver accepts it; only then do they record its
  * writes, so any split decides as one resolver would.
  *
  * With `window`, the resolvers keep writes of the last `window` versions and reject a read version
  * older than that. With `maxBytes`, they drop the oldest writes that don't fit in about that much
  * memory, and reject read versions before those (`extra_rejections`). They also reject read
  * versions before their first check, such as those before a restart, whose writes they never saw.
  */
class Resolver(splits: IndexedSeq[Bytes], window: Option[Long], maxBytes: Option[Long] = None)
    extends CommitCheck
    with LogSupport:
  require(splits == splits.sorted && splits.distinct == splits, s"splits must increase: ${splits}")

  private val ranges: IndexedSeq[KeyRange] =
    val bounds = Bytes.empty +: splits
    bounds.indices.map(i => KeyRange(bounds(i), splits.lift(i)))

  private val parts = ranges.map(KeyRangeResolver(_))

  // The resolvers know the writes after this version only: the one before the first check, which
  // is after a restart's replay, or the newest one dropped for lack of memory
  private var floor = -1L

  // The committed large transactions after `floor`, newest first, whose keys aren't in `parts`
  private var large = List.empty[(Long, FileRun)]

  private def conflictsInFiles(req: CommitRequest, rv: Long): Boolean =
    try
      conflictsWithLarge(req, rv) || req.files.exists(f => parts.exists(_.wroteAfter(rv)(f.hasKey)))
    catch
      case NonFatal(e) =>
        // Rejecting more is safe (`extra_rejections`), and an error here would stop the store
        warn(s"Rejected a commit that can't be compared with the files of a large one", e)
        true

  // Whether a large transaction after `rv` wrote what `req` read or, under SI, writes
  private def conflictsWithLarge(req: CommitRequest, rv: Long): Boolean = large
    .iterator
    .takeWhile(_._1 > rv)
    .exists { (_, run) =>
      val overlaps = req
        .files
        .exists { f =>
          // By the files' key ranges only, since comparing all keys would hold up other commits
          val theirs = run.asTxnFiles
          f.asTxnFiles.exists(a => theirs.exists(_.overlaps(a)))
        }
      overlaps || (
        req.iso match
          case Isolation.SSI =>
            req.pointReads.exists(run.hasKey) || req.rangeReads.exists(run.hasKeyIn)
          case Isolation.SI =>
            req.writes.exists(w => run.hasKey(w.key))
      )
    }

  override def forgetFiles(version: Long): Unit =
    val (keep, drop) = large.partition(_._1 > version)
    if drop.nonEmpty then
      floor = floor.max(drop.head._1)
      large = keep
      drop.foreach(_._2.release())

  /** The number of key-range resolvers */
  def size: Int = parts.size

  override def check(req: CommitRequest, version: Long): Option[String] =
    val n  = version - 1
    val rv = req.readVersion
    if floor < 0 then
      floor = n
    if rv > n then
      Some(s"Read version ${rv} is after the latest version ${n}")
    else if rv < floor then
      Some(s"Read version ${rv} is before version ${floor}, after which the resolvers keep writes")
    else if window.exists(w => n > rv + w) then
      Some(s"Read version ${rv} is older than the ${window.get} versions the resolvers keep")
    else
      val conflict =
        req.iso match
          case Isolation.SSI =>
            parts.exists(_.readConflict(req.pointReads, req.rangeReads, rv))
          case Isolation.SI =>
            parts.exists(_.writeConflict(req.writes, rv))
      // The files are compared with every write, also under SSI, as their reads were (`check_more`)
      if conflict || conflictsInFiles(req, rv) then
        val what =
          if req.iso == Isolation.SSI then
            "read"
          else
            "wrote"
        Some(s"A key the transaction ${what} was written after version ${rv}")
      else
        parts.foreach(_.record(req.writes, version, window, maxBytes.nonEmpty))
        maxBytes.foreach(dropOldest)
        req
          .files
          .foreach { f =>
            f.retain()
            large = (version, f) :: large
          }
        if large.size > Resolver.MaxLarge then
          forgetFiles(large(Resolver.MaxLarge)._1)
        None
    end if

  end check

  /** The memory that the kept writes take, about */
  def usedBytes: Long = parts.map(_.usedBytes).sum

  private def dropOldest(maxBytes: Long): Unit =
    while usedBytes > maxBytes do
      val v = parts.flatMap(_.oldestVersion).min
      parts.foreach(_.dropThrough(v))
      floor = floor.max(v)

end Resolver

object Resolver:
  // How many large transactions a resolver keeps, whose files stay on the disk meanwhile
  private val MaxLarge = 4

  /** Resolvers over even splits of the first key byte */
  def evenSplits(count: Int, window: Option[Long], maxBytes: Option[Long] = None): Resolver =
    require(count >= 1 && count <= 256, s"resolver count must be in 1 to 256: ${count}")
    val splits = (1 until count).map(i => Bytes(Array[Byte]((i * 256 / count).toByte)))
    Resolver(splits, window, maxBytes)

  // The map entry, the version, the key's object, and its place in the history
  private val entryOverhead = 128

  private[oltp] def bytesOf(keys: IndexedSeq[Bytes]): Long =
    keys.iterator.map(_.length + entryOverhead.toLong).sum

/** One resolver: the writes of committed transactions to the keys in `range` */
private class KeyRangeResolver(range: KeyRange):
  // The newest version that wrote each key
  private val lastWrite = java.util.TreeMap[Bytes, java.lang.Long]()
  // Versions in order with the keys they wrote, for dropping the oldest writes
  private val history = mutable.Queue.empty[(Long, IndexedSeq[Bytes])]

  private var bytes = 0L

  /** The memory that the history and its keys take, about */
  def usedBytes: Long = bytes

  /** The oldest version whose writes are kept */
  def oldestVersion: Option[Long] = history.headOption.map(_._1)

  /** Drops the writes of versions up to `version` */
  def dropThrough(version: Long): Unit =
    while history.nonEmpty && history.head._1 <= version do
      val (v, ks) = history.dequeue()
      bytes -= Resolver.bytesOf(ks)
      ks.foreach(k => lastWrite.remove(k, java.lang.Long.valueOf(v)))

  /** Whether a version after `rv` wrote a key that `matches` */
  def wroteAfter(rv: Long)(matches: Bytes => Boolean): Boolean =
    if history.nonEmpty then
      history.reverseIterator.takeWhile(_._1 > rv).exists(_._2.exists(matches))
    else
      lastWrite.entrySet().stream().anyMatch(e => e.getValue.longValue > rv && matches(e.getKey))

  private def writtenAfter(key: Bytes, rv: Long): Boolean =
    val v = lastWrite.get(key)
    v != null && v.longValue > rv

  def readConflict(points: Seq[Bytes], ranges: Seq[KeyRange], rv: Long): Boolean =
    points.exists(k => range.contains(k) && writtenAfter(k, rv)) ||
      ranges.exists { r =>
        val from =
          if r.from > range.from then
            r.from
          else
            range.from
        val until = (r.until.toList ++ range.until.toList).minOption
        if until.exists(_ <= from) then
          false
        else
          val sub =
            until match
              case Some(u) =>
                lastWrite.subMap(from, true, u, false)
              case None =>
                lastWrite.tailMap(from, true)
          sub.values().stream().anyMatch(v => v.longValue > rv)
      }

  def writeConflict(writes: Seq[Write], rv: Long): Boolean = writes.exists(w =>
    range.contains(w.key) && writtenAfter(w.key, rv)
  )

  /** `keepHistory` records which version wrote which keys, also without a window */
  def record(writes: Seq[Write], version: Long, window: Option[Long], keepHistory: Boolean): Unit =
    val keys = writes.map(_.key).filter(range.contains).toIndexedSeq
    if keys.nonEmpty then
      keys.foreach(k => lastWrite.put(k, java.lang.Long.valueOf(version)))
      if window.nonEmpty || keepHistory then
        history.enqueue(version -> keys)
        bytes += Resolver.bytesOf(keys)
    // A later check at version n accepts read versions of at least n - 1 - w, so writes at or
    // below version - w can no longer conflict
    window.foreach(w => dropThrough(version - w))

end KeyRangeResolver
