package wvlet.lang.oltp

import scala.collection.mutable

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
  * older than that. They also reject read versions before their first check, such as those before a
  * restart, whose writes they never saw.
  */
class Resolver(splits: IndexedSeq[Bytes], window: Option[Long]) extends CommitCheck:
  require(splits == splits.sorted && splits.distinct == splits, s"splits must increase: ${splits}")

  private val ranges: IndexedSeq[KeyRange] =
    val bounds = Bytes.empty +: splits
    bounds.indices.map(i => KeyRange(bounds(i), splits.lift(i)))

  private val parts = ranges.map(KeyRangeResolver(_))

  // The resolvers know the writes after this version only: the one before the first check, which
  // is after a restart's replay
  private var floor = -1L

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
      Some(s"Read version ${rv} is before version ${floor}, where the resolvers started")
    else if window.exists(w => n > rv + w) then
      Some(s"Read version ${rv} is older than the ${window.get} versions the resolvers keep")
    else
      val conflict =
        req.iso match
          case Isolation.SSI =>
            parts.exists(_.readConflict(req.pointReads, req.rangeReads, rv))
          case Isolation.SI =>
            parts.exists(_.writeConflict(req.writes, rv))
      if conflict then
        val what =
          if req.iso == Isolation.SSI then
            "read"
          else
            "wrote"
        Some(s"A key the transaction ${what} was written after version ${rv}")
      else
        parts.foreach(_.record(req.writes, version, window))
        None

end Resolver

object Resolver:
  /** Resolvers over even splits of the first key byte */
  def evenSplits(count: Int, window: Option[Long]): Resolver =
    require(count >= 1 && count <= 256, s"resolver count must be in 1 to 256: ${count}")
    val splits = (1 until count).map(i => Bytes(Array[Byte]((i * 256 / count).toByte)))
    Resolver(splits, window)

/** One resolver: the writes of committed transactions to the keys in `range` */
private class KeyRangeResolver(range: KeyRange):
  // The newest version that wrote each key
  private val lastWrite = java.util.TreeMap[Bytes, java.lang.Long]()
  // Versions in order with the keys they wrote, for dropping writes outside the window
  private val history = mutable.Queue.empty[(Long, IndexedSeq[Bytes])]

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

  def record(writes: Seq[Write], version: Long, window: Option[Long]): Unit =
    val keys = writes.map(_.key).filter(range.contains).toIndexedSeq
    if keys.nonEmpty then
      keys.foreach(k => lastWrite.put(k, java.lang.Long.valueOf(version)))
      if window.nonEmpty then
        history.enqueue(version -> keys)
    window.foreach { w =>
      // A later check at version n accepts read versions of at least n - 1 - w, so writes at or
      // below version - w can no longer conflict
      while history.nonEmpty && history.head._1 <= version - w do
        val (v, ks) = history.dequeue()
        ks.foreach(k => lastWrite.remove(k, java.lang.Long.valueOf(v)))
    }

end KeyRangeResolver
