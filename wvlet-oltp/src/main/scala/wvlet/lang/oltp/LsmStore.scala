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
package wvlet.lang.oltp

import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.WriteOptions

import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicReference
import scala.collection.mutable

/**
  * The sources of one LSM state, newest first. Their version ranges do not overlap and decrease
  * from `active` to the last run, so a point read stops at the first source with an entry.
  *
  * @param flushedVersion
  *   the newest version the runs hold; the log only needs records after it
  */
case class LsmState(
    active: Memtable,
    frozen: Vector[Memtable],
    runs: Vector[SortedRun],
    flushedVersion: Long
):
  val sources: Vector[VersionedSource] = (active +: frozen) ++ runs

/**
  * An LSM of (key, version) entries: a memtable that the sequencer applies committed records to,
  * frozen memtables waiting for a flush, and immutable sorted runs. With `dir`, runs are files and
  * a manifest lists them; without it they stay in memory.
  *
  * One thread applies records; one other thread freezes, flushes, and compacts.
  */
class LsmStore private (dir: Option[IOPath], initial: LsmState) extends LogSupport:
  private val state = AtomicReference(initial)

  def current: LsmState = state.get()

  def flushedVersion: Long = current.flushedVersion

  /** Applies committed records, in version order, to the active memtable */
  def apply(records: Iterable[TxnRecord]): Unit =
    val m = current.active
    records.foreach { r =>
      r.writes.foreach(w => m.put(w.key, r.version, w.value))
    }

  /** The value of `key` at version `v` */
  def get(key: Bytes, v: Long): Option[Bytes] = LsmStore.getFrom(current.sources, key, v)

  /** The live entries in [from, until) at version `v`, in key order */
  def scan(from: Bytes, until: Option[Bytes], v: Long): Iterator[(Bytes, Bytes)] = LsmStore
    .scanFrom(current.sources, from, until, v)

  /**
    * Moves the active memtable to the frozen list and starts an empty one, when it holds at least
    * `minBytes`. Called by the applying thread between groups. Returns whether it froze.
    */
  def freezeIfAbove(minBytes: Long): Boolean =
    val a = current.active
    if a.sizeBytes < minBytes || a.isEmpty then
      false
    else
      update(s => s.copy(active = Memtable(), frozen = s.active +: s.frozen))
      true

  /**
    * Writes the oldest frozen memtable as a sorted run and publishes it. Returns the new flushed
    * version, or None when nothing is frozen.
    */
  def flushOldest(): Option[Long] = current
    .frozen
    .lastOption
    .map { m =>
      val run  = writeRun(SortedRun.fromSorted(m.entries, m.maxVersion))
      val next = update { s =>
        s.copy(frozen = s.frozen.dropRight(1), runs = run +: s.runs, flushedVersion = m.maxVersion)
      }
      writeManifest(next)
      next.flushedVersion
    }

  /**
    * Merges every run into one. Per key it keeps the versions above `minVersion` and the newest one
    * at or below it, which readers at `minVersion` or later may still see; a tombstone there is
    * dropped, since no older run remains under it.
    */
  def compact(minVersion: Long): Unit =
    val runs = current.runs
    if runs.size > 1 then
      val merged = LsmStore.compactEntries(LsmStore.mergeAll(runs.map(_.entries)), minVersion)
      val run    = writeRun(SortedRun.fromSorted(merged, runs.head.maxVersion))
      val next   = update { s =>
        // Runs flushed meanwhile stay in front of the compacted one
        s.copy(runs = s.runs.take(s.runs.size - runs.size) :+ run)
      }
      writeManifest(next)
      runs.flatMap(_.file).foreach(FileSystem.deleteIfExists)

  private def update(f: LsmState => LsmState): LsmState =
    var done: Option[LsmState] = None
    while done.isEmpty do
      val s    = state.get()
      val next = f(s)
      if state.compareAndSet(s, next) then
        done = Some(next)
    done.get

  private def writeRun(run: SortedRun): SortedRun =
    dir match
      case Some(d) =>
        SortedRun.write(run, d / s"run-${ULID.newULIDString}.sst")
      case None =>
        run

  private def writeManifest(s: LsmState): Unit = dir.foreach { d =>
    val text = (s.flushedVersion.toString +: s.runs.flatMap(_.file).map(_.fileName)).mkString(
      "",
      "\n",
      "\n"
    )
    val tmp = d / (LsmStore.manifestName + ".tmp")
    FileSystem.writeBytes(
      tmp,
      text.getBytes(StandardCharsets.UTF_8),
      WriteOptions.default.withSync(true)
    )
    FileSystem.atomicReplace(tmp, d / LsmStore.manifestName)
    FileSystem.syncDirectory(d)
  }

end LsmStore

object LsmStore:
  val manifestName = "MANIFEST"

  /** An LSM whose runs stay in memory */
  def inMemory(): LsmStore = LsmStore(None, LsmState(Memtable(), Vector.empty, Vector.empty, 0L))

  /**
    * The LSM in `dir`, with the runs its manifest lists. Run files the manifest does not list (left
    * by a crash during a flush or a compaction) are deleted.
    */
  def open(dir: IOPath): LsmStore =
    val fs = FileSystem
    fs.createDirectoryIfNotExists(dir)
    val manifest         = dir / manifestName
    val (flushed, names) =
      if fs.exists(manifest) then
        val lines = fs.readString(manifest).split("\n").map(_.trim).filter(_.nonEmpty)
        (lines.head.toLong, lines.tail.toIndexedSeq)
      else
        (0L, IndexedSeq.empty)
    val listed = names.toSet
    fs.list(dir)
      .foreach { p =>
        val name = p.fileName
        if (name.endsWith(".sst") || name.endsWith(".tmp")) && !listed.contains(name) then
          fs.deleteIfExists(p)
      }
    val runs = names.map(n => SortedRun.read(dir / n)).toVector
    LsmStore(Some(dir), LsmState(Memtable(), Vector.empty, runs, flushed))

  /**
    * The value of `key` at version `v` in `sources`, newest first: the first source with an entry
    */
  def getFrom(sources: Seq[VersionedSource], key: Bytes, v: Long): Option[Bytes] =
    val it                       = sources.iterator
    var found: Option[Versioned] = None
    while found.isEmpty && it.hasNext do
      found = it.next().get(key, v)
    found.flatMap(_.value)

  /** The live entries in [from, until) at version `v` in `sources`, newest first, in key order */
  def scanFrom(
      sources: Seq[VersionedSource],
      from: Bytes,
      until: Option[Bytes],
      v: Long
  ): Iterator[(Bytes, Bytes)] =
    if until.exists(_ <= from) then
      Iterator.empty
    else
      mergeNewest(sources.map(_.scan(from, until, v))).collect {
        case Versioned(k, _, Some(value)) =>
          k -> value
      }

  /**
    * Merges per-key iterators from sources ordered newest first: for a key several sources have,
    * the newest source's entry wins
    */
  def mergeNewest(sources: Seq[Iterator[Versioned]]): Iterator[Versioned] =
    val heads = sources.map(_.buffered).toIndexedSeq
    // (key, source index): the smallest key first, then the newest source
    val queue = mutable
      .PriorityQueue
      .empty[(Bytes, Int)](using
        Ordering.Tuple2(using summon[Ordering[Bytes]], Ordering.Int).reverse
      )
    heads
      .zipWithIndex
      .foreach { case (h, i) =>
        if h.hasNext then
          queue.enqueue(h.head.key -> i)
      }
    new Iterator[Versioned]:
      override def hasNext: Boolean  = queue.nonEmpty
      override def next(): Versioned =
        val (key, i) = queue.dequeue()
        val e        = heads(i).next()
        if heads(i).hasNext then
          queue.enqueue(heads(i).head.key -> i)
        // Skip the same key in older sources
        while queue.nonEmpty && queue.head._1 == key do
          val (_, j) = queue.dequeue()
          heads(j).next()
          if heads(j).hasNext then
            queue.enqueue(heads(j).head.key -> j)
        e

  /** Merges iterators of whole entries into (key, newest version first) order */
  def mergeAll(sources: Seq[Iterator[Versioned]]): Iterator[Versioned] =
    val heads = sources.map(_.buffered).toIndexedSeq
    val queue = mutable
      .PriorityQueue
      .empty[(VersionedKey, Int)](using
        Ordering.Tuple2(using VersionedKey.ordering, Ordering.Int).reverse
      )
    heads
      .zipWithIndex
      .foreach { case (h, i) =>
        if h.hasNext then
          queue.enqueue(VersionedKey(h.head.key, h.head.version) -> i)
      }
    new Iterator[Versioned]:
      override def hasNext: Boolean  = queue.nonEmpty
      override def next(): Versioned =
        val (_, i) = queue.dequeue()
        val e      = heads(i).next()
        if heads(i).hasNext then
          queue.enqueue(VersionedKey(heads(i).head.key, heads(i).head.version) -> i)
        e

  /** The entries a full compaction keeps, from (key, newest version first) order */
  def compactEntries(it: Iterator[Versioned], minVersion: Long): Iterator[Versioned] =
    var lastKey: Bytes = null
    var keptOld        = false
    it.filter { e =>
      if lastKey == null || e.key != lastKey then
        lastKey = e.key
        keptOld = false
      if e.version > minVersion then
        true
      else if keptOld then
        false
      else
        keptOld = true
        e.value.isDefined
    }

end LsmStore
