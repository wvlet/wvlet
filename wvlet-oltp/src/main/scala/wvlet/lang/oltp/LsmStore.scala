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

import wvlet.lang.api.StatusCode
import wvlet.uni.log.LogSupport

import wvlet.uni.io.FileSystem
import wvlet.uni.io.FileSystemBase
import wvlet.uni.io.IOPath
import wvlet.uni.io.NoSuchFileException
import wvlet.uni.io.WriteOptions

import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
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
    frozen: Vector[Frozen],
    runs: Vector[Run],
    flushedVersion: Long
):
  val sources: Vector[VersionedSource] = (active +: frozen) ++ runs

/** The entries of a scan, which keeps the runs it reads until it is drained or closed */
class SnapshotScan(entries: Iterator[(Bytes, Bytes)], onClose: () => Unit = () => ())
    extends Iterator[(Bytes, Bytes)]
    with AutoCloseable:
  private var closed = false

  override def hasNext: Boolean =
    !closed && {
      val more = entries.hasNext
      if !more then
        close()
      more
    }

  override def next(): (Bytes, Bytes) =
    if closed then
      Iterator.empty.next()
    entries.next()

  override def close(): Unit =
    if !closed then
      closed = true
      onClose()

end SnapshotScan

/**
  * An LSM of (key, version) entries: a memtable that the sequencer applies committed records to,
  * frozen memtables waiting for a flush, and immutable sorted runs. With `dir`, runs are files that
  * reads page through `cache`, and a manifest lists them; without it they stay in memory.
  *
  * One thread applies records and freezes, one flushes, and one compacts. Any thread reads. A read
  * holds the state it started on, so a run that a compaction replaced is deleted only after the
  * last read of it.
  *
  * @param startsFromCheckpoint
  *   whether opening the folder replaced its runs with those of the shared checkpoint
  */
class LsmStore private (
    dir: Option[IOPath],
    initial: LsmState,
    val cache: BlockCache,
    maxFileBytes: Long,
    fs: FileSystemBase,
    marksRequired: Boolean,
    val startsFromCheckpoint: Boolean = false,
    checkpoints: Option[CheckpointStore] = None
) extends AutoCloseable
    with LogSupport:
  import LsmStore.*

  private val state        = AtomicReference(Held(initial))
  private val closed       = AtomicBoolean(false)
  private val manifestLock = Object()
  // Runs that merges replaced, until a manifest without them is on disk. Under manifestLock
  private var replaced = Vector.empty[Run]
  // Whether the manifest refuses builds that don't know history marks. Under manifestLock
  private var requiresMarks = marksRequired
  @volatile
  private var stopping = false

  def current: LsmState = state.get().state

  def flushedVersion: Long = current.flushedVersion

  // The flushed version of the last manifest on disk; behind flushedVersion after a failed save
  @volatile
  private var saved = initial.flushedVersion

  /** The version up to which the runs survive a restart, so that the log may drop its records */
  def savedVersion: Long = saved

  /**
    * Applies committed records, in version order, to the active memtable. The files of a large one
    * are frozen as they are, over the memtable before them. `filesOf` gives the files of a version;
    * without it they are opened by their names
    */
  def apply(records: Iterable[TxnRecord], filesOf: Long => Option[FileRun] = _ => None): Unit =
    records.foreach { r =>
      if r.isLarge then
        val run = filesOf(r.version).getOrElse(openTxnRun(r))
        // The store's own hold, until retire() or close()
        run.retain()
        update { s =>
          val frozen =
            if s.active.isEmpty then
              s.frozen
            else
              s.active +: s.frozen
          s.copy(active = Memtable(), frozen = run +: frozen)
        }
      else
        val m = current.active
        r.writes.foreach(w => m.put(w.key, r.version, w.value))
    }

  private def openTxnRun(r: TxnRecord): FileRun =
    val d = dir.getOrElse(
      throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"Version ${r.version} needs a folder")
    )
    val files = r
      .files
      .map { f =>
        def missing(path: IOPath, e: Throwable = null) = corrupted(
          path,
          s"the log names this file at version ${r.version}, but it is missing",
          e
        )
        checkpoints match
          case None =>
            val path = d / f.name
            try
              RunFile.open(path, cache, fs)
            catch
              case e: NoSuchFileException =>
                throw missing(path, e)
          case Some(cs) =>
            // The machine that committed it has the file under its own name
            Seq(f.name, ClaimedCheckpoints.fileNameOf(f.name)).map(d / _).find(fs.exists) match
              case Some(path) =>
                RunFile.open(path, cache, fs)
              case None =>
                val path = d / f.name
                RunFile.openShared(path, cs.txnFile(f).getOrElse(throw missing(path)), cache, fs)
      }
    val run = FileRun(files.toVector, r.version)
    run.commitAt(r.version)
    run

  end openTxnRun

  /** Whether transactions can write files into the folder */
  private[oltp] def hasFolder: Boolean = dir.nonEmpty

  /**
    * Writes `entries` of a transaction, in key order, to files that no one lists yet. The caller
    * holds the run, and retires it if the transaction doesn't commit. Files that aren't synced must
    * not be committed
    */
  private[oltp] def writeTxnRun(entries: Iterator[Versioned], sync: Boolean = true): FileRun =
    val run = FileRun(
      RunFile.write(
        entries,
        0,
        dir.get,
        cache,
        maxFileBytes,
        fs,
        suffix = RunFile.txnSuffix,
        sync = sync
      ),
      0
    )
    run.retain()
    run

  /**
    * Deletes the files of transactions that didn't commit before the last process ended. Called
    * after the replay, which finds the files that the log names, and before new transactions
    */
  private[oltp] def deleteUnusedTxnFiles(): Unit = dir.foreach { d =>
    val used = filesOf(current).map(_.name).toSet
    fs.list(d)
      .filter(p => p.fileName.endsWith(RunFile.txnSuffix) && !used.contains(p.fileName))
      .foreach(fs.deleteIfExists(_))
  }

  private def acquire(): Held =
    var h = state.get()
    while !h.acquire() do
      val next = state.get()
      // Only close() lets go of a state without replacing it
      if (next eq h) && closed.get() then
        throw StatusCode.UNEXPECTED_STATE.newException("The store is closed")
      h = next
    h

  /** The value of `key` at version `v` */
  def get(key: Bytes, v: Long): Option[Bytes] =
    val h = acquire()
    try getFrom(h.state.sources, key, v)
    finally h.release()

  /** The live entries in [from, until) at version `v`, in key order */
  def scan(from: Bytes, until: Option[Bytes], v: Long): SnapshotScan =
    val h = acquire()
    try
      SnapshotScan(scanFrom(h.state.sources, from, until, v), () => h.release())
    catch
      case e: Throwable =>
        h.release()
        throw e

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
      val run =
        m match
          case r: FileRun =>
            r
          case _ =>
            newRun(m.entries, m.maxVersion)
      updateRuns() { s =>
        s.copy(frozen = s.frozen.dropRight(1), runs = run +: s.runs, flushedVersion = m.maxVersion)
      }
      m.maxVersion
    }

  /** Adds `entries`, all newer than the runs' versions, as the newest run, without a memtable */
  private[oltp] def addRun(entries: Iterator[Versioned], maxVersion: Long): Unit =
    val run = newRun(entries, maxVersion)
    updateRuns()(s => s.copy(runs = run +: s.runs, flushedVersion = maxVersion))

  /** Merges every run into one. See [[merge]] */
  def compact(minVersion: Long): Unit =
    val n = current.runs.size
    if n > 1 then
      merge(0 until n, minVersion)

  /** Whether `policy` calls for a merge */
  def needsMerge(policy: CompactionPolicy): Boolean = pick(current.runs, policy).isDefined

  /** Merges the runs `policy` picks, if any. See [[merge]] */
  def mergeNext(policy: CompactionPolicy, minVersion: Long): Unit =
    // One snapshot for both, since a flush may add a run in between
    val runs = current.runs
    pick(runs, policy).foreach(mergeOf(runs, _, minVersion))

  private def pick(runs: Vector[Run], policy: CompactionPolicy): Option[Range] = policy.pick(
    runs.map(r => CompactionPolicy.RunSize(r.bytes, r.size))
  )

  /**
    * Merges the neighbouring runs at `range` (newest first) into one, streaming from and to files.
    * Per key it keeps the versions above `minVersion` and the newest one at or below it, which
    * readers at `minVersion` or later may still see. A delete there is dropped only when the range
    * ends with the oldest run: an older value under another run would come back
    * (`Compaction.lean`). Called by one thread.
    */
  private[oltp] def merge(range: Range, minVersion: Long): Unit = mergeOf(
    current.runs,
    range,
    minVersion
  )

  private def mergeOf(all: Vector[Run], range: Range, minVersion: Long): Unit =
    val runs   = all.slice(range.start, range.end)
    val older  = all.size - range.end
    val merged = compactEntries(mergeAll(runs.map(_.entries)), minVersion, oldest = older == 0)
      .map { e =>
        if stopping then
          throw CompactionStopped()
        e
      }
    try
      val run = newRun(merged, runs.head.maxVersion)
      updateRuns(replacing = runs) { s =>
        // Runs flushed meanwhile are in front, so count from the oldest
        val until = s.runs.size - older
        s.copy(runs = s.runs.patch(until - runs.size, Vector(run), runs.size))
      }
    catch
      case _: CompactionStopped =>
        debug("Stopped a compaction, since the store is closing")

  /**
    * Makes a running compaction give up, and later ones too. A store that closes must not write to
    * its folder afterwards, since another one may open it, and a compaction can take long.
    */
  def stopCompaction(): Unit = stopping = true

  // Called once the manifest that doesn't name these runs is on disk. The store's own hold kept
  // their files until now; a read in flight may keep them longer
  private def retire(runs: Vector[Run]): Unit = runs.foreach {
    case r: FileRun =>
      r.retire()
      r.release()
    case _ =>
      ()
  }

  /** Whether the folder has every run file */
  private[oltp] def isInFolder: Boolean = filesOf(current).forall(_.isInFolder)

  // Those of a large transaction that isn't flushed yet, too
  private def filesOf(s: LsmState): Vector[RunFile] = (s.frozen ++ s.runs)
    .collect { case r: FileRun =>
      r.files
    }
    .flatten

  /**
    * Copies the run files that only the shared storage has into the folder, until `isStopped`.
    * Returns whether the folder has every file
    */
  private[oltp] def copyShared(isStopped: => Boolean): Boolean = holding { s =>
    val files = filesOf(s)
    files.foreach(_.copyToFolder(isStopped))
    files.forall(_.isInFolder)
  }

  /** Runs `body` with the current state, whose files stay until it returns */
  private[oltp] def holding[A](body: LsmState => A): A =
    val h = acquire()
    try body(h.state)
    finally h.release()

  // The flush and the compaction change the runs, and the manifest on disk must be the last change's.
  // When the save fails, the manifest may still name the runs in `replacing`, so they stay until the
  // next save
  private def updateRuns(replacing: Vector[Run] = Vector.empty)(f: LsmState => LsmState): Unit =
    val unlisted = manifestLock.synchronized {
      val next = update(f)
      replaced ++= replacing
      saveManifest(next)
      saved = next.flushedVersion
      val rs = replaced
      replaced = Vector.empty
      rs
    }
    retire(unlisted)

  private def update(f: LsmState => LsmState): LsmState =
    var done: Option[LsmState] = None
    while done.isEmpty do
      val h    = state.get()
      val next = Held(f(h.state))
      if state.compareAndSet(h, next) then
        h.release()
        done = Some(next.state)
      else
        next.release()
    done.get

  private def newRun(entries: Iterator[Versioned], maxVersion: Long): Run =
    dir match
      case Some(d) =>
        val run = FileRun(
          RunFile.write(entries, maxVersion, d, cache, maxFileBytes, fs),
          maxVersion
        )
        // The store's own hold, until retire() or close()
        run.retain()
        run
      case None =>
        SortedRun.fromSorted(entries, maxVersion)

  private def saveManifest(s: LsmState): Unit = dir.foreach { d =>
    writeManifest(fs, d, Manifest(s.flushedVersion, s.runs.map(namesOf), requiresMarks))
  }

  /**
    * Makes builds that don't know [[HistoryMarks]] fail to open the folder from now on, since they
    * would commit without a mark
    */
  private[oltp] def requireMarks(): Unit = manifestLock.synchronized {
    if !requiresMarks then
      requiresMarks = true
      try
        saveManifest(current)
      catch
        case e: Throwable =>
          requiresMarks = false
          throw e
  }

  /** Closes the run files once the reads in flight end. Reads after it fail */
  override def close(): Unit =
    if closed.compareAndSet(false, true) then
      val h = state.get()
      h.release()
      val old = manifestLock.synchronized(replaced)
      (h.state.frozen ++ h.state.runs ++ old).foreach {
        case r: FileRun =>
          r.release()
        case _ =>
          ()
      }

end LsmStore

object LsmStore:
  val manifestName = "MANIFEST"

  // The first line of a manifest. Older builds wrote the flushed version there, so they fail to
  // read this one instead of deleting files they don't know
  private val manifestHeader = "wvlet-oltp-runs 2"

  // The first line for a store with history marks, which builds that don't know them can't read
  private val markedHeader = "wvlet-oltp-runs 3"

  private class CompactionStopped extends RuntimeException

  /**
    * The flushed version, the file names of each run, newest run first, and whether the store may
    * have history marks
    */
  private case class Manifest(
      flushedVersion: Long,
      runs: Vector[Vector[String]],
      marked: Boolean = false
  )

  /** A state and the number of its users: the store while it is current, and reads */
  private class Held(val state: LsmState):
    private val fileRuns = (state.frozen ++ state.runs).collect { case r: FileRun =>
      r
    }

    private val users = AtomicInteger(1)
    fileRuns.foreach(_.retain())

    /** Adds a user, unless the last one already left */
    def acquire(): Boolean =
      // A state without files needs no count
      fileRuns.isEmpty || {
        var n = users.get()
        while n > 0 && !users.compareAndSet(n, n + 1) do
          n = users.get()
        n > 0
      }

    def release(): Unit =
      if fileRuns.nonEmpty && users.decrementAndGet() == 0 then
        fileRuns.foreach(_.release())

  end Held

  // The names of a run's files. Those of a large transaction don't have its version inside
  private def namesOf(r: Run): Vector[String] =
    val version =
      r match
        case f: FileRun =>
          f.txnVersion.fold("")(v => s"${versionMark}${v}")
        case _ =>
          ""
    r.files.map(f => s"${f.path.fileName}${version}")

  private val versionMark = '@'

  private def fileNameOf(listed: String): String = listed.takeWhile(_ != versionMark)

  /** An LSM whose runs stay in memory */
  def inMemory(): LsmStore = LsmStore(
    None,
    LsmState(Memtable(), Vector.empty, Vector.empty, 0L),
    BlockCache(0),
    RunFile.defaultMaxBytes,
    FileSystem,
    marksRequired = false
  )

  private def corrupted(path: IOPath, reason: String, cause: Throwable = null) = StatusCode
    .CORRUPTED_DATA_FILE
    .newException(s"${path}: ${reason}", cause)

  /** Opens a run file that the manifest lists */
  private def openListed[A](path: IOPath)(open: => A): A =
    try
      open
    catch
      case e: NoSuchFileException =>
        throw corrupted(path, "the manifest lists this run, but the file is missing", e)

  /**
    * The LSM in `dir`, with the runs its manifest lists. Run files the manifest does not list (left
    * by a crash during a flush or a compaction) are deleted. Runs of older builds are converted to
    * [[BlockRun]]'s layout first, one at a time; after a crash the next open converts the rest.
    *
    * @param cache
    *   the buffer that reads page the runs through
    * @param maxFileBytes
    *   the size at which a run continues in another file
    * @param shared
    *   the shared storage. The folder starts from the newest checkpoint there when it is empty,
    *   older, or lacks a file that the checkpoint doesn't have either. Files that only the shared
    *   storage has are read from there until [[copyShared]] copied them
    * @throws wvlet.lang.api.WvletLangException
    *   CORRUPTED_DATA_FILE when this build can't read the files. An I/O error is thrown as it is,
    *   since the files may be fine
    */
  def open(
      dir: IOPath,
      cache: BlockCache = BlockCache(),
      maxFileBytes: Long = RunFile.defaultMaxBytes,
      fs: FileSystemBase = FileSystem,
      shared: Option[CheckpointStore] = None
  ): LsmStore =
    // The log drops what the runs hold, so the folder's name must survive a power loss too
    SegmentCommitLog.createDirectoryDurably(fs, dir)
    // So must the manifest's: a process that died before syncing it leaves one that only the OS
    // has, while the deletes below and a truncation of the log rely on it
    fs.syncDirectory(dir)
    val inFolder = fs.list(dir).map(_.fileName).toSet
    // Before the first checkpoint, the log has everything
    val newest = shared.map(s => s -> s.latest.getOrElse(Checkpoint(0, 0, IndexedSeq.empty)))
    val onlyThere: Map[String, SharedRun] =
      newest.fold(Map.empty) { (store, c) =>
        c.runs
          .map(r => fileOf(r, inFolder) -> SharedRun(r, store))
          .filterNot((n, _) => inFolder.contains(n))
          .toMap
      }
    var manifest       = readManifest(fs, dir)
    var fromCheckpoint = false
    newest.foreach { (_, c) =>
      val isWhole = manifest
        .runs
        .flatten
        .map(fileNameOf)
        .forall(n => inFolder.contains(n) || onlyThere.contains(n))
      if manifest.flushedVersion < c.version || !isWhole then
        // Before the files it doesn't list are deleted
        manifest = manifestOf(c, inFolder)
        writeManifest(fs, dir, manifest)
        fromCheckpoint = true
    }
    val listed = manifest.runs.flatten.map(fileNameOf).toSet
    fs.list(dir)
      .foreach { p =>
        val name  = p.fileName
        val isRun = Seq(RunFile.suffix, OldRunFile.suffix, ".tmp").exists(name.endsWith)
        if isRun && !listed.contains(name) then
          fs.deleteIfExists(p)
      }
    manifest
      .runs
      .zipWithIndex
      .foreach { (names, i) =>
        if names.exists(_.endsWith(OldRunFile.suffix)) then
          val old   = dir / names.head
          val files =
            openListed(old) {
              OldRunFile.read(old, fs) { (maxVersion, entries) =>
                RunFile.write(entries, maxVersion, dir, cache, maxFileBytes, fs)
              }
            }
          files.foreach(_.close())
          manifest = manifest.copy(runs = manifest.runs.updated(i, files.map(_.path.fileName)))
          writeManifest(fs, dir, manifest)
          fs.deleteIfExists(old)
      }
    val opened = scala.collection.mutable.ArrayBuffer.empty[RunFile]
    try
      val runs = manifest
        .runs
        .map { names =>
          val files = names
            .map(fileNameOf)
            .map { n =>
              val f =
                openListed(dir / n) {
                  onlyThere.get(n) match
                    case Some(run) =>
                      RunFile.openShared(dir / n, run, cache, fs)
                    case None =>
                      RunFile.open(dir / n, cache, fs)
                }
              opened += f
              f
            }
          val run = FileRun(files, files.map(_.maxVersion).maxOption.getOrElse(0L))
          names
            .headOption
            .map(_.drop(fileNameOf(names.head).length + 1))
            .filter(_.nonEmpty)
            .foreach { v =>
              run.commitAt(
                v.toLongOption.getOrElse(throw corrupted(dir / manifestName, s"bad version: ${v}"))
              )
            }
          run.retain()
          run
        }
      LsmStore(
        Some(dir),
        LsmState(Memtable(), Vector.empty, runs, manifest.flushedVersion),
        cache,
        maxFileBytes,
        fs,
        manifest.marked,
        fromCheckpoint,
        shared
      )
    catch
      case e: Throwable =>
        opened.foreach(_.close())
        throw e
    end try

  end open

  /** The name in a folder of the file of `r`, which the store that published it may have already */
  private def fileOf(r: RunRef, inFolder: Set[String]): String =
    val local = ClaimedCheckpoints.fileNameOf(r.name)
    if inFolder.contains(local) then
      local
    else
      r.name

  /** The runs of `c`: neighbours with the same newest version are the files of one run */
  private def manifestOf(c: Checkpoint, inFolder: Set[String]): Manifest =
    val runs =
      c.runs
        .foldLeft(Vector.empty[Vector[RunRef]]) { (rs, r) =>
          if rs.lastOption.exists(_.head.maxVersion == r.maxVersion) then
            rs.init :+ (rs.last :+ r)
          else
            rs :+ Vector(r)
        }
    def listed(r: RunRef): String =
      if r.isTxn then
        s"${fileOf(r, inFolder)}${versionMark}${r.maxVersion}"
      else
        fileOf(r, inFolder)
    Manifest(c.version, runs.map(_.map(listed)), marked = true)

  private def readManifest(fs: FileSystemBase, dir: IOPath): Manifest =
    val path = dir / manifestName
    // Not by `exists`, which is also false when the disk fails: every run would be deleted
    val bytes =
      try
        Some(fs.readBytes(path))
      catch
        case _: NoSuchFileException =>
          None
    bytes.fold(Manifest(0L, Vector.empty)) { b =>
      // Bytes that aren't UTF-8 don't fail here, as readString would with an I/O error
      val lines   = String(b, StandardCharsets.UTF_8).split("\n").map(_.trim).toVector
      val head    = lines.headOption.getOrElse("")
      val current = head == manifestHeader || head == markedHeader
      // An older build's manifest starts with the flushed version, then has one file per run
      val (version, runs) =
        if current then
          (lines.lift(1), lines.drop(2).map(_.split(" ").filter(_.nonEmpty).toVector))
        else
          (Some(head), lines.drop(1).filter(_.nonEmpty).map(Vector(_)))
      version.flatMap(_.toLongOption) match
        case Some(v) =>
          Manifest(v, runs.filter(_.nonEmpty), head == markedHeader)
        case None =>
          throw corrupted(path, "this build can't read the list of runs")
    }

  private def writeManifest(fs: FileSystemBase, dir: IOPath, m: Manifest): Unit =
    // A run without entries has no file
    val runs = m.runs.filter(_.nonEmpty).map(_.mkString(" "))
    val head =
      if m.marked then
        markedHeader
      else
        manifestHeader
    val text = (head +: m.flushedVersion.toString +: runs).mkString("", "\n", "\n")
    val tmp  = dir / (manifestName + ".tmp")
    fs.writeBytes(tmp, text.getBytes(StandardCharsets.UTF_8), WriteOptions.default.withSync(true))
    fs.atomicReplace(tmp, dir / manifestName)
    fs.syncDirectory(dir)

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
      mergeNewest(ScanOpener.open(sources, from, until, v)).collect {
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

  /**
    * The entries a merge keeps, from (key, newest version first) order. `oldest` tells whether it
    * includes the oldest run, so that no older value lies under a delete.
    */
  def compactEntries(
      it: Iterator[Versioned],
      minVersion: Long,
      oldest: Boolean = true
  ): Iterator[Versioned] =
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
        !oldest || e.value.isDefined
    }

end LsmStore
