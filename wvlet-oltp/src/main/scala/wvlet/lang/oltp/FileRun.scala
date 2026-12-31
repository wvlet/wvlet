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
import wvlet.uni.io.FileHandle
import wvlet.uni.io.FileSystem
import wvlet.uni.io.FileSystemBase
import wvlet.uni.io.IOOperationException
import wvlet.uni.io.IOPath
import wvlet.uni.io.OpenMode
import wvlet.uni.io.OpenOptions
import wvlet.uni.util.ULID

import java.nio.channels.ClosedChannelException
import java.util.concurrent.atomic.AtomicInteger
import wvlet.uni.log.LogSupport

import scala.util.control.NonFatal

/**
  * One local file of a run, in the layout of [[BlockRun]]. It stays open until [[close]], so its
  * bytes stay readable after the file is deleted.
  *
  * @param shared
  *   where a file that isn't in the folder yet is read, until [[copyToFolder]] ends
  */
class RunFile private (
    val path: IOPath,
    cache: BlockCache,
    fs: FileSystemBase,
    shared: Option[SharedRun]
) extends PagedRun(path.fileName, cache):
  // Null while only the shared storage has the file
  private var handle: FileHandle =
    if shared.isEmpty then
      fs.openFile(path, OpenOptions.readOnly)
    else
      null

  private var closed = false

  override protected val fileSize: Long = shared.fold(handle.size)(_.size)

  /** The file's size in bytes */
  def bytes: Long = fileSize

  def lastKey: Bytes = root.lastKey

  /** The first key; the file has at least one entry */
  val firstKey: Bytes =
    try
      root.leaves.key(0)
    catch
      case e: Throwable =>
        close()
        throw e

  def size: Long       = root.entries
  def maxVersion: Long = root.maxVersion

  private def current: FileHandle = synchronized {
    if closed then
      throw StatusCode.UNEXPECTED_STATE.newException(s"Sorted run ${name} is closed")
    handle
  }

  /** Whether the folder has the file */
  def isInFolder: Boolean = synchronized(handle != null)

  /**
    * Copies the file from the shared storage into the folder, if it isn't there yet, and reads it
    * from there afterwards. Gives up when `isStopped` or once the file is closed
    */
  def copyToFolder(isStopped: => Boolean): Unit =
    def stopped = isStopped || synchronized(closed)
    shared
      .filter(_ => !isInFolder)
      .foreach { s =>
        val tmp  = path.parent.get / s"${name}.tmp"
        val h    = fs.openFile(tmp, OpenOptions.default.withMode(OpenMode.Truncate))
        var done = 0L
        try
          while done < s.size && !stopped do
            val part = s.read(done, (s.size - done).min(RunFile.copiedBytes).toInt)
            h.append(part)
            done += part.length
          h.datasync()
        finally
          h.close()
        synchronized {
          if done == s.size && !closed then
            fs.atomicReplace(tmp, path)
            fs.syncDirectory(path.parent.get)
            handle = fs.openFile(path, OpenOptions.readOnly)
          else
            fs.deleteIfExists(tmp)
        }
      }

  end copyToFolder

  // An interrupt during a read closes the JVM's file channel for every reader, so the reader that
  // finds it closed opens the file again
  private def reopen(failed: FileHandle): Unit = synchronized {
    if !closed && (handle eq failed) then
      val next = fs.openFile(path, OpenOptions.readOnly)
      try failed.close()
      finally handle = next
  }

  override protected def fetch(offset: Long, length: Int): Array[Byte] =
    if current == null then
      try
        shared.get.read(offset, length)
      catch
        // Once the folder has the file, the store may merge it and delete the object
        case NonFatal(_) if isInFolder =>
          fetchFromFolder(offset, length)
    else
      fetchFromFolder(offset, length)

  private def fetchFromFolder(offset: Long, length: Int): Array[Byte] =
    val a           = new Array[Byte](length)
    var interrupted = false
    var done        = false
    try
      while !done do
        val h = current
        try
          h.readFully(offset, a, 0, length)
          done = true
        catch
          case e: IOOperationException if e.getCause.isInstanceOf[ClosedChannelException] =>
            // Cleared, since a read on an interrupted thread closes the channel again
            interrupted |= Thread.interrupted()
            reopen(h)
      a
    finally
      if interrupted then
        Thread.currentThread().interrupt()

  /** The whole file, for publishing it */
  def readAll(): Array[Byte] = fetch(0, Math.toIntExact(fileSize))

  def close(): Unit = synchronized {
    if !closed then
      closed = true
      if handle != null then
        handle.close()
  }

  /** Deletes the file. Reads through this open file go on until [[close]] */
  def delete(): Unit = fs.deleteIfExists(path)

end RunFile

/** The object of a run that a checkpoint names */
class SharedRun(val ref: RunRef, checkpoints: CheckpointStore):
  def size: Long = ref.size

  /** The `length` bytes at `offset` */
  def read(offset: Long, length: Int): Array[Byte] =
    val b = checkpoints.store.getRange(checkpoints.runUri(ref.name), offset, length)
    if b.length != length then
      throw StatusCode
        .CORRUPTED_DATA_FILE
        .newException(s"Sorted run ${ref.name} has ${b.length} of the ${length} bytes at ${offset}")
    b

object RunFile:
  val suffix = ".run"

  /** The suffix of the files that a transaction writes, whose entries have no version yet */
  val txnSuffix = ".txn"

  /** The bytes of one request that copies a file from the shared storage */
  private val copiedBytes: Long = 8L << 20

  /** The size at which a run continues in another file, so publishing one holds only so much */
  val defaultMaxBytes: Long = 128L << 20

  /** Opens the file at `path`, reading its root */
  def open(path: IOPath, cache: BlockCache, fs: FileSystemBase = FileSystem): RunFile = RunFile(
    path,
    cache,
    fs,
    None
  )

  /** The file at `path` that only the shared storage has so far */
  def openShared(path: IOPath, run: SharedRun, cache: BlockCache, fs: FileSystemBase): RunFile =
    RunFile(path, cache, fs, Some(run))

  /**
    * Writes `entries`, in (key, newest version first) order, to new files of about `maxBytes` in
    * `dir`, and syncs them. Each is written under a temporary name first, so a file with a run's
    * name is complete. All versions of a key are in one file. Leaves no file when it fails.
    */
  def write(
      entries: Iterator[Versioned],
      maxVersion: Long,
      dir: IOPath,
      cache: BlockCache,
      maxBytes: Long = defaultMaxBytes,
      fs: FileSystemBase = FileSystem,
      suffix: String = suffix,
      sync: Boolean = true
  ): Vector[RunFile] =
    val in     = entries.buffered
    var out    = Vector.empty[RunFile]
    var unused = Option.empty[IOPath]
    try
      while in.hasNext do
        val name = s"run-${ULID.newULIDString}${suffix}"
        val tmp  = dir / s"${name}.tmp"
        unused = Some(tmp)
        val h = fs.openFile(tmp, OpenOptions.default.withMode(OpenMode.Truncate))
        try
          val buffer = Appender(h)
          val w      = BlockRun.Writer(buffer.append, maxVersion)
          while in.hasNext && (w.size < maxBytes || in.head.key == w.lastKey) do
            w.add(in.next())
          w.finish()
          buffer.flush()
          if sync then
            h.datasync()
        finally
          h.close()
        // Run names are unique, so an existing one means a bug, not a retry
        if !fs.moveIfAbsent(tmp, dir / name) then
          throw StatusCode.UNEXPECTED_STATE.newException(s"Sorted run ${dir / name} already exists")
        unused = Some(dir / name)
        out :+= RunFile(dir / name, cache, fs, None)
        unused = None
      if sync then
        fs.syncDirectory(dir)
      out
    catch
      case e: Throwable =>
        // No manifest names these files, and a retry writes new ones
        out.foreach(_.close())
        (unused ++ out.map(_.path)).foreach { p =>
          try
            fs.deleteIfExists(p)
          catch
            case NonFatal(x) =>
              e.addSuppressed(x)
        }
        throw e
    end try

  end write

  /** Collects small appends into larger ones */
  private class Appender(h: FileHandle):
    private val buf = java.io.ByteArrayOutputStream(1 << 20)

    def append(b: Array[Byte]): Unit =
      buf.write(b, 0, b.length)
      if buf.size() >= (1 << 20) then
        flush()

    def flush(): Unit =
      if buf.size() > 0 then
        h.append(buf.toByteArray)
        buf.reset()

end RunFile

/**
  * A run in local files that hold consecutive key ranges. Each LSM state that lists the run holds
  * it ([[retain]], [[release]]). When the last one lets go, the files are closed, and deleted if
  * the run was [[retire]]d.
  *
  * The files of a large transaction were written before it had a version. [[commitAt]] gives the
  * version to all entries.
  */
final class FileRun(override val files: Vector[RunFile], newestVersion: Long)
    extends Run
    with Frozen
    with LogSupport:
  private val holders = AtomicInteger(0)
  @volatile
  private var retired = false

  // The version of all entries, for the files of a transaction
  @volatile
  private var committedAt = Option.empty[Long]

  override def maxVersion: Long = committedAt.getOrElse(newestVersion)

  /** The version of the large transaction that wrote the files, if one did */
  def txnVersion: Option[Long] = committedAt

  private[oltp] def commitAt(version: Long): Unit = committedAt = Some(version)

  /** Whether the run has an entry of `key`, also a delete */
  def hasKey(key: Bytes): Boolean = get(key, Long.MaxValue).nonEmpty

  def hasKeyIn(range: KeyRange): Boolean =
    range.until.forall(_ > range.from) && scan(range.from, range.until, Long.MaxValue).hasNext

  // The names of the files' objects on shared storage, once a commit uploaded them
  @volatile
  private var sharedNames = Vector.empty[String]

  private[oltp] def uploadedAs(names: Vector[String]): Unit = sharedNames = names

  /** The files as a log record names them */
  def asTxnFiles: Vector[TxnFile] =
    val shared = sharedNames
    files
      .zipWithIndex
      .map((f, i) => TxnFile(shared.applyOrElse(i, _ => f.name), f.firstKey, f.lastKey))

  private def versioned(it: Iterator[Versioned]): Iterator[Versioned] =
    committedAt.fold(it)(v => it.map(_.copy(version = v)))

  override val size: Long  = files.map(_.size).sum
  override val bytes: Long = files.map(_.bytes).sum

  /** The last file whose first key is at or before `key`, or -1 */
  private def fileOf(key: Bytes): Int =
    var lo = 0
    var hi = files.size
    while lo < hi do
      val mid = (lo + hi) >>> 1
      if files(mid).firstKey <= key then
        lo = mid + 1
      else
        hi = mid
    lo - 1

  override def get(key: Bytes, v: Long): Option[Versioned] =
    val i = fileOf(key)
    if i < 0 || files(i).lastKey < key || committedAt.exists(_ > v) then
      None
    else
      val e = files(i).get(key, v)
      committedAt.fold(e)(c => e.map(_.copy(version = c)))

  override def scan(from: Bytes, until: Option[Bytes], v: Long): Iterator[Versioned] =
    if committedAt.exists(_ > v) then
      Iterator.empty
    else
      versioned(
        files
          .iterator
          .drop(fileOf(from).max(0))
          .takeWhile(f => until.forall(f.firstKey < _))
          .flatMap(_.scan(from, until, v))
      )

  override def readsToScan(from: Bytes, until: Option[Bytes]): Boolean =
    // A merge that leaves no entry makes a run without files
    files.nonEmpty && {
      val f = files(fileOf(from).max(0))
      from <= files.last.lastKey && until.forall(f.firstKey < _) && f.readsToScan(from, until)
    }

  override def entries: Iterator[Versioned] = versioned(files.iterator.flatMap(_.entries))

  private[oltp] def retain(): Unit = holders.incrementAndGet()

  private[oltp] def release(): Unit =
    if holders.decrementAndGet() == 0 then
      files.foreach(_.close())
      if retired then
        files.foreach { f =>
          try
            f.delete()
          catch
            case NonFatal(e) =>
              // The next open deletes it, since the manifest doesn't name it
              warn(s"Could not delete ${f.path}: ${e.getMessage}")
        }

  /** Marks the files for deletion: another run, already in the manifest, replaces this one */
  private[oltp] def retire(): Unit = retired = true

  override def toString: String =
    s"FileRun(${files.size} files, ${size} entries, maxVersion ${maxVersion})"

end FileRun
