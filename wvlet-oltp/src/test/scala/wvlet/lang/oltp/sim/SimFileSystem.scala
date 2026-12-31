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
package wvlet.lang.oltp.sim

import wvlet.uni.io.CopyOptions
import wvlet.uni.io.FileAlreadyExistsException
import wvlet.uni.io.FileErrorCode
import wvlet.uni.io.FileHandle
import wvlet.uni.io.FileInfo
import wvlet.uni.io.FileLock
import wvlet.uni.io.FileSystemBase
import wvlet.uni.io.FileType
import wvlet.uni.io.IOOperationException
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions
import wvlet.uni.io.NoSuchFileException
import wvlet.uni.io.OpenMode
import wvlet.uni.io.OpenOptions
import wvlet.uni.io.WriteMode
import wvlet.uni.io.WriteOptions

import java.io.InputStream
import java.io.OutputStream
import scala.collection.immutable.TreeMap
import scala.concurrent.Future
import scala.util.Random

/** Thrown by a [[SimFileSystem]] when the simulated process dies in the middle of a call */
class SimCrash(msg: String) extends RuntimeException(msg)

/**
  * An in-memory file system that loses what a power loss would. A file's bytes become durable when
  * written with `sync`, and a directory's entries (names of files and folders, creates, renames,
  * deletes) when the directory is synced. [[crash]] keeps the durable state, plus, at random, some
  * of what was not synced: a torn prefix of unsynced appends, any subset of the pages that unsynced
  * writes inside the file changed, and unsynced entry changes, each on its own. A rename never
  * leaves a file under both names, but one to a new name may lose the file, which is harsher than a
  * disk whose renames are atomic; one over a synced name leaves the old file or the new one.
  *
  * While [[armed]], each change may crash the caller with [[SimCrash]]: before it, after it, or in
  * the middle of a write, which then lands as unsynced bytes. Only the calls the OLTP log tier uses
  * are implemented.
  *
  * Threads may share it, as a store's log, flush, and compaction do: each call runs under one lock.
  *
  * @param crashRate
  *   the chance that a change crashes the caller, while armed
  * @param keepUnsynced
  *   the chance that one unsynced change survives a crash
  */
class SimFileSystem(rng: Random, crashRate: Double, keepUnsynced: Double) extends FileSystemBase:
  import SimFileSystem.*

  private var root = Dir()

  /** Whether changes may crash the caller */
  var armed: Boolean = false

  /** The number of crashes injected in calls */
  var injectedCrashes: Int = 0

  /** The number of changes since the start */
  var changes: Int = 0

  /** The change that crashes the caller for certain, counted from 1 */
  var crashAtChange: Option[Int] = None

  /** Whether writes through file handles fail with an I/O error */
  var failWrites: Boolean = false

  /**
    * Whether syncs of file handles fail with an I/O error, leaving the data readable but unsynced
    */
  var failSyncs: Boolean = false

  /**
    * Whether a failed sync marks the pages it didn't write as written, as Linux does: they still
    * read back, but later syncs skip them until they are written again
    */
  var forgetFailedSyncs: Boolean = false

  /** The number of file handles opened and not yet closed */
  def openHandles: Int = synchronized(handles)
  private var handles  = 0

  private def segs(p: IOPath): Seq[String] = p.normalize.segments

  private def lookup(p: IOPath): Option[Entry] = synchronized {
    segs(p).foldLeft(Option[Entry](root)) {
      case (Some(d: Dir), name) =>
        d.entries.get(name)
      case _ =>
        None
    }
  }

  private def dirOf(p: IOPath): Dir =
    lookup(p) match
      case Some(d: Dir) =>
        d
      case _ =>
        throw NoSuchFileException(s"No directory ${p}")

  private def parentOf(p: IOPath): Dir = dirOf(p.parent.getOrElse(IOPath.parse("/")))

  private def fileOf(p: IOPath): File =
    lookup(p) match
      case Some(f: File) =>
        f
      case Some(_: Dir) =>
        throw IOOperationException(s"${p} is a directory", FileErrorCode.IsDirectory)
      case None =>
        throw NoSuchFileException(s"No file ${p}")

  // Set by an injected crash: the clean-up code of a dead process changes nothing
  private var dead = false

  private def crashPoint(what: String): Option[CrashAt] =
    if dead then
      throw SimCrash(s"${what} after the crash")
    changes += 1
    if crashAtChange.contains(changes) || armed && rng.nextDouble() < crashRate then
      injectedCrashes += 1
      dead = true
      Some(CrashAt.fromOrdinal(rng.nextInt(CrashAt.values.length)))
    else
      None

  /** Runs `change`, crashing before or after it when the dice say so */
  private def mutate[A](what: String)(change: => A): A =
    crashPoint(what) match
      case Some(CrashAt.Before) =>
        throw SimCrash(s"crash before ${what}")
      case Some(_) =>
        change
        throw SimCrash(s"crash after ${what}")
      case None =>
        change

  /**
    * Leaves what a power loss would: the durable state, with each unsynced change kept at random.
    * The caller reopens its files afterwards.
    */
  def crash(): Unit = synchronized {
    val copies              = scala.collection.mutable.HashMap.empty[File, File]
    def file(f: File): File = copies.getOrElseUpdate(
      f,
      File(survivingBytes(f), Array.emptyByteArray)
    )
    def dir(d: Dir): Dir =
      val names = (d.entries.keySet ++ d.synced.keySet).toSeq.sorted
      val out   = Dir()
      val picks = names.flatMap { n =>
        val now  = d.entries.get(n)
        val dura = d.synced.get(n)
        val keep = now != dura && rng.nextDouble() < keepUnsynced
        (
          if keep then
            now
          else
            dura
        ).map(e => (n, e, keep || now.contains(e)))
      }
      // A rename is atomic: a file kept under its new name loses its old one
      val current =
        picks
          .collect { case (_, f: File, true) =>
            f
          }
          .toSet
      picks.foreach {
        case (n, f: File, isCurrent) =>
          if isCurrent || !current.contains(f) then
            out.entries = out.entries.updated(n, file(f))
        case (n, sub: Dir, _) =>
          out.entries = out.entries.updated(n, dir(sub))
      }
      out.synced = out.entries
      out
    end dir
    root = dir(root)
    dead = false
    // What survived is now durable
    copies.values.foreach(f => f.synced = f.data)
  }

  end crash

  /** Lets a new process go on after an injected crash that the OS survived, with all its changes */
  def restart(): Unit = synchronized {
    dead = false
  }

  private def survivingBytes(f: File): Array[Byte] =
    if java.util.Arrays.equals(f.data, f.synced) || rng.nextDouble() >= keepUnsynced then
      f.synced
    else if f.data.length > f.synced.length && f.data.startsWith(f.synced) then
      // An append: a torn prefix of the new bytes lands
      f.data.take(f.synced.length + 1 + rng.nextInt(f.data.length - f.synced.length))
    else if f.synced.startsWith(f.data) then
      // A truncate lands whole
      f.data
    else
      // Writes inside the file: the size lands or not, and each changed page on its own, in any order
      val size =
        if f.data.length > f.synced.length then
          f.synced.length + rng.nextInt(f.data.length - f.synced.length + 1)
        else
          f.data.length
      val out = java.util.Arrays.copyOf(f.synced, size)
      (0 until size by pageSize).foreach { start =>
        val end = (start + pageSize).min(size)
        if rng.nextBoolean() then
          System.arraycopy(f.data, start, out, start, end - start)
      }
      out

  override def currentDirectory: IOPath = IOPath.parse("/")
  override def homeDirectory: IOPath    = IOPath.parse("/")
  override def tempDirectory: IOPath    = IOPath.parse("/tmp")

  override def exists(path: IOPath): Boolean      = lookup(path).nonEmpty
  override def isFile(path: IOPath): Boolean      = lookup(path).exists(_.isInstanceOf[File])
  override def isDirectory(path: IOPath): Boolean = lookup(path).exists(_.isInstanceOf[Dir])

  override def info(path: IOPath): FileInfo = synchronized {
    lookup(path) match
      case Some(f: File) =>
        FileInfo(path, FileType.File, f.data.length, None)
      case Some(_: Dir) =>
        FileInfo(path, FileType.Directory, 0, None)
      case None =>
        FileInfo.notFound(path)
  }

  override def readBytes(path: IOPath): Array[Byte] = synchronized(fileOf(path).data.clone())
  override def readString(path: IOPath): String     = String(readBytes(path), "UTF-8")
  override def readLines(path: IOPath): Seq[String] = readString(path).linesIterator.toSeq

  override def writeBytes(path: IOPath, content: Array[Byte], mode: WriteMode): Unit = writeBytes(
    path,
    content,
    WriteOptions(mode)
  )

  override def writeString(path: IOPath, content: String, mode: WriteMode): Unit = writeBytes(
    path,
    content.getBytes("UTF-8"),
    WriteOptions(mode)
  )

  override def writeBytes(path: IOPath, content: Array[Byte], options: WriteOptions): Unit =
    synchronized {
      val parent = parentOf(path)
      val name   = path.fileName
      val f      =
        parent.entries.get(name) match
          case Some(f: File) =>
            if options.mode == WriteMode.CreateNew then
              throw FileAlreadyExistsException(s"${path} exists")
            f
          case Some(_: Dir) =>
            throw FileAlreadyExistsException(s"${path} is a directory")
          case None =>
            null
      crashPoint(s"write ${path}") match
        case Some(CrashAt.Before) =>
          throw SimCrash(s"crash before writing ${path}")
        case crash =>
          val target =
            if f == null then
              val nf = File(Array.emptyByteArray, Array.emptyByteArray)
              parent.entries = parent.entries.updated(name, nf)
              nf
            else
              f
          val next =
            if options.mode == WriteMode.Append then
              target.data ++ content
            else
              content.clone()
          crash match
            case Some(CrashAt.Middle) =>
              // Part of the write reached the device, unsynced
              target.data = next.take(
                next.length - content.length + rng.nextInt(content.length + 1)
              )
              throw SimCrash(s"crash while writing ${path}")
            case _ =>
              target.data = next
              target.forgotten = Set.empty
              if options.sync then
                target.synced = next
              if crash.nonEmpty then
                throw SimCrash(s"crash after writing ${path}")
      end match
    }

  end writeBytes

  override def openFile(path: IOPath, options: OpenOptions): FileHandle = synchronized {
    val parent = parentOf(path)
    val name   = path.fileName
    val f      =
      parent.entries.get(name) match
        case Some(f: File) =>
          options.mode match
            case OpenMode.CreateNew =>
              throw FileAlreadyExistsException(s"${path} exists")
            case OpenMode.Truncate =>
              mutate(s"truncate ${path}")(f.data = Array.emptyByteArray)
            case _ =>
          f
        case Some(_: Dir) =>
          throw FileAlreadyExistsException(s"${path} is a directory")
        case None =>
          if options.mode == OpenMode.Read then
            throw NoSuchFileException(s"No file ${path}")
          mutate(s"create ${path}") {
            val nf = File(Array.emptyByteArray, Array.emptyByteArray)
            parent.entries = parent.entries.updated(name, nf)
            nf
          }
    handles += 1
    SimFileHandle(path, f, options.mode != OpenMode.Read)
  }

  /**
    * A handle on one [[File]]: writes are unsynced until [[sync]] or [[datasync]]. After a
    * [[crash]] it still points at the lost file, as a dead process's descriptor would.
    */
  private class SimFileHandle(val path: IOPath, f: File, writable: Boolean) extends FileHandle:
    private var closed = false

    private def locked[A](body: => A): A = SimFileSystem.this.synchronized(body)

    private def check(write: Boolean): Unit =
      if closed then
        throw wvlet.uni.io.IOOperationException(s"${path}: the file handle is closed")
      if write && !writable then
        throw wvlet.uni.io.IOOperationException(s"${path}: the file handle is open read-only")

    override def size: Long = locked {
      check(false)
      f.data.length
    }

    override def append(data: Array[Byte], offset: Int, length: Int): Long = locked {
      val position = size
      write(position, data, offset, length)
      position
    }

    override def write(position: Long, data: Array[Byte], offset: Int, length: Int): Unit = locked {
      check(true)
      if failWrites then
        throw wvlet.uni.io.IOOperationException(s"${path}: injected write failure")
      val end  = position.toInt + length
      val next = java.util.Arrays.copyOf(f.data, f.data.length.max(end))
      System.arraycopy(data, offset, next, position.toInt, length)
      crashPoint(s"write ${path}") match
        case Some(CrashAt.Before) =>
          throw SimCrash(s"crash before writing ${path}")
        case Some(CrashAt.Middle) =>
          // Part of the write reached the device, unsynced
          val k       = rng.nextInt(length + 1)
          val partial = java.util.Arrays.copyOf(f.data, f.data.length.max(position.toInt + k))
          System.arraycopy(data, offset, partial, position.toInt, k)
          f.data = partial
          throw SimCrash(s"crash while writing ${path}")
        case Some(CrashAt.After) =>
          f.data = next
          throw SimCrash(s"crash after writing ${path}")
        case None =>
          f.data = next
          f.forgotten --= pagesOf(position.toInt, end)
    }

    override def read(position: Long, buffer: Array[Byte], offset: Int, length: Int): Int = locked {
      check(false)
      if position >= f.data.length then
        -1
      else
        val n = (f.data.length - position.toInt).min(length)
        System.arraycopy(f.data, position.toInt, buffer, offset, n)
        n
    }

    override def truncate(size: Long): Unit = locked {
      check(true)
      if size < f.data.length then
        mutate(s"truncate ${path}")(f.data = f.data.take(size.toInt))
    }

    override def preallocate(size: Long): Unit = locked {
      check(true)
      if size > f.data.length then
        mutate(s"preallocate ${path}") {
          f.forgotten --= pagesOf(f.data.length, size.toInt)
          f.data = java.util.Arrays.copyOf(f.data, size.toInt)
        }
    }

    override def sync(): Unit = datasync()

    override def datasync(): Unit = locked {
      check(false)
      if failSyncs then
        if forgetFailedSyncs then
          f.forgotten ++= f.unsyncedPages
        throw wvlet.uni.io.IOOperationException(s"${path}: injected sync failure")
      if writable then
        mutate(s"sync ${path}")(f.synced = f.syncable)
    }

    override def close(): Unit = locked {
      if !closed then
        closed = true
        handles -= 1
    }

  end SimFileHandle

  override def list(path: IOPath, options: ListOptions): Seq[IOPath] = synchronized {
    lookup(path) match
      case Some(d: Dir) =>
        d.entries.keys.toSeq.map(path / _)
      case _ =>
        Seq.empty
  }

  override def listInfo(path: IOPath): Seq[FileInfo] = list(path, ListOptions()).map(info)

  override def createDirectory(path: IOPath): Unit = synchronized {
    var d = root
    segs(path).foreach { n =>
      d.entries.get(n) match
        case Some(sub: Dir) =>
          d = sub
        case Some(_: File) =>
          throw FileAlreadyExistsException(s"${path} has a file on its way")
        case None =>
          mutate(s"mkdir ${path}") {
            val sub = Dir()
            d.entries = d.entries.updated(n, sub)
            d = sub
          }
    }
  }

  override def delete(path: IOPath): Boolean = synchronized {
    lookup(path) match
      case Some(d: Dir) if d.entries.nonEmpty =>
        throw wvlet.uni.io.IOOperationException(s"${path} is not empty")
      case Some(_) =>
        mutate(s"delete ${path}") {
          val p = parentOf(path)
          p.entries = p.entries.removed(path.fileName)
        }
        true
      case None =>
        false
  }

  override def deleteRecursively(path: IOPath): Boolean = synchronized {
    if exists(path) then
      mutate(s"delete ${path}") {
        val p = parentOf(path)
        p.entries = p.entries.removed(path.fileName)
      }
      true
    else
      false
  }

  override def atomicReplace(source: IOPath, target: IOPath): Unit = synchronized {
    val f  = fileOf(source)
    val sp = parentOf(source)
    val tp = parentOf(target)
    mutate(s"rename ${source}") {
      sp.entries = sp.entries.removed(source.fileName)
      tp.entries = tp.entries.updated(target.fileName, f)
    }
  }

  override def moveIfAbsent(source: IOPath, target: IOPath): Boolean = synchronized {
    if exists(target) then
      false
    else
      atomicReplace(source, target)
      true
  }

  override def move(source: IOPath, target: IOPath, overwrite: Boolean): Unit = synchronized {
    if !overwrite && exists(target) then
      throw FileAlreadyExistsException(s"${target} exists")
    atomicReplace(source, target)
  }

  override def syncDirectory(path: IOPath): Unit = synchronized {
    val d = dirOf(path)
    mutate(s"sync ${path}") {
      d.synced = d.entries
    }
  }

  private def unsupported(what: String): Nothing =
    throw UnsupportedOperationException(s"SimFileSystem does not support ${what}")

  override def tryLock(path: IOPath): Option[FileLock] = unsupported("file locks")

  override def readChunks(path: IOPath, chunkSize: Int): Iterator[Array[Byte]] = Iterator(
    readBytes(path)
  )

  override def readStream(path: IOPath): InputStream = java.io.ByteArrayInputStream(readBytes(path))
  override def writeStream(path: IOPath, mode: WriteMode): OutputStream = unsupported("streams")
  override def writeStream(path: IOPath, options: WriteOptions): OutputStream = unsupported(
    "streams"
  )

  override def copy(source: IOPath, target: IOPath, options: CopyOptions): Unit = writeBytes(
    target,
    readBytes(source),
    WriteMode.Create
  )

  override def createTempFile(prefix: String, suffix: String, directory: Option[IOPath]): IOPath =
    unsupported("temp files")

  override def createTempDirectory(prefix: String, directory: Option[IOPath]): IOPath = unsupported(
    "temp folders"
  )

  override def readStringAsync(path: IOPath): Future[String] = Future.successful(readString(path))
  override def readBytesAsync(path: IOPath): Future[Array[Byte]] = Future.successful(
    readBytes(path)
  )

  override def writeStringAsync(path: IOPath, content: String, mode: WriteMode): Future[Unit] =
    Future.successful(writeString(path, content, mode))

  override def writeBytesAsync(path: IOPath, content: Array[Byte], mode: WriteMode): Future[Unit] =
    Future.successful(writeBytes(path, content, mode))

  override def listAsync(path: IOPath, options: ListOptions): Future[Seq[IOPath]] = Future
    .successful(list(path, options))

  override def infoAsync(path: IOPath): Future[FileInfo]         = Future.successful(info(path))
  override def existsAsync(path: IOPath): Future[Boolean]        = Future.successful(exists(path))
  override def createSymlink(link: IOPath, target: IOPath): Unit = unsupported("symlinks")
  override def readSymlink(link: IOPath): IOPath                 = unsupported("symlinks")
  // private[uni] in FileSystemBase, so they can't be marked as overrides here
  def realPath(path: IOPath): IOPath            = unsupported("real paths")
  def isSameFile(a: IOPath, b: IOPath): Boolean = unsupported("real paths")

end SimFileSystem

object SimFileSystem:
  // Small, so a crash can keep part of one record and lose the rest
  private val pageSize = 16

  private enum CrashAt:
    case Before,
      Middle,
      After

  /** The pages that hold the bytes from `from` until `until` */
  private def pagesOf(from: Int, until: Int): Range =
    from / pageSize until (until + pageSize - 1) / pageSize

  private sealed trait Entry

  /** A file's current bytes and the bytes a crash keeps */
  private final class File(var data: Array[Byte], var synced: Array[Byte]) extends Entry:
    /** Pages that a failed sync lost, and that no later sync writes */
    var forgotten: Set[Int] = Set.empty

    private def page(bytes: Array[Byte], i: Int): Array[Byte] = bytes.slice(
      i * pageSize,
      (i + 1) * pageSize
    )

    def unsyncedPages: Seq[Int] = pagesOf(0, data.length).filterNot(i =>
      java.util.Arrays.equals(page(data, i), page(synced, i))
    )

    /** What the disk holds after a sync that succeeds */
    def syncable: Array[Byte] =
      if forgotten.isEmpty then
        data
      else
        val pages = pagesOf(0, data.length)
        // The file's size is lost with its last pages
        val size = pages
          .filterNot(forgotten.contains)
          .lastOption
          .fold(0)(i => ((i + 1) * pageSize).min(data.length))
          .max(synced.length.min(data.length))
        val out = java.util.Arrays.copyOf(data, size)
        pages
          .filter(i => forgotten.contains(i) && i * pageSize < size)
          .foreach { i =>
            val old = java.util.Arrays.copyOf(page(synced, i), pageSize)
            System.arraycopy(old, 0, out, i * pageSize, pageSize.min(size - i * pageSize))
          }
        out

  end File

  /** A folder's current entries and the entries a crash keeps */
  private final class Dir extends Entry:
    var entries: TreeMap[String, Entry] = TreeMap.empty
    var synced: TreeMap[String, Entry]  = TreeMap.empty

end SimFileSystem
