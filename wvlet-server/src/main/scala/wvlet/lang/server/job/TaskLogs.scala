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
package wvlet.lang.server.job

import wvlet.lang.api.v1.job.TaskLogPage
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.OpenOptions
import wvlet.uni.io.PermSet
import wvlet.uni.log.LogSupport

import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentHashMap
import scala.util.Using
import scala.util.control.NonFatal

/**
  * How much of the output of tasks to keep.
  *
  * @param perTask
  *   bytes of one task's log
  * @param total
  *   bytes of all logs. Past it, the logs of the tasks that ended first are deleted
  */
case class TaskLogLimits(perTask: Long = 64L << 20, total: Long = 10L << 30)

object TaskLogLimits:
  /** What a runner needs to keep both ends of a long output */
  val MinPerTask: Long = 1L << 20

/**
  * The output of tasks, a UTF-8 file per job in `dir`.
  *
  * Offsets are in bytes. A reader that continues from `nextOffset` never gets part of a character
  *
  * @param archive
  *   gets everything before the file does, and gives a server on another host what it has
  */
class TaskLogs(
    dir: String,
    val limits: TaskLogLimits = TaskLogLimits(),
    archive: Option[TaskLogArchive] = None
) extends LogSupport:
  private val root = IOPath.parse(dir)

  // Guards the files, and wakes up readers that wait for more
  private val lock = Object()

  // Taken before `lock`, so that readers of other logs don't wait for the archive
  private val jobLocks = Array.fill(64)(Object())

  // The jobs whose files have all that the archive has
  private val fetched = ConcurrentHashMap.newKeySet[String]()

  private def withJob[A](jobId: String)(body: => A): A =
    if archive.isEmpty then
      lock.synchronized(body)
    else
      jobLocks(Math.floorMod(jobId.hashCode, jobLocks.length)).synchronized(body)

  private def fetch(jobId: String): Unit = archive
    .filterNot(_ => fetched.contains(jobId))
    .foreach { a =>
      withJob(jobId) {
        if !fetched.contains(jobId) then
          val size  = fileSizeOf(jobId)
          val parts = a.readFrom(jobId, size)
          lock.synchronized {
            // Unless a sweep deleted the file meanwhile
            if fileSizeOf(jobId) == size then
              parts.foreach(write(jobId, _))
              fetched.add(jobId)
          }
      }
    }

  private def write(jobId: String, bytes: Array[Byte]): Unit =
    createFolder()
    FileSystem.appendBytes(fileOf(jobId), bytes)
    lock.notifyAll()

  private def fileOf(jobId: String): IOPath =
    require(jobId.matches("[A-Za-z0-9_-]+"), s"Invalid job id: ${jobId}")
    root / s"${jobId}.log"

  // Output may show what its readers need a grant for
  private def createFolder(): Unit =
    if !FileSystem.isDirectory(root) then
      FileSystem.createDirectoryIfNotExists(root)
      try
        FileSystem.setPermissions(root, PermSet("rwx------"))
      catch
        case NonFatal(e) =>
          warn(s"Could not make ${root} private: ${e.getMessage}")

  /** The bytes of a job's log, 0 without one */
  def sizeOf(jobId: String): Long =
    fetch(jobId)
    fileSizeOf(jobId)

  private def fileSizeOf(jobId: String): Long =
    val f = fileOf(jobId)
    if FileSystem.exists(f) then
      FileSystem.info(f).size
    else
      0L

  /**
    * Adds `text`, which begins at `offset` of the output, and returns where the log ends then. What
    * the log has already isn't added again, so that a runner may resend a request whose answer was
    * lost. Nothing is added after a gap, or past the limit
    */
  def append(jobId: String, offset: Long, text: String): Long =
    withJob(jobId) {
      if offset > sizeOf(jobId) then
        // The server before this one may have added more since
        fetched.remove(jobId)
      val size  = sizeOf(jobId)
      val bytes = text.getBytes(StandardCharsets.UTF_8)
      val known = size - offset
      if offset < 0 || known < 0 || known >= bytes.length || offset + bytes.length > limits.perTask
      then
        size
      else
        val added = bytes.drop(known.toInt)
        if archive.forall(_.add(jobId, size, added)) then
          lock.synchronized {
            // Unless a sweep deleted the file meanwhile
            if fileSizeOf(jobId) == size then
              write(jobId, added)
            else
              fetched.remove(jobId)
          }
          offset + bytes.length
        else
          // An earlier try arrived although it failed. The sender goes on after it
          fetched.remove(jobId)
          sizeOf(jobId)
    }

  /**
    * Up to `maxBytes` of a log.
    *
    * @param offset
    *   where to begin; None for the end of the log
    */
  def read(jobId: String, offset: Option[Long], maxBytes: Int): TaskLogPage =
    fetch(jobId)
    lock.synchronized(readFile(jobId, offset, maxBytes))

  private def readFile(jobId: String, offset: Option[Long], maxBytes: Int): TaskLogPage =
    val size = fileSizeOf(jobId)
    val from = offset.getOrElse(size - maxBytes).max(0L).min(size)
    if size == 0 then
      TaskLogPage()
    else
      val bytes =
        Using.resource(FileSystem.openFile(fileOf(jobId), OpenOptions.readOnly)) { f =>
          val buf = Array.ofDim[Byte]((size - from).min(maxBytes.toLong).toInt)
          f.readFully(from, buf, 0, buf.length)
          buf
        }
      def isInside(b: Byte) = (b & 0xc0) == 0x80
      // Only whole characters are appended, so a cut one is due to `maxBytes`
      val skip = bytes.takeWhile(isInside).length.min(3)
      val end  =
        if from + bytes.length >= size then
          bytes.length
        else
          bytes.lastIndexWhere(!isInside(_)).max(skip)
      TaskLogPage(
        String(bytes, skip, end - skip, StandardCharsets.UTF_8),
        from + skip,
        from + end,
        size
      )

  /** All of a log, which must fit in memory */
  def readAll(jobId: String): String = read(jobId, Some(0L), limits.perTask.toInt).text

  /** Waits until a log has more than `offset` bytes, `isDone`, or `millis` passed */
  def await(jobId: String, offset: Long, millis: Long)(isDone: => Boolean): Unit =
    fetch(jobId)
    val until = System.nanoTime() + millis * 1000000L
    lock.synchronized {
      while fileSizeOf(jobId) <= offset && !isDone && System.nanoTime() < until do
        lock.wait(((until - System.nanoTime()) / 1000000L).max(1L).min(1000L))
    }

  /** Tells waiting readers that a task ended */
  def wakeUp(): Unit = lock.synchronized(lock.notifyAll())

  /**
    * Deletes the logs of jobs that are gone, then the oldest ones past the limit. `isActive` is
    * None for a job that is gone
    */
  def sweep(isActive: String => Option[Boolean]): Unit =
    if FileSystem.isDirectory(root) then
      val logs = FileSystem
        .listInfo(root)
        .filter(_.fileName.endsWith(".log"))
        .map(f => f -> isActive(f.fileName.stripSuffix(".log")))
      // No reader has a file open while this holds the lock
      lock.synchronized {
        logs.collect { case (f, None) =>
          FileSystem.deleteIfExists(f.path)
        }
        val kept = logs.collect { case (f, Some(active)) =>
          (f, active)
        }
        var total = kept.map(_._1.size).sum
        kept
          .filterNot(_._2)
          .map(_._1)
          .sortBy(_.lastModified.map(_.toEpochMilli).getOrElse(0L))
          .foreach { f =>
            if total > limits.total then
              FileSystem.deleteIfExists(f.path)
              total -= f.size
          }
      }
    fetched.removeIf(id => !FileSystem.exists(fileOf(id)))

  /** [[sweep]] of the archive, which lists all of it */
  def sweepArchive(isActive: String => Option[Boolean]): Unit = archive.foreach(
    _.sweep(isActive, limits.total)
  )

end TaskLogs
