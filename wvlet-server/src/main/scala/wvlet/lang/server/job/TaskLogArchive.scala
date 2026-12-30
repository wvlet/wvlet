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

import wvlet.lang.engine.catalog.lstore.LogCatalog
import wvlet.lang.lstore.LogStorage

import java.util.concurrent.TimeUnit
import scala.util.chaining.*
import scala.util.control.NonFatal

/** The archive didn't answer. Unlike a full disk of the server, this is worth another try */
class TaskLogArchiveException(cause: Throwable)
    extends java.io.IOException(
      s"Can't reach the archive of task output: ${cause.getMessage}",
      cause
    )

/**
  * Copies of the output of tasks on an object store, for a server on another host. What is added to
  * an output is an object of its own, `<job id>/<offset>`, so no server replaces what another one
  * wrote
  *
  * @param isOwned
  *   whether no other server took over. The jobs of that one are unknown here
  */
class TaskLogArchive(
    storage: LogStorage,
    isOwned: () => Boolean = () => true,
    clock: () => Long = () => System.currentTimeMillis()
):
  import TaskLogArchive.*

  private def pathOf(jobId: String, offset: Long): String = f"${jobId}/${offset}%020d"

  private def offsetOf(path: String): Long = path.drop(path.lastIndexOf('/') + 1).toLong

  private def reaching[A](body: => A): A =
    try
      body
    catch
      case NonFatal(e) =>
        throw TaskLogArchiveException(e)

  /** Adds bytes at `offset`; false when others are there already */
  def add(jobId: String, offset: Long, bytes: Array[Byte]): Boolean = reaching {
    storage.putOwnIfAbsent(pathOf(jobId, offset), bytes)
  }

  /** The output from `offset` on, up to the first gap */
  def readFrom(jobId: String, offset: Long): Seq[Array[Byte]] = reaching {
    val paths = storage
      .list(s"${jobId}/", limit = Int.MaxValue)
      .toIndexedSeq
      // The last one that begins at `offset` or before may end after it
      .pipe(all => all.drop(all.lastIndexWhere(_ <= pathOf(jobId, offset)).max(0)))
    val parts = LogCatalog.parallelRequests(paths.size)(i => storage.read(paths(i)))
    var next  = paths.headOption.map(offsetOf).filter(_ <= offset).getOrElse(offset)
    val skip  = offset - next
    paths
      .zip(parts)
      .takeWhile {
        case (path, Some(bytes)) if path == pathOf(jobId, next) =>
          next += bytes.length
          true
        case _ =>
          false
      }
      .flatMap(_._2)
      .toList match
      case first :: rest =>
        first.drop(skip.min(first.length).toInt) :: rest
      case Nil =>
        Nil
  }

  /** Deletes the output of jobs that are gone, then that of the oldest ones past `total` bytes */
  def sweep(isActive: String => Option[Boolean], total: Long): Unit =
    val jobs = storage
      .listInfo("")
      .groupBy(_._1.takeWhile(_ != '/'))
      .toSeq
      .map((jobId, files) => (jobId, isActive(jobId), files))
    var size = 0L
    // Job ids sort by their time
    val deleted = jobs
      .sortBy(_._1)
      .reverse
      .flatMap { (_, active, files) =>
        size += files.flatMap(_._2).map(_.size).sum
        val isOld = files.flatMap(_._2).forall(_.modifiedMillis < clock() - UnknownJobMillis)
        if (active.isEmpty && isOld) || (active.contains(false) && size > total) then
          files.map(_._1)
        else
          Nil
      }
    if deleted.nonEmpty && isOwned() then
      storage.deleteAll(deleted)

end TaskLogArchive

object TaskLogArchive:
  /** How long the output of a job that this server doesn't know is kept */
  private val UnknownJobMillis = TimeUnit.DAYS.toMillis(1)
