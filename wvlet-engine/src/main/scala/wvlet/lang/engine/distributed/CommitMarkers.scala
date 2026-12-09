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
package wvlet.lang.engine.distributed

import wvlet.lang.api.StatusCode
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.StorageException

import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentHashMap

/** What a task's commit marker holds */
enum CommitRecord:
  /** The attempt whose output is the task's */
  case Committed(attempt: Int)

  /** The task was re-split: no attempt of it may commit */
  case Superseded

  def encode: Array[Byte] =
    val text =
      this match
        case Committed(a) =>
          s"committed ${a}"
        case Superseded =>
          "superseded"
    text.getBytes(StandardCharsets.UTF_8)

object CommitRecord:
  def decode(bytes: Array[Byte]): CommitRecord =
    String(bytes, StandardCharsets.UTF_8) match
      case "superseded" =>
        Superseded
      case s if s.startsWith("committed ") && s.substring(10).toIntOption.isDefined =>
        Committed(s.substring(10).toInt)
      case other =>
        throw StatusCode
          .CORRUPTED_EXCHANGE_PAGE
          .newException(s"A commit marker holds '${other.take(40)}'")

/**
  * The commit marker of each producer task: the first `putIfAbsent` wins (`design/distributed.md`,
  * Task commit). A later commit or supersede sees the winner's record and changes nothing
  */
trait CommitMarkers:
  /**
    * Commit `attempt` of `task`; the record the marker holds afterwards (this attempt's if it won)
    */
  def commit(task: ProducerTask, attempt: Int): CommitRecord = claim(
    task,
    CommitRecord.Committed(attempt)
  )

  /** Claim `task`'s marker so no attempt of it commits; the record it holds afterwards */
  def supersede(task: ProducerTask): CommitRecord = claim(task, CommitRecord.Superseded)

  /** Put `record` in `task`'s marker unless one is there; the record it holds afterwards */
  protected def claim(task: ProducerTask, record: CommitRecord): CommitRecord

  /** The record in `task`'s marker, if any */
  def committed(task: ProducerTask): Option[CommitRecord]

/** Markers in the coordinator's memory, for the `none` and `local` levels */
final class MemoryCommitMarkers extends CommitMarkers:
  private val markers = ConcurrentHashMap[ProducerTask, CommitRecord]()

  protected def claim(task: ProducerTask, record: CommitRecord): CommitRecord =
    val prev = markers.putIfAbsent(task, record)
    if prev == null then
      record
    else
      prev

  def committed(task: ProducerTask): Option[CommitRecord] = Option(markers.get(task))

/**
  * Markers as objects `<root>/<query>/<stage>/<task>/_commit` in `store`, for the `durable` level,
  * so a new coordinator finds them
  */
final class ObjectStoreCommitMarkers(store: ObjectStore, root: ObjectUri) extends CommitMarkers:
  /** The marker object of `task` */
  def markerOf(task: ProducerTask): ObjectUri = ExchangePaths.under(
    root,
    ExchangePaths.taskPath(task) + "/_commit"
  )

  protected def claim(task: ProducerTask, record: CommitRecord): CommitRecord =
    val uri = markerOf(task)
    if store.putIfAbsent(uri, record.encode).isDefined then
      record
    else
      CommitRecord.decode(store.get(uri))

  def committed(task: ProducerTask): Option[CommitRecord] =
    try
      Some(CommitRecord.decode(store.get(markerOf(task))))
    catch
      case e: StorageException if e.isNotFound =>
        None

/** Paths of exchange output: `<query>/<stage>/<task>/<attempt>/` */
object ExchangePaths:
  private val safe = "[A-Za-z0-9._-]+".r

  /** Check that `name` is one safe path segment */
  def requireSegment(name: String, what: String): Unit = require(
    safe.matches(name) && name != "." && name != "..",
    s"${what}: ${name}"
  )

  /** `<query>/<stage>/<task>`, after checking that the query id is one path segment */
  def taskPath(task: ProducerTask): String =
    requireSegment(task.query, "A query id for exchange paths")
    s"${task.query}/${task.stage}/${task.task}"

  /** `<query>/<stage>/<task>/<attempt>` */
  def attemptPath(task: ProducerTask, attempt: Int): String = s"${taskPath(task)}/${attempt}"

  /** The key `path` under `root` */
  def under(root: ObjectUri, path: String): ObjectUri =
    val sep =
      if root.key.isEmpty || root.key.endsWith("/") then
        ""
      else
        "/"
    root.copy(key = s"${root.key}${sep}${path}")
