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

import wvlet.lang.lstore.JsonRecord
import wvlet.lang.api.StatusCode
import wvlet.lang.lstore.LogStorage
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.log.LogSupport

import java.nio.charset.StandardCharsets
import scala.util.control.NonFatal

/**
  * A mark of workspace objects no retained version named at `timeMillis`, when each branch (by id)
  * was at `heads`. A later pass sweeps them (see [[WorkspaceGc]])
  */
case class WorkspaceMark(timeMillis: Long, heads: Map[String, Long], paths: Seq[String]):
  def encode: Array[Byte] = JSONObject(
    Seq(
      "time_millis" -> JSONLong(timeMillis),
      "heads"       -> JSONObject(heads.toSeq.sortBy(_._1).map((k, h) => k -> JSONLong(h))),
      "paths"       -> JSONArray(paths.sorted.map(JSONString(_)).toIndexedSeq)
    )
  ).toJSON.getBytes(StandardCharsets.UTF_8)

object WorkspaceMark:
  def decode(bytes: Array[Byte]): WorkspaceMark =
    val text    = String(bytes, StandardCharsets.UTF_8)
    def invalid = StatusCode.UNSUPPORTED_LOG_FORMAT.newException(s"Invalid workspace mark: ${text}")
    def long(v: JSONValue): Long =
      v match
        case JSONLong(x) =>
          x
        case _ =>
          throw invalid
    JsonRecord.parse("workspace mark", text) match
      case JSONObject(fields) =>
        val m     = fields.toMap
        val heads =
          m.get("heads") match
            case Some(JSONObject(hs)) =>
              hs.map((k, v) => k -> long(v)).toMap
            case _ =>
              throw invalid
        val paths =
          m.get("paths") match
            case Some(JSONArray(ps)) =>
              ps.map {
                  case JSONString(p) =>
                    p
                  case _ =>
                    throw invalid
                }
                .toSeq
            case _ =>
              throw invalid
        WorkspaceMark(m.get("time_millis").map(long).getOrElse(throw invalid), heads, paths)
      case _ =>
        throw invalid

  end decode

end WorkspaceMark

/**
  * Two-phase deletion of workspace objects (`WvletFormal/LogCatalog/Workspace.lean`,
  * `swept_unnamed`). A pass marks the objects under `workspaces/` that no retained version of any
  * branch names, and a pass at least one grace period later sweeps a marked object unless a
  * retained version or a commit after the mark names it. A commit may name an object another
  * version named only within half the grace period of reading it (`ReusesObjects`), so a sweep
  * never deletes an object a commit can still name.
  */
object WorkspaceGc extends LogSupport:
  val Folder     = "workspaces/"
  val MarkFolder = "gc_marks/"

  def markPath(n: Long): String = f"${MarkFolder}${n}%020d.json"

  private def markNumber(path: String): Option[Long] = Option
    .when(path.startsWith(MarkFolder) && path.endsWith(".json"))(
      path.stripPrefix(MarkFolder).stripSuffix(".json")
    )
    .flatMap(_.toLongOption)

  /**
    * The object paths the retained versions of branch `c` up to `head` name: the entries at the
    * floor of each workspace, every entry version committed after it, and the entries at a named
    * snapshot's version
    */
  def kept(c: LogCatalog, floor: BranchFloor, head: Long): Set[String] =
    val relations = c.relations
    val out       = collection.mutable.Set.empty[String]
    val snapshots = c.at(head).snapshots.map(_._2).toSeq
    relations
      .workspaces
      .entries
      .foreach { (id, vs) =>
        val ft = floor.of(id).min(head)
        // The versions a snapshot of this workspace, or of the whole database, reads
        val pinned = snapshots
          .filter(s => s.table.contains(id) || (s.table.isEmpty && vs.exists(_.visibleAt(s.seq))))
          .map(_.seq)
        val recent = vs.exists(_.removedSeq > ft)
        if recent || pinned.nonEmpty then
          // One pass over unread root chunks, without keeping them, leaves the heap as it was
          relations
            .workspaceFiles
            .peekEntriesWhile((id, ""))(_._1 == id)
            .foreach((_, es) =>
              es.foreach(v =>
                if (recent && (v.visibleAt(ft) || v.addedSeq > ft)) || pinned.exists(v.visibleAt)
                then
                  out += v.row.objectPath
              )
            )
      }
    out.toSet

  end kept

  /** The object paths an entry version of branch `c` committed after `seq` names */
  def namedAfter(c: LogCatalog, seq: Long): Set[String] =
    c.relations
      .workspaceFiles
      .peekEntriesWhile((LogId.min, ""))(_ => true)
      .flatMap((_, vs) => vs.filter(_.addedSeq > seq).map(_.row.objectPath))
      .toSet

  /** The outcome of a pass: objects marked and swept, and their bytes when known */
  case class Result(marked: Int = 0, swept: Int = 0, sweptBytes: Long = 0L)

  /**
    * Sweeps the objects of marks older than `cutoff`, then marks the objects among `objects` (a
    * listing of [[Folder]] taken before the branches were read) that no retained version of the
    * `live` branches names and no pending mark holds. `staged` tells an object an open transaction
    * uploaded, `heads` the version each branch was read at, and `size` the size of a listed object
    */
  def collect(
      storage: LogStorage,
      live: Seq[LogCatalog],
      record: RetentionRecord,
      objects: Seq[String],
      staged: String => Boolean,
      size: String => Long,
      now: Long,
      cutoff: Long,
      droppedBranches: Boolean
  ): Result =
    val branches = live.map(b => (b, b.head))
    val heads    = branches.map((b, h) => b.branchId -> h).toMap
    val keep     = branches.flatMap((b, h) => kept(b, record.floorOf(b.branchId), h)).toSet
    val marks    = storage
      .list(MarkFolder, limit = Int.MaxValue)
      .flatMap(p => markNumber(p).map(n => (p, n)))
      .flatMap { (p, n) =>
        try
          storage.read(p).map(b => (p, n, WorkspaceMark.decode(b)))
        catch
          // `check` reports it; its objects are marked again
          case NonFatal(e) =>
            warn(s"Skipping workspace mark ${p}: ${e.getMessage}")
            None
      }
    // A branch dropped after a mark may have named its objects, which no live branch shows
    val (due, pending) = marks.partition(m => !droppedBranches && m._3.timeMillis <= cutoff)
    val named          = collection.mutable.HashMap.empty[(String, Long), Set[String]]
    val swept          = collection.mutable.Set.empty[String]
    var sweptBytes     = 0L
    due
      .sortBy(_._2)
      .foreach { (p, _, mark) =>
        val after = branches.map { (b, _) =>
          val from = mark.heads.getOrElse(b.branchId, 0L)
          named.getOrElseUpdate((b.branchId, from), namedAfter(b, from))
        }
        val gone = mark
          .paths
          .filterNot(o => keep.contains(o) || after.exists(_.contains(o)) || staged(o))
        val bytes = gone.map(size).sum
        storage.deleteAll(gone)
        // The mark goes after its objects, so an interrupted pass sweeps them again
        storage.deleteAll(Seq(p))
        swept ++= gone
        sweptBytes += bytes
      }
    val held   = pending.flatMap(_._3.paths).toSet
    val marks_ =
      objects
        .filterNot(o => keep.contains(o) || held.contains(o) || swept.contains(o) || staged(o))
        .sorted
    if marks_.nonEmpty then
      val mark = WorkspaceMark(now, heads, marks_).encode
      // The next number above every mark; a lost race takes the one after
      var n = marks.map(_._2).maxOption.getOrElse(0L) + 1
      while !storage.putIfAbsent(markPath(n), mark) do
        n += 1
    Result(marks_.size, swept.size, sweptBytes)

  end collect

end WorkspaceGc
