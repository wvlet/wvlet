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
package wvlet.lang.lstore

import wvlet.lang.api.StatusCode
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.util.ULID

import java.nio.charset.StandardCharsets

/**
  * A branch of a log: a named, writable line of versions that starts from its parent branch at
  * `forkSeq`. Versions up to `forkSeq` are the parent's, and the branch's own log holds the later
  * ones. `id` tells apart a branch from an earlier one of the same name that was dropped; that of
  * `main` is `main`.
  */
case class LogBranch(name: String, id: String, parent: String, parentId: String, forkSeq: Long)

/**
  * Branches of a log, stored next to its `log/`: `branches/<name>/branch.json` describes a branch,
  * and its log is `branches/<name>/<id>/log/<seq>`. Nothing is copied: the log up to `forkSeq` is
  * read from the parent, and every other path (data files, staging) is shared by all branches.
  *
  * `main` is the log itself. It has no `branch.json` and can't be created or dropped.
  */
object LogBranches:
  /** The name of the main branch, and its id */
  val Main = "main"

  private val NamePattern = "[a-z_][a-z0-9_]*".r

  /** Rejects names that aren't lower-case identifiers; `main` is checked by the callers */
  def checkName(name: String): Unit =
    if !NamePattern.matches(name) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Invalid branch name '${name}': use letters, digits, and _, starting with a letter"
        )

  private def metadataPath(name: String): String = s"branches/${name}/branch.json"

  /** The folder of the log and roots of branch `name` with id `id` */
  def folder(name: String, id: String): String = s"branches/${name}/${id}/"

  /** The branch `name`, or None when there is no such branch */
  def read(storage: LogStorage, name: String): Option[LogBranch] =
    checkName(name)
    storage.read(metadataPath(name)).map(decode(name, _))

  /** Every branch but `main`, by name, reading their `branch.json` files with `parallel` */
  def list(
      storage: LogStorage,
      parallel: ParallelCalls = ParallelCalls.sequential
  ): Seq[LogBranch] = listed(storage, storage.list("branches/", limit = Int.MaxValue), parallel)

  /** [[list]] from `paths`, a listing of `branches/` */
  def listed(
      storage: LogStorage,
      paths: Seq[String],
      parallel: ParallelCalls = ParallelCalls.sequential
  ): Seq[LogBranch] =
    val names = namesOf(paths)
    parallel(names.size)(i => read(storage, names(i))).flatten

  /** The name of every branch but `main`, without reading their `branch.json` files */
  def names(storage: LogStorage): Seq[String] = namesOf(
    storage.list("branches/", limit = Int.MaxValue)
  )

  private def namesOf(paths: Seq[String]): IndexedSeq[String] =
    paths
      .filter(_.endsWith("/branch.json"))
      .map(_.stripPrefix("branches/").stripSuffix("/branch.json"))
      .filter(NamePattern.matches)
      .toIndexedSeq

  /**
    * Creates branch `name` from `parent` at `forkSeq`, which the caller checked is committed on the
    * parent. Fails when the name is taken, or when the parent isn't the branch of the id
    * `openedId`. The id holds `now` as the branch's creation time
    */
  def create(
      storage: LogStorage,
      name: String,
      parent: String,
      forkSeq: Long,
      now: Long = System.currentTimeMillis(),
      openedId: Option[String] = None
  ): LogBranch =
    checkName(name)
    if name == Main then
      throw StatusCode.INVALID_ARGUMENT.newException("Branch main exists already")
    if forkSeq < 0 then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid fork version: ${forkSeq}")
    val parentId =
      if parent == Main then
        Main
      else
        require(storage, parent).id
    if openedId.exists(_ != parentId) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Branch ${name} can't be created: branch ${parent} was dropped and created again " +
            "meanwhile. Open it again"
        )
    // Not `newULIDString`, whose own clock drifts from the wall clock that times the commits
    val branch = LogBranch(name, ULID.ofMillis(now).toString, parent, parentId, forkSeq)
    // The id makes the bytes this create's own, so a retry that finds them reports success
    if !storage.putOwnIfAbsent(metadataPath(name), encode(branch)) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Branch ${name} exists already")
    branch

  end create

  /**
    * Drops branch `name`. Its log stays in storage until garbage collection removes it, and a
    * branch made later with the same name starts empty. A branch that other branches start from
    * can't be dropped
    */
  def drop(storage: LogStorage, name: String): Unit =
    if name == Main then
      throw StatusCode.INVALID_ARGUMENT.newException("Branch main can't be dropped")
    val branch   = require(storage, name)
    val children = list(storage).filter(b => b.parent == name && b.parentId == branch.id)
    if children.nonEmpty then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Branch ${name} can't be dropped: ${children
              .map(_.name)
              .mkString(", ")} start from it; drop them first"
        )
    storage.delete(metadataPath(name))

  /** Removes `branch`, which can't be opened, also when other branches start from it */
  def discard(storage: LogStorage, branch: LogBranch): Unit =
    if read(storage, branch.name).exists(_.id == branch.id) then
      storage.delete(metadataPath(branch.name))

  private def require(storage: LogStorage, name: String): LogBranch = read(storage, name).getOrElse(
    throw StatusCode.INVALID_ARGUMENT.newException(s"Branch not found: ${name}")
  )

  /**
    * The storage of branch `name` of the log in `root`: `log/<seq>` is the branch's log, and every
    * other path is `root`'s
    */
  def storage(root: LogStorage, name: String): LogStorage = storage(root, name, read(root, _))

  /** [[storage]], with `lookup` giving the branches by name instead of reading them */
  def storage(root: LogStorage, name: String, lookup: String => Option[LogBranch]): LogStorage =
    if name == Main then
      root
    else
      val branch = lookup(name).getOrElse(
        throw StatusCode.INVALID_ARGUMENT.newException(s"Branch not found: ${name}")
      )
      if !hasParent(branch, lookup) then
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"The parent ${branch.parent} of branch ${name} was dropped")
      val parent = storage(root, branch.parent, lookup)
      BranchLogStorage(root, folder(name, branch.id), branch.forkSeq, parent)

  /**
    * Whether the branch that `branch` starts from is still there. Ids are never used again, so a
    * branch without its parent can't be opened any more
    */
  def hasParent(branch: LogBranch, lookup: String => Option[LogBranch]): Boolean =
    branch.parent == Main || lookup(branch.parent).exists(_.id == branch.parentId)

  private def encode(b: LogBranch): Array[Byte] =
    val json =
      s"""{"id":"${b.id}","parent":"${b.parent}","parent_id":"${b.parentId}","fork_version":${b
          .forkSeq}}"""
    json.getBytes(StandardCharsets.UTF_8)

  private def decode(name: String, bytes: Array[Byte]): LogBranch =
    val text = String(bytes, StandardCharsets.UTF_8)
    JsonRecord.parse(s"branch.json of branch ${name}", text) match
      case JSONObject(entries) =>
        val m = entries.toMap
        (m.get("id"), m.get("parent"), m.get("parent_id"), m.get("fork_version")) match
          case (
                Some(JSONString(id)),
                Some(JSONString(parent)),
                Some(JSONString(parentId)),
                Some(JSONLong(fork))
              ) =>
            LogBranch(name, id, parent, parentId, fork)
          case _ =>
            throw StatusCode
              .UNSUPPORTED_LOG_FORMAT
              .newException(s"Invalid branch.json of branch ${name}: ${text}")
      case _ =>
        throw StatusCode
          .UNSUPPORTED_LOG_FORMAT
          .newException(s"Invalid branch.json of branch ${name}: ${text}")

end LogBranches

/**
  * The storage of a branch: `log/<seq>` and `roots/<seq>` up to `forkSeq` are the parent's, and
  * later ones are under `prefix` in `root`. Every other path is `root`'s, so data files and staging
  * are shared. A parent's root at or before the fork covers the branch too: the branch's state up
  * to `forkSeq` is the parent's
  */
private class BranchLogStorage(root: LogStorage, prefix: String, forkSeq: Long, parent: LogStorage)
    extends LogStorage:

  private def isLog(path: String): Boolean = path.startsWith("log/")

  // The seq of a log or root path, which a branch keeps per branch
  private def ownSeq(path: String): Option[Long] =
    if isLog(path) then
      Some(LogStorage.seqOf(path))
    else
      LogStorage.rootSeqOf(path)

  private def isOwnPrefix(prefix: String): Boolean =
    prefix.startsWith("log/") || prefix.startsWith("roots/")

  private def own(path: String): String = prefix + path

  // The branch's own root hint (a branch without one lists its roots, its parent's included) and
  // truncation marks, which tell of its own batches
  private def isOwnFile(path: String): Boolean =
    path == LogStorage.rootHintPath || path.startsWith(LogTruncationMarks.Folder)

  // Where a path that isn't a log or root of a seq is: the hint and marks are the branch's, the
  // rest shared
  private def shared(path: String): String =
    if isOwnFile(path) then
      own(path)
    else
      path

  override def read(path: String): Option[Array[Byte]] =
    ownSeq(path) match
      case Some(seq) if seq <= forkSeq =>
        parent.read(path)
      case Some(_) =>
        root.read(own(path))
      case None =>
        root.read(shared(path))

  override def readRange(path: String, offset: Long, length: Long): Option[Array[Byte]] =
    ownSeq(path) match
      case Some(seq) if seq <= forkSeq =>
        parent.readRange(path, offset, length)
      case Some(_) =>
        root.readRange(own(path), offset, length)
      case None =>
        root.readRange(shared(path), offset, length)

  override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
    ownSeq(path) match
      case Some(seq) if seq <= forkSeq && isLog(path) =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Version ${seq} of a branch is its parent's")
      case Some(seq) if seq <= forkSeq =>
        // The state up to the fork is the parent's, so its root is too
        parent.putIfAbsent(path, bytes)
      case Some(_) =>
        root.putIfAbsent(own(path), bytes)
      case None =>
        root.putIfAbsent(shared(path), bytes)

  override def list(prefix: String, after: Option[String], limit: Int): Seq[String] =
    if isOwnPrefix(prefix) then
      val inherited = parent.list(prefix, after, limit).filter(p => ownSeq(p).exists(_ <= forkSeq))
      val later     = root.list(own(prefix), after.map(own), limit).map(_.stripPrefix(this.prefix))
      (inherited ++ later).take(limit)
    else
      root.list(prefix, after, limit)

  override def info(path: String): Option[LogFileInfo] =
    ownSeq(path) match
      case Some(seq) if seq <= forkSeq =>
        parent.info(path)
      case Some(_) =>
        root.info(own(path))
      case None =>
        root.info(shared(path))

  override def listInfo(prefix: String): Seq[(String, Option[LogFileInfo])] =
    if isOwnPrefix(prefix) then
      super.listInfo(prefix)
    else
      root.listInfo(prefix)

  override def listInfoWhere(
      prefix: String
  )(keep: (String, Option[LogFileInfo]) => Boolean): Seq[(String, Option[LogFileInfo])] =
    if isOwnPrefix(prefix) then
      super.listInfoWhere(prefix)(keep)
    else
      root.listInfoWhere(prefix)(keep)

  override def put(path: String, bytes: Array[Byte]): Unit =
    if ownSeq(path).isDefined then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Log and root files can't be replaced: ${path}")
    root.put(shared(path), bytes)

  override def delete(path: String): Unit =
    ownSeq(path) match
      case Some(seq) if seq > forkSeq =>
        root.delete(own(path))
      case Some(_) if isLog(path) =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Log files of the parent can't be deleted: ${path}")
      case Some(_) =>
        // Where a root up to the fork is put
        parent.delete(path)
      case None =>
        root.delete(shared(path))

end BranchLogStorage
