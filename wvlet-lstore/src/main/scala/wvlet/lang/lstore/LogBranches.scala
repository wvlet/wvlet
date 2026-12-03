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
  * ones. `id` tells apart a branch from an earlier one of the same name that was dropped.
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

  /** The branch `name`, or None when there is no such branch */
  def read(storage: LogStorage, name: String): Option[LogBranch] =
    checkName(name)
    storage.read(metadataPath(name)).map(decode(name, _))

  /** Every branch but `main`, by name */
  def list(storage: LogStorage): Seq[LogBranch] = storage
    .list("branches/", limit = Int.MaxValue)
    .filter(_.endsWith("/branch.json"))
    .flatMap { p =>
      val name = p.stripPrefix("branches/").stripSuffix("/branch.json")
      Option.when(NamePattern.matches(name))(name).flatMap(read(storage, _))
    }

  /**
    * Creates branch `name` from `parent` at `forkSeq`, which the caller checked is committed on the
    * parent. Fails when the name is taken
    */
  def create(storage: LogStorage, name: String, parent: String, forkSeq: Long): LogBranch =
    checkName(name)
    if name == Main then
      throw StatusCode.INVALID_ARGUMENT.newException("Branch main exists already")
    if forkSeq < 0 then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid fork version: ${forkSeq}")
    val parentId =
      if parent == Main then
        ""
      else
        require(storage, parent).id
    val branch = LogBranch(name, ULID.newULIDString, parent, parentId, forkSeq)
    if !storage.putIfAbsent(metadataPath(name), encode(branch)) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Branch ${name} exists already")
    branch

  /**
    * Drops branch `name`. Its log stays in storage, so a branch made later with the same name
    * starts empty. A branch that other branches start from can't be dropped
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

  private def require(storage: LogStorage, name: String): LogBranch = read(storage, name).getOrElse(
    throw StatusCode.INVALID_ARGUMENT.newException(s"Branch not found: ${name}")
  )

  /**
    * The storage of branch `name` of the log in `root`: `log/<seq>` is the branch's log, and every
    * other path is `root`'s
    */
  def storage(root: LogStorage, name: String): LogStorage =
    if name == Main then
      root
    else
      val branch = require(root, name)
      val parent = storage(root, branch.parent)
      if branch.parent != Main && !read(root, branch.parent).exists(_.id == branch.parentId) then
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"The parent ${branch.parent} of branch ${name} was dropped")
      BranchLogStorage(root, s"branches/${name}/${branch.id}/", branch.forkSeq, parent)

  private def encode(b: LogBranch): Array[Byte] =
    val json =
      s"""{"id":"${b.id}","parent":"${b.parent}","parent_id":"${b.parentId}","fork_seq":${b
          .forkSeq}}"""
    json.getBytes(StandardCharsets.UTF_8)

  private def decode(name: String, bytes: Array[Byte]): LogBranch =
    val text = String(bytes, StandardCharsets.UTF_8)
    JSON.parse(text) match
      case JSONObject(entries) =>
        val m = entries.toMap
        (m.get("id"), m.get("parent"), m.get("parent_id"), m.get("fork_seq")) match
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
  * The storage of a branch: `log/<seq>` up to `forkSeq` is the parent's, and later ones are under
  * `prefix` in `root`. Every other path is `root`'s, so data files and staging are shared
  */
private class BranchLogStorage(root: LogStorage, prefix: String, forkSeq: Long, parent: LogStorage)
    extends LogStorage:

  private def isLog(path: String): Boolean = path.startsWith("log/")

  private def own(path: String): String = prefix + path

  override def read(path: String): Option[Array[Byte]] =
    if isLog(path) && LogStorage.seqOf(path) <= forkSeq then
      parent.read(path)
    else if isLog(path) then
      root.read(own(path))
    else
      root.read(path)

  override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
    if isLog(path) && LogStorage.seqOf(path) <= forkSeq then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Version ${LogStorage.seqOf(path)} of a branch is its parent's")
    else if isLog(path) then
      root.putIfAbsent(own(path), bytes)
    else
      root.putIfAbsent(path, bytes)

  override def list(prefix: String, after: Option[String], limit: Int): Seq[String] =
    if isLog(prefix) then
      val inherited = parent.list(prefix, after, limit).filter(p => LogStorage.seqOf(p) <= forkSeq)
      val later     = root.list(own(prefix), after.map(own), limit).map(_.stripPrefix(this.prefix))
      (inherited ++ later).take(limit)
    else
      root.list(prefix, after, limit)

  override def put(path: String, bytes: Array[Byte]): Unit =
    if isLog(path) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Log files can't be replaced: ${path}")
    root.put(path, bytes)

  override def delete(path: String): Unit =
    if isLog(path) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Log files can't be deleted: ${path}")
    root.delete(path)

end BranchLogStorage
