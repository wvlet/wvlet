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
package wvlet.lang.engine.catalog.lstore.git

/** A commit of a branch's first-parent chain: its id, parents, and message */
case class GitLogEntry(sha: GitSha, parents: Seq[GitSha], message: String)

/** What a push did: moved the ref, or was refused */
enum GitPushResult:
  /** The ref now names the last commit; `shas` are the pushed commits' ids by mark */
  case Pushed(shas: Map[Int, GitSha])

  /**
    * Nothing changed: the ref wasn't the expected commit any more, or the remote doesn't take the
    * push, such as to a protected branch. Reading the ref tells which
    */
  case Rejected(reason: String)

/**
  * A git repository that [[GitSync]] imports from and exports to: a local mirror driven by the
  * `git` command (the CLI's), or later a hosted API. Implementations keep credentials out of every
  * value they return
  */
trait GitRemote:
  /** The remote's URL, as `$git` rows record it */
  def url: String

  /** The commit branch `branch` names on the remote now, None when it has no such branch */
  def readRef(branch: String): Option[GitSha]

  /** The first-parent chain from `tip`, newest first, read lazily */
  def firstParents(tip: GitSha): Iterator[GitLogEntry]

  /**
    * The commits after `after` (all without it) up to `tip` as a fast-export stream: blobs, then
    * commits with their changes against each one's first parent and their original ids
    */
  def fetch(after: Option[GitSha], tip: GitSha): Seq[GitStreamCommand]

  /** The mode and object of each file of commit `sha`, by path; a submodule counts as a file */
  def files(sha: GitSha): Map[String, (GitMode, GitSha)]

  /** The bytes of blob `sha`, for a change that names an object instead of a mark */
  def readBlob(sha: GitSha): Array[Byte]

  /**
    * Writes `commands` (blobs and commits with marks, committing to any ref) and moves branch
    * `branch` to the commit with mark `tipMark`, only when it still names `expected` (None: no such
    * branch): a compare-and-swap on the ref
    */
  def push(
      branch: String,
      commands: Seq[GitStreamCommand],
      tipMark: Int,
      expected: Option[GitSha]
  ): GitPushResult

end GitRemote

object GitRemote:
  /** `url` without a user or password (`https://token@host/...` becomes `https://host/...`) */
  def redact(url: String): String =
    val scheme = url.indexOf("://")
    if scheme < 0 then
      url
    else
      val rest = url.substring(scheme + 3)
      val end  =
        rest.indexOf('/') match
          case -1 =>
            rest.length
          case i =>
            i
      // A password may hold an @ itself
      val at = rest.lastIndexOf('@', end - 1)
      if at >= 0 then
        url.substring(0, scheme + 3) + rest.substring(at + 1)
      else
        url
