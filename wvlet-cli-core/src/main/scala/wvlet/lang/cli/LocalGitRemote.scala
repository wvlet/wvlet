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
package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.catalog.lstore.git.GitFastExport
import wvlet.lang.engine.catalog.lstore.git.GitFastImport
import wvlet.lang.engine.catalog.lstore.git.GitLogEntry
import wvlet.lang.engine.catalog.lstore.git.GitPushResult
import wvlet.lang.engine.catalog.lstore.git.GitRemote
import wvlet.lang.engine.catalog.lstore.git.GitSha
import wvlet.lang.engine.catalog.lstore.git.GitStreamCommand
import wvlet.lang.engine.expr.Sha1
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

import java.nio.charset.StandardCharsets

/** What a `git` command gave: its exit code, standard output, and standard error */
case class GitProcessOutput(exitCode: Int, stdout: Array[Byte], stderr: String):
  def text: String = String(stdout, StandardCharsets.UTF_8)

/**
  * A git remote reached through the `git` command: a bare mirror under `mirrors` (one folder per
  * URL) fetches the branch, `fast-export` reads its commits, and `fast-import` plus
  * `push --force-with-lease` write new ones. The URL is passed on each command line and never
  * stored in the mirror's config, and [[url]] drops any credentials it has
  */
class LocalGitRemote(location: String, mirrors: IOPath) extends GitRemote:
  override val url: String = LocalGitRemote.redact(location)

  private val mirror: IOPath =
    val name = Sha1().update(location.getBytes(StandardCharsets.UTF_8)).hexDigest().take(16)
    mirrors / name

  private def git(args: String*): GitProcessOutput = gitIn(args, Array.emptyByteArray)

  private def gitIn(args: Seq[String], stdin: Array[Byte]): GitProcessOutput =
    if !FileSystem.isFile(mirror / "HEAD") then
      FileSystem.createDirectory(mirrors)
      check(
        GitProcessCompat.run(Seq("init", "--bare", "-q", mirror.toString), None, Array.empty),
        "init"
      )
    GitProcessCompat.run(Seq("-C", mirror.toString) ++ args, None, stdin)

  private def check(o: GitProcessOutput, what: String): GitProcessOutput =
    if o.exitCode != 0 then
      throw StatusCode
        .UNEXPECTED_STATE
        .newException(s"git ${what} failed for ${url}: ${o.stderr.replace(location, url).trim}")
    o

  // A ref name no other round of this machine uses in the shared mirror
  private def scratch(kind: String): String =
    s"refs/wvlet/${kind}/${GitProcessCompat.pid}-${System.nanoTime()}"

  override def readRef(branch: String): Option[GitSha] =
    val ref = scratch("remote")
    val o   = git("fetch", "-q", "--no-tags", location, s"+refs/heads/${branch}:${ref}")
    if o.exitCode != 0 then
      if o.stderr.contains("couldn't find remote ref") then
        None
      else
        check(o, "fetch")
        None
    else
      try Some(GitSha(check(git("rev-parse", ref), "rev-parse").text.trim))
      finally git("update-ref", "-d", ref)

  override def firstParents(tip: GitSha): Iterator[GitLogEntry] =
    val o = check(git("log", "--first-parent", "-z", "--format=%H %P%n%B", tip.hex), "log")
    o.text
      .split('\u0000')
      .iterator
      .filter(_.nonEmpty)
      .map { record =>
        val nl     = record.indexOf('\n')
        val header =
          (
            if nl < 0 then
              record
            else
              record.substring(0, nl)
          ).trim.split(' ')
        val body =
          if nl < 0 then
            ""
          else
            record.substring(nl + 1)
        GitLogEntry(GitSha(header.head), header.tail.filter(_.nonEmpty).map(GitSha(_)).toSeq, body)
      }

  override def fetch(after: Option[GitSha], tip: GitSha): Seq[GitStreamCommand] =
    val ref = scratch("fetch")
    check(git("update-ref", ref, tip.hex), "update-ref")
    val args =
      Seq(
        "fast-export",
        "--show-original-ids",
        "--reference-excluded-parents",
        "--signed-tags=strip",
        "--tag-of-filtered-object=drop",
        "--reencode=yes"
      ) ++ after.map(a => s"^${a.hex}").toSeq :+ ref
    try GitFastExport.parse(check(gitIn(args, Array.emptyByteArray), "fast-export").stdout)
    finally git("update-ref", "-d", ref)

  override def readBlob(sha: GitSha): Array[Byte] =
    check(git("cat-file", "blob", sha.hex), "cat-file").stdout

  override def push(
      branch: String,
      commands: Seq[GitStreamCommand],
      tipMark: Int,
      expected: Option[GitSha]
  ): GitPushResult =
    val marks = mirror / s"wvlet-marks-${GitProcessCompat.pid}-${System.nanoTime()}"
    check(
      gitIn(
        Seq("fast-import", "--quiet", "--force", s"--export-marks=${marks}"),
        GitFastImport.toBytes(commands)
      ),
      "fast-import"
    )
    val written =
      try FileSystem.readString(marks)
      finally FileSystem.deleteIfExists(marks)
    val shas =
      written
        .linesIterator
        .filter(_.startsWith(":"))
        .map { l =>
          val Array(m, s) = l.substring(1).split(' ')
          m.toInt -> GitSha(s.trim)
        }
        .toMap
    val tip = shas.getOrElse(
      tipMark,
      throw StatusCode.UNEXPECTED_STATE.newException(s"git fast-import wrote no commit :${tipMark}")
    )
    val lease = s"--force-with-lease=refs/heads/${branch}:${expected.fold("")(_.hex)}"
    val o     = git("push", "--porcelain", lease, location, s"${tip.hex}:refs/heads/${branch}")
    if o.exitCode == 0 then
      GitPushResult.Pushed(shas)
    else
      val all = s"${o.text}\n${o.stderr}"
      if all.contains("stale info") || all.contains("rejected") || all.contains("fetch first") then
        GitPushResult.Rejected(all.replace(location, url).trim)
      else
        check(o, "push")
        GitPushResult.Rejected(o.stderr)

  end push

end LocalGitRemote

object LocalGitRemote:
  /** `url` without a user or password (`https://token@host/...` becomes `https://host/...`) */
  def redact(url: String): String =
    val scheme = url.indexOf("://")
    if scheme < 0 then
      url
    else
      val rest = url.substring(scheme + 3)
      val at   = rest.indexOf('@')
      val end  =
        rest.indexOf('/') match
          case -1 =>
            rest.length
          case i =>
            i
      if at >= 0 && at < end then
        url.substring(0, scheme + 3) + rest.substring(at + 1)
      else
        url
