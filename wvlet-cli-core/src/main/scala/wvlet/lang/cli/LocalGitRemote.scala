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
import wvlet.lang.engine.catalog.lstore.git.GitMode
import wvlet.lang.engine.catalog.lstore.git.GitPushResult
import wvlet.lang.engine.catalog.lstore.git.GitRemote
import wvlet.lang.engine.catalog.lstore.git.GitSha
import wvlet.lang.engine.catalog.lstore.git.GitStreamCommand
import wvlet.lang.engine.expr.Sha1
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.util.ULID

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
class LocalGitRemote(remote: String, mirrors: IOPath) extends GitRemote:
  // A local path resolves against the current folder, not the mirror git runs in
  private val location: String = LocalGitRemote.resolve(remote)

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
    // A git hook sets GIT_DIR for its commands, which only --git-dir overrides
    GitProcessCompat.run(Seq("-C", mirror.toString, "--git-dir=.") ++ args, None, stdin)

  private def fail(o: GitProcessOutput, what: String): Nothing =
    throw StatusCode
      .UNEXPECTED_STATE
      .newException(s"git ${what} failed for ${url}: ${o.stderr.replace(location, url).trim}")

  private def check(o: GitProcessOutput, what: String): GitProcessOutput =
    if o.exitCode != 0 then
      fail(o, what)
    o

  // A ref name no other round of this machine uses in the shared mirror
  private def scratch(kind: String): String =
    s"refs/wvlet/${kind}/${ULID.newULIDString.toLowerCase}"

  override def readRef(branch: String): Option[GitSha] =
    val ref = scratch("remote")
    val o   = git("fetch", "-q", "--no-tags", location, s"+refs/heads/${branch}:${ref}")
    if o.exitCode != 0 then
      if o.stderr.contains("couldn't find remote ref") then
        None
      else
        fail(o, "fetch")
    else
      try Some(GitSha(check(git("rev-parse", ref), "rev-parse").text.trim))
      finally git("update-ref", "-d", ref)

  override def firstParents(tip: GitSha): Iterator[GitLogEntry] =
    // Pages of the chain, since a walk usually stops within a few commits
    val pageSize = 256
    Iterator
      .iterate(0)(_ + pageSize)
      .map { skip =>
        check(
          git(
            "log",
            "--first-parent",
            "-z",
            // The user's log.showSignature prints lines before the format
            "--no-show-signature",
            s"--max-count=${pageSize}",
            s"--skip=${skip}",
            "--format=%H %P%n%B",
            tip.hex
          ),
          "log"
        ).text.split('\u0000').toSeq.filter(_.nonEmpty).map(LocalGitRemote.logEntry)
      }
      .takeWhile(_.nonEmpty)
      .flatten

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

  override def files(sha: GitSha): Map[String, (GitMode, GitSha)] =
    // Each entry is `<mode> <type> <id>\t<path>`
    check(git("ls-tree", "-r", "-z", "--full-tree", sha.hex), "ls-tree")
      .text
      .split('\u0000')
      .filter(_.nonEmpty)
      .map { entry =>
        val tab                 = entry.indexOf('\t')
        val Array(mode, _, oid) = entry.substring(0, tab).split(' ')
        entry.substring(tab + 1) -> (GitMode.of(mode), GitSha(oid))
      }
      .toMap

  override def readBlob(sha: GitSha): Array[Byte] =
    check(git("cat-file", "blob", sha.hex), "cat-file").stdout

  override def push(
      branch: String,
      commands: Seq[GitStreamCommand],
      tipMark: Int,
      expected: Option[GitSha]
  ): GitPushResult =
    val marks = mirror / s"wvlet-marks-${ULID.newULIDString.toLowerCase}"
    // The commits go to a ref of this round alone, deleted once the marks name them
    val ref    = scratch("export")
    val scoped = commands.map {
      case c: GitStreamCommand.Commit =>
        c.copy(ref = ref)
      case other =>
        other
    }
    val written =
      try
        check(
          gitIn(
            Seq("fast-import", "--quiet", "--force", s"--export-marks=${marks}"),
            GitFastImport.toBytes(scoped)
          ),
          "fast-import"
        )
        FileSystem.readString(marks)
      finally
        FileSystem.deleteIfExists(marks)
        git("update-ref", "-d", ref)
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
        fail(o, "push")

  end push

end LocalGitRemote

object LocalGitRemote:
  /**
    * `remote` as git runs it from the mirror: a local path made absolute, and a URL (`scheme://`)
    * or scp-like address (`host:path`) as is
    */
  def resolve(remote: String): String =
    if remote.startsWith("-") then
      // git would take it for an option, and some of its options name a command to run
      throw StatusCode.INVALID_ARGUMENT.newException(s"Not a git repository: ${remote}")
    val colon = remote.indexOf(':')
    val slash = remote.indexOf('/')
    if remote.contains("://") || (colon > 0 && (slash < 0 || colon < slash)) then
      remote
    else
      GitProcessCompat.absolutePath(remote)

  // A record of `git log -z --format=%H %P%n%B`
  private def logEntry(record: String): GitLogEntry =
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

  /** `url` without a user or password (`https://token@host/...` becomes `https://host/...`) */
  def redact(url: String): String = GitRemote.redact(url)

end LocalGitRemote
