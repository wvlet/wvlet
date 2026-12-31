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
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.git.GitCommitRef
import wvlet.lang.engine.catalog.lstore.git.GitFastExport
import wvlet.lang.engine.catalog.lstore.git.GitFastImportWriter
import wvlet.lang.engine.catalog.lstore.git.GitHistory
import wvlet.lang.engine.catalog.lstore.git.GitSha
import wvlet.lang.engine.catalog.lstore.git.GitStreamCommand
import wvlet.lang.engine.catalog.lstore.git.GitSync
import wvlet.lang.lstore.LogBranches
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

import java.io.ByteArrayOutputStream
import java.io.InputStream
import java.io.OutputStream
import java.nio.charset.StandardCharsets
import scala.collection.mutable

/**
  * The git remote helper of `wvlet::<database>#<workspace>` URLs (gitremote-helpers(7)): git runs
  * `git-remote-wvlet <remote> <url>`, which runs `wvlet git-remote-helper <remote> <url>`, and
  * talks to it over `in` and `out`. It lists the branches that have the workspace, imports a
  * branch's history as a fast-import stream ([[GitHistory]]), and exports pushed commits as
  * changesets.
  *
  * State lives under `$GIT_DIR/wvlet/<remote>/`: git's marks (`git.marks`), the helper's marks
  * (`wvlet.marks`: `:<mark> <branch> <version> <identity>` per commit), and the version and tip
  * each branch was last fetched at (`wvlet.state`), which a push must start from.
  *
  * Git LFS settings come from git's configuration (`gitConfig`), as `wvlet workspace sync` takes
  * them from options: `remote.<remote>.lfsurl` or `lfs.url` names the LFS server, and
  * `wvlet.lfsThreshold` the size over which a file `.gitattributes` tracks exports as a pointer
  */
class GitRemoteHelper(
    remote: String,
    url: String,
    gitDir: String,
    in: InputStream,
    out: OutputStream,
    openDatabase: String => LogWarehouse,
    gitConfig: String => Option[String] = GitRemoteHelper.readGitConfig
):
  import GitRemoteHelper.*

  private val alias = remote.map(c =>
    if c.isLetterOrDigit || c == '_' || c == '-' || c == '.' then
      c
    else
      '_'
  )

  private val dir       = IOPath.parse(gitDir) / "wvlet" / alias
  private val gitMarks  = dir / "git.marks"
  private val ourMarks  = dir / "wvlet.marks"
  private val stateFile = dir / "wvlet.state"

  private val (database, workspace) = parseUrl(url)

  private lazy val history =
    val options =
      gitConfig("wvlet.lfsThreshold").fold(GitSync.Options())(s =>
        GitSync.Options().withLfsThreshold(GitSyncTransport.parseSize(s))
      )
    val lfsUrl = gitConfig(s"remote.${remote}.lfsurl").orElse(gitConfig("lfs.url"))
    GitHistory(
      openDatabase(database),
      workspace,
      options,
      // Only a configured server: the database's path names no LFS endpoint
      lfsUrl.flatMap(_ => GitSyncTransport.lfs(database, lfsUrl, None, gitHub = false)),
      "git has no LFS server for this remote: set lfs.url"
    )

  private def privateRef(branch: String): String = s"refs/wvlet/${alias}/heads/${branch}"

  /** Answers git's commands until it closes the input or sends a blank line */
  def run(): Unit =
    FileSystem.createDirectoryIfNotExists(dir)
    // fast-export records every commit and blob it sends, refused or not. Before git runs it again,
    // keep only the commits held here, so a push sends again what an earlier one refused
    val held = readOurMarks().keySet
    FileSystem.writeString(
      gitMarks,
      readGitMarks()
        .toSeq
        .sortBy(_._1)
        .collect {
          case (m, sha) if held(m) =>
            s":${m} ${sha.hex}\n"
        }
        .mkString
    )
    var done = false
    while !done do
      readLine() match
        case None | Some("") =>
          done = true
        case Some("capabilities") =>
          println("import")
          println("export")
          println(s"refspec refs/heads/*:${privateRef("*")}")
          println(s"*import-marks ${gitMarks}")
          println(s"*export-marks ${gitMarks}")
          println("")
        case Some(l) if l == "list" || l.startsWith("list ") =>
          list()
        case Some(l) if l.startsWith("import ") =>
          val refs = Seq.newBuilder[String]
          refs += l.stripPrefix("import ").trim
          var more = true
          while more do
            readLine() match
              case Some(n) if n.startsWith("import ") =>
                refs += n.stripPrefix("import ").trim
              case _ =>
                more = false
          importRefs(refs.result())
        case Some("export") =>
          exportRefs()
          done = true
        case Some(other) =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"git-remote-wvlet doesn't know the command: ${other}")
    end while
    out.flush()

  end run

  private def println(s: String): Unit =
    out.write(s.getBytes(StandardCharsets.UTF_8))
    out.write('\n')

  // A line of git's commands, read a byte at a time so a fast-export stream after it stays unread
  private def readLine(): Option[String] =
    val b = ByteArrayOutputStream()
    var c = in.read()
    if c < 0 then
      None
    else
      while c >= 0 && c != '\n' do
        b.write(c)
        c = in.read()
      Some(String(b.toByteArray, StandardCharsets.UTF_8))

  private def list(): Unit =
    val branches = history.branches
    branches.foreach(b => println(s"? refs/heads/${b}"))
    if branches.contains(LogBranches.Main) then
      println(s"@refs/heads/${LogBranches.Main} HEAD")
    println("")
    out.flush()

  // ---- Fetch ----

  private def importRefs(refs: Seq[String]): Unit =
    val marks  = readOurMarks()
    val inGit  = readGitMarks().keySet
    val known  = mutable.Map.from(marks.filter((m, _) => inGit(m)).map((m, r) => r.identity -> m))
    val groups =
      marks
        .values
        .map(_.identity)
        .collect { case s"tx:${first}:${last}" =>
          first -> last
        }
        .toMap
    var next     = (marks.keys ++ inGit).maxOption.getOrElse(0)
    val nextMark =
      () =>
        next += 1
        next
    val state    = readState()
    val newMarks = Seq.newBuilder[GitHistory.Emitted]
    val w        = GitFastImportWriter(out)
    w.write(GitStreamCommand.Feature(s"import-marks-if-exists=${gitMarks}"))
    w.write(GitStreamCommand.Feature(s"export-marks=${gitMarks}"))
    w.write(GitStreamCommand.Feature("done"))
    val branches =
      refs
        .map(r =>
          if r == "HEAD" then
            LogBranches.Main
          else
            r.stripPrefix("refs/heads/")
        )
        .distinct
    // Only when needed: git before 2.28 doesn't know this format. Of all branches, since the commits
    // that a branch merged are recorded on the one that imported them
    if history.branches.exists(history.hasUnusualZones) then
      w.write(GitStreamCommand.Feature("date-format=raw-permissive"))
    branches.foreach { branch =>
      val ref  = privateRef(branch)
      val walk = history.walk(branch, ref, known, groups, nextMark)
      w.writeAll(walk.commands)
      walk.tip.foreach(t => w.write(GitStreamCommand.Reset(ref, Some(GitCommitRef.Mark(t)))))
      newMarks ++= walk.emitted
      state(branch) = (walk.head, walk.tip)
    }
    w.write(GitStreamCommand.Done)
    out.flush()
    appendOurMarks(newMarks.result().map(e => MarkRecord(e.mark, e.branch, e.seq, e.identity)))
    writeState(state)

  end importRefs

  // ---- Push ----

  private def exportRefs(): Unit =
    val stream = GitFastExport.parse(in)
    val blobs  = mutable.Map.empty[Int, Array[Byte]]
    val byRef  = mutable.LinkedHashMap.empty[String, Vector[GitStreamCommand.Commit]]
    val resets = mutable.Map.empty[String, Option[GitCommitRef]]
    // Stop at `done`: reading on would wait for input git sends only after the answer
    var done = false
    while !done && stream.hasNext do
      stream.next() match
        case GitStreamCommand.Blob(Some(m), _, data) =>
          blobs(m) = data
        case c: GitStreamCommand.Commit =>
          byRef(c.ref) = byRef.getOrElse(c.ref, Vector.empty) :+ c
        case GitStreamCommand.Reset(ref, from) =>
          if !byRef.contains(ref) then
            byRef(ref) = Vector.empty
          resets(ref) = from
        case GitStreamCommand.Done =>
          done = true
        case _ =>
    val shas = awaitGitMarks(byRef.values.flatten.flatMap(_.mark).toSet)
    // Grows with each ref, so a new branch can start from a commit another ref just pushed
    val marks   = mutable.Map.from(readOurMarks())
    val state   = readState()
    val records = Seq.newBuilder[MarkRecord]
    byRef.foreach { (ref, commits) =>
      val answer =
        try
          val pushed = pushRef(ref, commits, resets.get(ref).flatten, blobs, shas, marks, state)
          pushed.foreach(r => marks(r.mark) = r)
          records ++= pushed
          s"ok ${ref}"
        catch
          case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
            System.err.println(s"${ref}: ${e.getMessage}")
            s"error ${ref} fetch first"
          case e: WvletLangException =>
            s"error ${ref} ${e.getMessage.linesIterator.nextOption().getOrElse("")}"
      println(answer)
    }
    println("")
    out.flush()
    appendOurMarks(records.result())
    writeState(state)

  end exportRefs

  private def pushRef(
      ref: String,
      commits: Seq[GitStreamCommand.Commit],
      reset: Option[GitCommitRef],
      blobs: collection.Map[Int, Array[Byte]],
      shas: Map[Int, GitSha],
      marks: collection.Map[Int, MarkRecord],
      state: mutable.Map[String, (Long, Option[Int])]
  ): Seq[MarkRecord] =
    if !ref.startsWith("refs/heads/") then
      throw StatusCode.INVALID_ARGUMENT.newException("only branches can be pushed")
    val branch = ref.stripPrefix("refs/heads/")
    history.checkPush(branch, commits)
    // The commit the pushed ones start from
    val base: Option[Int] = commits
      .headOption
      .map(_.from)
      .getOrElse(reset)
      .map {
        case GitCommitRef.Mark(m) =>
          m
        case other =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"${branch} starts from ${other.format}, which wasn't fetched: fetch first"
            )
      }
    val exists = history.hasBranch(branch)
    val since  =
      if exists then
        state.get(branch) match
          case Some((v, tip)) if tip == base =>
            Some(v)
          case Some(_) =>
            throw StatusCode.COMMIT_CONFLICT.newException("fetch first")
          case None if base.isEmpty && !history.hasHistory(branch) =>
            // A branch whose workspace has no commits yet takes a root commit
            None
          case None =>
            throw StatusCode.COMMIT_CONFLICT.newException("fetch first")
      else
        None
    val fork = Option.when(!exists)(base.flatMap(marks.get).map(r => (r.branch, r.seq))).flatten
    def shaOf(m: Int): GitSha = shas.getOrElse(
      m,
      throw StatusCode.UNEXPECTED_STATE.newException(s"git recorded no id for commit :${m}")
    )
    val versions = history.push(branch, commits, blobs, shaOf, since, fork, s"wvlet::${url}")
    val head     = versions.lastOption.map(_._2).orElse(fork.map(_._2)).orElse(since)
    head.foreach(v => state(branch) = (v, commits.lastOption.flatMap(_.mark).orElse(base)))
    versions.map((m, v) => MarkRecord(m, branch, v, s"git:${shaOf(m).hex}"))

  end pushRef

  // ---- Files ----

  private def lines(p: IOPath): Seq[String] =
    if FileSystem.isFile(p) then
      FileSystem.readString(p).linesIterator.filter(_.nonEmpty).toSeq
    else
      Nil

  // git's marks: :<mark> <sha>
  private def readGitMarks(file: IOPath = gitMarks): Map[Int, GitSha] =
    // A line without its newline may be one fast-export is still writing
    val text =
      if FileSystem.isFile(file) then
        FileSystem.readString(file)
      else
        ""
    text
      .split('\n')
      .toSeq
      .dropRight(
        if text.endsWith("\n") then
          0
        else
          1
      )
      .collect {
        case s":${m} ${sha}" if GitSha.isValid(sha.trim) =>
          m.toInt -> GitSha(sha.trim)
      }
      .toMap

  /**
    * The ids of commits `marks` that git pushed: fast-export writes its marks when it exits, after
    * `done`, and git waits for that exit before it reads this helper's answer
    */
  private def awaitGitMarks(marks: Set[Int]): Map[Int, GitSha] =
    // git has fast-export write `<marks>.tmp`, and renames it after a push that succeeded
    val tmp      = IOPath.parse(s"${gitMarks}.tmp")
    def read()   = readGitMarks(tmp) ++ readGitMarks()
    val deadline = System.currentTimeMillis() + 60000
    var found    = read()
    while !marks.forall(found.contains) && System.currentTimeMillis() < deadline do
      GitProcessCompat.sleep(20)
      found = read()
    found

  private def readOurMarks(): Map[Int, MarkRecord] =
    lines(ourMarks)
      .collect { case s":${m} ${branch} ${seq} ${identity}" =>
        m.toInt -> MarkRecord(m.toInt, branch, seq.toLong, identity)
      }
      .toMap

  private def appendOurMarks(records: Seq[MarkRecord]): Unit =
    if records.nonEmpty then
      FileSystem.appendString(
        ourMarks,
        records.map(r => s":${r.mark} ${r.branch} ${r.seq} ${r.identity}\n").mkString
      )

  private def readState(): mutable.Map[String, (Long, Option[Int])] = mutable
    .Map
    .from(
      lines(stateFile).collect { case s"${branch} ${version} ${tip}" =>
        branch -> (version.toLong, tip.toIntOption)
      }
    )

  private def writeState(state: collection.Map[String, (Long, Option[Int])]): Unit = FileSystem
    .writeString(
      stateFile,
      state
        .toSeq
        .sortBy(_._1)
        .map { case (b, (v, tip)) =>
          s"${b} ${v} ${tip.fold("-")(_.toString)}\n"
        }
        .mkString
    )

end GitRemoteHelper

object GitRemoteHelper:
  /** A commit the helper fetched or pushed: its mark, and the branch and version it holds */
  case class MarkRecord(mark: Int, branch: String, seq: Long, identity: String)

  /**
    * The database and workspace of `<database>#<workspace>`, where `<database>` is a folder or an
    * s3://, gs://, or az:// URI
    */
  def parseUrl(url: String): (String, String) =
    val i = url.lastIndexOf('#')
    if i <= 0 || i == url.length - 1 then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"A wvlet remote is wvlet::<database>#<workspace>, not wvlet::${url}")
    val database = url.substring(0, i)
    // git runs the helper from the clone's top folder, so a relative path would move
    if !database.contains("://") && !database.startsWith("/") then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"The database of a wvlet remote is an absolute path or a URI, not ${database}"
        )
    (database, url.substring(i + 1))

  /** The value of git configuration `key` for the repository git runs the helper in */
  def readGitConfig(key: String): Option[String] =
    val o = GitProcessCompat.run(Seq("config", "--get", key), None, Array.emptyByteArray)
    Option.when(o.exitCode == 0)(o.text.trim).filter(_.nonEmpty)

  /** The hidden command `git-remote-wvlet` runs, which `wvlet --help` doesn't list */
  val Command = "git-remote-helper"

  /** Whether `args` run the remote helper */
  def isInvocation(args: Array[String]): Boolean = args.headOption.contains(Command)

  /** `wvlet git-remote-helper <remote> <url>`: answers git on this process's standard streams */
  def main(args: Array[String]): Unit =
    args.toSeq match
      case Seq(remote, url) =>
        val gitDir = sys
          .env
          .getOrElse(
            "GIT_DIR",
            throw StatusCode
              .INVALID_ARGUMENT
              .newException("git-remote-wvlet runs from git, which sets GIT_DIR")
          )
        val (in, out) = GitProcessCompat.protocolStreams()
        GitRemoteHelper(remote, url, gitDir, in, out, WvletWorkspaceCommand.openDatabase).run()
      case _ =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException("usage: git-remote-wvlet <remote> <url> (git runs it for wvlet:: URLs)")

end GitRemoteHelper
