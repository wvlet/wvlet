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

import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import scala.collection.mutable
import scala.util.Random

/** Git objects, streams, and trailers checked against the `git` binary */
class GitOracleTest extends UniTest:
  private def utf8(s: String) = s.getBytes(StandardCharsets.UTF_8)

  private val hasGit =
    try
      ProcessBuilder("git", "--version").start().waitFor() == 0
    catch
      case _: java.io.IOException =>
        false

  private def tempDir(name: String): Path =
    val root = Paths.get("target").toAbsolutePath
    Files.createDirectories(root)
    Files.createTempDirectory(root, name)

  /** Run git in `dir` with `stdin`, isolated from the user's config; returns stdout */
  private def git(dir: Path, args: String*): Array[Byte] = gitIn(dir, Array.emptyByteArray)(args*)

  private def gitIn(dir: Path, stdin: Array[Byte], env: Map[String, String] = Map.empty)(
      args: String*
  ): Array[Byte] =
    if !hasGit then
      skip("git is not available")
    val pb   = ProcessBuilder(("git" +: args)*).directory(dir.toFile)
    val penv = pb.environment()
    penv.put("GIT_CONFIG_NOSYSTEM", "1")
    penv.put("GIT_CONFIG_GLOBAL", "/dev/null")
    penv.put("GIT_AUTHOR_NAME", "Ann Author")
    penv.put("GIT_AUTHOR_EMAIL", "ann@example.com")
    penv.put("GIT_COMMITTER_NAME", "Carl Committer")
    penv.put("GIT_COMMITTER_EMAIL", "carl@example.com")
    env.foreach((k, v) => pb.environment().put(k, v))
    val p      = pb.start()
    val writer = Thread(() =>
      val out = p.getOutputStream
      out.write(stdin)
      out.close()
    )
    writer.start()
    var stderr = Array.emptyByteArray
    val err    = Thread(() => stderr = p.getErrorStream.readAllBytes())
    err.start()
    val result = p.getInputStream.readAllBytes()
    writer.join()
    err.join()
    val rc = p.waitFor()
    if rc != 0 then
      fail(
        s"git ${args.mkString(" ")} exited with ${rc}: ${String(stderr, StandardCharsets.UTF_8)}"
      )
    result

  end gitIn

  private def text(b: Array[Byte]): String = String(b, StandardCharsets.UTF_8).trim

  private def gitText(dir: Path, args: String*): String = text(git(dir, args*))

  private lazy val repo: Path =
    val d = tempDir("git-oracle")
    git(d, "init", "-q", "--bare", "-b", "main")
    d

  test("hash blobs as git hash-object") {
    val rnd      = Random(42)
    val contents = Seq(
      Array.emptyByteArray,
      utf8("hello\n"),
      utf8("日本語 text without newline"),
      Array.fill(200000)(rnd.nextInt().toByte)
    )
    contents.foreach { c =>
      val expected = text(gitIn(repo, c)("hash-object", "--stdin"))
      GitObjects.blobSha(c).hex shouldBe expected
      GitObjects
        .blobSha(c.length.toLong) { feed =>
          c.grouped(777).foreach(piece => feed(piece, 0, piece.length))
        }
        .hex shouldBe expected
    }
  }

  test("hash trees in git's entry order as git mktree") {
    val blob    = GitObjects.blobSha(utf8("x"))
    val sub     = GitObjects.treeSha(Seq(GitTreeEntry("f", GitMode.File, blob)))
    val entries = Seq(
      GitTreeEntry("foo", GitMode.Tree, sub),
      GitTreeEntry("foo.txt", GitMode.File, blob),
      GitTreeEntry("foo-bar", GitMode.File, blob),
      GitTreeEntry("foo0", GitMode.Tree, sub),
      GitTreeEntry("Zed", GitMode.File, blob),
      GitTreeEntry("é.txt", GitMode.File, blob),
      GitTreeEntry("a b", GitMode.File, blob),
      GitTreeEntry("run.sh", GitMode.Executable, blob),
      GitTreeEntry("link", GitMode.Symlink, blob)
    )
    val input =
      entries
        .map { e =>
          val kind =
            if e.mode.isTree then
              "tree"
            else
              "blob"
          val mode =
            if e.mode.isTree then
              "040000"
            else
              e.mode.octal
          s"${mode} ${kind} ${e.sha}\t${e.name}\n"
        }
        .mkString
    GitObjects.treeSha(entries.reverse).hex shouldBe
      text(gitIn(repo, utf8(input))("mktree", "--missing"))
    GitObjects.treeSha(Nil) shouldBe GitSha.emptyTree
  }

  test("hash commits as git commit-tree") {
    val tree   = GitObjects.buildTree(Seq(("a/b.txt", GitMode.File, GitObjects.blobSha(utf8("b")))))
    val author = GitIdent("Ann Author", "ann@example.com", 1700000000L, "+0900")
    val comm   = GitIdent("Carl Committer", "carl@example.com", 1700000123L, "-0530")
    writeTree(Seq(("a/b.txt", GitMode.File, utf8("b")))) shouldBe tree
    val env = Map(
      "GIT_AUTHOR_NAME"     -> author.name,
      "GIT_AUTHOR_EMAIL"    -> author.email,
      "GIT_AUTHOR_DATE"     -> s"@${author.epochSeconds} ${author.tz}",
      "GIT_COMMITTER_NAME"  -> comm.name,
      "GIT_COMMITTER_EMAIL" -> comm.email,
      "GIT_COMMITTER_DATE"  -> s"@${comm.epochSeconds} ${comm.tz}"
    )
    def commit(parents: Seq[GitSha], message: String): GitSha =
      val sha = text(
        gitIn(repo, utf8(message), env)(
          (Seq("commit-tree", tree.hex) ++ parents.flatMap(p => Seq("-p", p.hex)))*
        )
      )
      GitObjects.commitSha(GitCommit(tree, parents, author, comm, message)).hex shouldBe sha
      GitSha(sha)
    val root = commit(Nil, "Subject line\n\nBody with 日本語\n")
    val next = commit(Seq(root), "No trailing newline")
    commit(Seq(next, root), "Merge\n")
  }

  /** Write blobs and trees of `files` into the repository; returns the root tree */
  private def writeTree(files: Seq[(String, GitMode, Array[Byte])]): GitSha =
    files.foreach { (path, mode, content) =>
      gitIn(repo, content)("hash-object", "-w", "--stdin")
    }
    GitObjects.buildTree(
      files.map((p, m, c) => (p, m, GitObjects.blobSha(c))),
      (sha, body) =>
        text(gitIn(repo, body)("hash-object", "-w", "-t", "tree", "--stdin")) shouldBe sha.hex
    )

  // The files of each commit, by mark, as fast-import builds them
  private type Files = Map[String, (GitMode, GitSha)]

  private def applyChanges(
      base: Files,
      changes: Seq[GitFileChange],
      blobs: collection.Map[Int, GitSha]
  ): Files =
    def under(files: Files, p: String) =
      files.keys.filter(k => k == p || k.startsWith(s"${p}/")).toSeq
    changes.foldLeft(base) { (files, c) =>
      c match
        case GitFileChange.Modify(mode, data, path) =>
          val sha =
            data match
              case GitDataRef.Inline(bytes) =>
                GitObjects.blobSha(bytes)
              case GitDataRef.Mark(id) =>
                blobs(id)
              case GitDataRef.Object(sha) =>
                sha
          files -- under(files, path) + (path -> (mode, sha))
        case GitFileChange.Delete(path) =>
          files -- under(files, path)
        case GitFileChange.Rename(from, to) =>
          val moved = under(files, from).map(k => to + k.drop(from.length) -> files(k))
          files -- under(files, from) -- under(files, to) ++ moved
        case GitFileChange.Copy(from, to) =>
          val copied = under(files, from).map(k => to + k.drop(from.length) -> files(k))
          files -- under(files, to) ++ copied
        case GitFileChange.DeleteAll =>
          Map.empty
    }

  end applyChanges

  /**
    * The commit id of each commit in `cmds`, computed from the stream alone; checks blobs and
    * commits that carry an original-oid against it
    */
  private def replay(cmds: Seq[GitStreamCommand]): Map[Int, GitSha] =
    val blobs                                     = mutable.Map.empty[Int, GitSha]
    val commits                                   = mutable.Map.empty[Int, (GitSha, Files)]
    val branches                                  = mutable.Map.empty[String, (GitSha, Files)]
    def resolve(r: GitCommitRef): (GitSha, Files) =
      r match
        case GitCommitRef.Mark(id) =>
          commits(id)
        case GitCommitRef.Ref(name) =>
          branches(name)
        case GitCommitRef.Object(sha) =>
          fail(s"No files known for ${sha}")
    cmds.foreach {
      case GitStreamCommand.Blob(mark, oid, data) =>
        val sha = GitObjects.blobSha(data)
        oid.foreach(_ shouldBe sha)
        mark.foreach(blobs(_) = sha)
      case c: GitStreamCommand.Commit =>
        val parent  = c.from.map(resolve).orElse(branches.get(c.ref))
        val parents = parent.map(_._1).toSeq ++ c.merges.map(m => resolve(m)._1)
        val files   = applyChanges(parent.map(_._2).getOrElse(Map.empty), c.changes, blobs)
        val tree    = GitObjects.buildTree(
          files.map { case (p, (m, s)) =>
            (p, m, s)
          }
        )
        val sha = GitObjects.commitSha(
          GitCommit(tree, parents, c.author.getOrElse(c.committer), c.committer, c.message)
        )
        c.originalOid.foreach(_ shouldBe sha)
        c.mark.foreach(commits(_) = (sha, files))
        branches(c.ref) = (sha, files)
      case GitStreamCommand.Reset(ref, from) =>
        from match
          case Some(f) =>
            branches(ref) = resolve(f)
          case None =>
            branches -= ref
      case _ =>
    }
    commits.view.mapValues(_._1).toMap

  end replay

  private def readMarks(file: Path): Map[Int, GitSha] =
    Files
      .readAllLines(file)
      .toArray(Array.empty[String])
      .toSeq
      .map { l =>
        val Array(m, sha) = l.split(' ')
        GitStream.markId(m) -> GitSha(sha)
      }
      .toMap

  test("write a fast-import stream git imports to the same commit ids") {
    val ann    = GitIdent("Ann Author", "ann@example.com", 1700000000L, "+0900")
    val carl   = GitIdent("Carl Committer", "carl@example.com", 1700000100L, "+0000")
    val stream = Seq(
      GitStreamCommand.Feature("done"),
      GitStreamCommand.Blob(Some(1), None, utf8("shared blob\n")),
      GitStreamCommand.Commit(
        "refs/heads/main",
        Some(2),
        None,
        Some(ann),
        carl,
        "First\n\nGit-Commit: 0123456789012345678901234567890123456789\n",
        None,
        Nil,
        Seq(
          GitFileChange.Modify(GitMode.File, GitDataRef.Mark(1), "src/a.txt"),
          GitFileChange.Modify(
            GitMode.Executable,
            GitDataRef.Inline(utf8("#!/bin/sh\n")),
            "run.sh"
          ),
          GitFileChange.Modify(GitMode.File, GitDataRef.Inline(utf8("q")), "with \"quote\".txt"),
          GitFileChange.Modify(GitMode.File, GitDataRef.Inline(utf8("s")), "dir with space/f"),
          GitFileChange.Modify(GitMode.File, GitDataRef.Inline(Array.emptyByteArray), "日本.txt")
        )
      ),
      GitStreamCommand.Commit(
        "refs/heads/main",
        Some(3),
        None,
        None,
        carl,
        "Second without trailing newline",
        Some(GitCommitRef.Mark(2)),
        Nil,
        Seq(
          GitFileChange.Rename("dir with space", "moved dir"),
          GitFileChange.Copy("src/a.txt", "src/b.txt"),
          GitFileChange.Delete("run.sh"),
          GitFileChange.Modify(GitMode.File, GitDataRef.Mark(1), "src/c/d/e.txt")
        )
      ),
      GitStreamCommand.Reset("refs/heads/side", Some(GitCommitRef.Mark(2))),
      GitStreamCommand.Commit(
        "refs/heads/side",
        Some(4),
        None,
        Some(ann),
        carl,
        "Side\n",
        None,
        Nil,
        Seq(GitFileChange.Modify(GitMode.File, GitDataRef.Inline(utf8("side")), "side.txt"))
      ),
      GitStreamCommand.Commit(
        "refs/heads/main",
        Some(5),
        None,
        Some(ann),
        carl,
        "Merge side\n",
        Some(GitCommitRef.Mark(3)),
        Seq(GitCommitRef.Mark(4)),
        Seq(GitFileChange.Modify(GitMode.File, GitDataRef.Mark(1), "side.txt"))
      ),
      GitStreamCommand.Commit(
        "refs/heads/fresh",
        Some(6),
        None,
        Some(ann),
        carl,
        "Replace everything\n",
        Some(GitCommitRef.Mark(5)),
        Nil,
        Seq(
          GitFileChange.DeleteAll,
          GitFileChange.Modify(GitMode.File, GitDataRef.Inline(utf8("only")), "only.txt")
        )
      ),
      GitStreamCommand.Done
    )
    val bytes = GitFastImport.toBytes(stream)
    // The writer's stream parses back to itself
    normalize(GitFastExport.parse(bytes)) shouldBe normalize(stream)

    val dir = tempDir("git-fast-import")
    git(dir, "init", "-q", "--bare", "-b", "main")
    val marks = dir.resolve("marks")
    gitIn(dir, bytes)("fast-import", "--quiet", s"--export-marks=${marks}")
    val ours = replay(stream)
    val gits = readMarks(marks)
    Seq(2, 3, 4, 5, 6).foreach(m => ours(m) shouldBe gits(m))
    git(dir, "fsck", "--strict")
  }

  /** Commands with byte arrays as sequences, so they compare by content */
  private def normalize(cmds: Seq[GitStreamCommand]): Seq[Any] = cmds.map {
    case b: GitStreamCommand.Blob =>
      b.copy(data = Array.emptyByteArray) -> b.data.toSeq
    case c: GitStreamCommand.Commit =>
      c.copy(changes = Nil) ->
        c.changes
          .map {
            case GitFileChange.Modify(m, GitDataRef.Inline(b), p) =>
              (m, b.toSeq, p)
            case other =>
              other
          }
    case other =>
      other
  }

  /** A repository with renames, copies, deletes, a merge, a tag, and unusual names */
  private def sampleRepo(): Path =
    val dir = tempDir("git-fast-export")
    git(dir, "init", "-q", "-b", "main")
    def write(path: String, content: String): Unit =
      val p = dir.resolve(path)
      Files.createDirectories(p.getParent)
      Files.write(p, utf8(content))
    def commit(msg: String, date: Long): Unit =
      git(dir, "add", "-A")
      git(
        dir,
        "-c",
        "core.quotePath=true",
        "commit",
        "-q",
        "--allow-empty",
        "--cleanup=verbatim",
        s"--date=@${date} +0900",
        "-m",
        msg
      )
    write("README.md", "# Sample\n")
    write("src/main.scala", "object Main\n" * 20)
    write("dir with space/a \"quoted\" name.txt", "q\n")
    write("日本語/ファイル.txt", "こんにちは\n")
    write("tabs\tand\\slash.txt", "t\n")
    write("empty.txt", "")
    commit("Initial commit\n\nWith a body.\n", 1700000000L)
    dir.resolve("src/main.scala").toFile.setExecutable(true)
    write("src/other.scala", "object Main\n" * 20)
    Files.delete(dir.resolve("README.md"))
    commit("Copy and drop", 1700000100L)
    git(dir, "mv", "src", "lib")
    commit("Move src to lib\n\nWvlet-Changeset: db1/br1@12.0\n", 1700000200L)
    git(dir, "switch", "-q", "-c", "side")
    write("side.txt", "side\n")
    commit("Side work\n", 1700000300L)
    git(dir, "switch", "-q", "main")
    write("main.txt", "main\n")
    commit("Main work\n", 1700000400L)
    git(dir, "merge", "-q", "--no-ff", "-m", "Merge side", "side")
    git(dir, "tag", "-a", "v1", "-m", "Version 1")
    dir

  end sampleRepo

  test("parse git fast-export and recompute every commit id") {
    val dir = sampleRepo()
    Seq(Seq(), Seq("-M", "-C", "--find-copies-harder")).foreach { flags =>
      val bytes = git(
        dir,
        (Seq("fast-export", "--all", "--show-original-ids", "--use-done-feature") ++ flags)*
      )
      val cmds    = GitFastExport.parse(bytes)
      val commits = cmds.collect { case c: GitStreamCommand.Commit =>
        c
      }
      commits.size shouldBe 6
      if flags.nonEmpty then
        commits.exists(_.changes.exists(_.isInstanceOf[GitFileChange.Rename])) shouldBe true
      cmds.last shouldBe GitStreamCommand.Done
      // replay checks every original-oid against the recomputed id
      replay(cmds).size shouldBe 6
      val tag =
        cmds
          .collectFirst { case t: GitStreamCommand.Tag =>
            t
          }
          .get
      tag.name shouldBe "v1"
      tag.message shouldBe "Version 1\n"
      val head = gitText(dir, "rev-parse", "main")
      commits.filter(_.ref == "refs/heads/main").last.originalOid.map(_.hex) shouldBe Some(head)
      GitTrailers.changeset(commits.find(_.message.startsWith("Move")).get.message) shouldBe
        Some(GitChangesetTrailer("db1", "br1", 12, 0))

      // Our writer's copy of the stream imports to the same ids
      val copy = tempDir("git-reimport")
      git(copy, "init", "-q", "--bare", "-b", "main")
      gitIn(copy, GitFastImport.toBytes(cmds))("fast-import", "--quiet")
      gitText(copy, "rev-parse", "main") shouldBe head
    }
  }

  test("parse a fast-export stream read lazily in small pieces") {
    val dir   = sampleRepo()
    val bytes = git(dir, "fast-export", "--all")
    val slow  =
      new java.io.InputStream:
        private val in                                         = java.io.ByteArrayInputStream(bytes)
        override def read(): Int                               = in.read()
        override def read(b: Array[Byte], o: Int, l: Int): Int = in.read(b, o, math.min(l, 3))
    normalize(GitFastExport.parse(slow).toSeq) shouldBe normalize(GitFastExport.parse(bytes))
  }

  test("record the shared fast-export fixture as git writes it") {
    val dir = tempDir("git-fixture")
    git(dir, "init", "-q", "-b", "main")
    def commit(msg: String, author: String, committer: String): Unit =
      git(dir, "add", "-A")
      gitIn(
        dir,
        Array.emptyByteArray,
        Map("GIT_AUTHOR_DATE" -> author, "GIT_COMMITTER_DATE" -> committer)
      )("commit", "-q", "-m", msg)
    Files.write(dir.resolve("a.txt"), utf8("hello\n"))
    Files.createDirectories(dir.resolve("dir"))
    Files.write(dir.resolve("dir/b.txt"), utf8("x"))
    Files.write(dir.resolve("run.sh"), utf8("#!/bin/sh\n"))
    dir.resolve("run.sh").toFile.setExecutable(true)
    commit("First", "@1700000000 +0900", "@1700000060 +0000")
    Files.write(dir.resolve("a.txt"), utf8("hello again\n"))
    Files.delete(dir.resolve("dir/b.txt"))
    commit("Second\n\nWvlet-Changeset: 01db/01br@3.1", "@1700000100 -0530", "@1700000160 +0000")
    String(
      git(dir, "fast-export", "--all", "--show-original-ids", "--use-done-feature"),
      StandardCharsets.UTF_8
    ) shouldBe GitStreamFixtures.exportStream
    gitText(dir, "rev-parse", "main~1^{tree}") shouldBe GitStreamFixtures.firstTree
    gitText(dir, "rev-parse", "main^{tree}") shouldBe GitStreamFixtures.secondTree
    GitStreamFixtures
      .appended
      .foreach { (m, expected) =>
        String(
          gitIn(dir, utf8(m))(
            "interpret-trailers",
            "--trailer",
            s"Git-Commit: ${GitStreamFixtures.trailerSha}"
          ),
          StandardCharsets.UTF_8
        ) shouldBe expected
      }
  }

  test("read delimited data as git fast-import does") {
    val stream = GitStreamFixtures.delimitedStream
    val dir    = tempDir("git-delimited")
    git(dir, "init", "-q", "--bare", "-b", "main")
    gitIn(dir, utf8(stream))("fast-import", "--quiet")
    val cmds = GitFastExport.parse(utf8(stream))
    val blob =
      cmds
        .collectFirst { case b: GitStreamCommand.Blob =>
          b
        }
        .get
    blob.data.toSeq shouldBe git(dir, "cat-file", "blob", "main:f.txt").toSeq
    val commit =
      cmds
        .collectFirst { case c: GitStreamCommand.Commit =>
          c
        }
        .get
    val raw = String(git(dir, "cat-file", "commit", "main"), StandardCharsets.UTF_8)
    raw.substring(raw.indexOf("\n\n") + 2) shouldBe commit.message
    GitStreamFixtures.delimitedBlob shouldBe String(blob.data, StandardCharsets.UTF_8)
    GitStreamFixtures.delimitedMessage shouldBe commit.message
  }

  test("append trailers as git interpret-trailers") {
    val messages = Seq(
      "",
      "subj",
      "subj\n",
      "subj\n\n",
      "subj\n\n\n",
      "subj\n\nbody\n",
      "subj\n\nbody\n\nA: b\n",
      "subj\n\nA: b\n\n\n",
      "subj\n\nA: b\n  continued\n",
      "A: b\n",
      "subj\n\nbody\nSigned-off-by: x\nmore text\nmore\n",
      "subj\n\nbody\nSigned-off-by: x\nmore text\nmore\nthan a quarter\n",
      "subj\n\nGit-Commit: 0123456789012345678901234567890123456789\n",
      "subj\n\nGit-Commit: 0123456789012345678901234567890123456789\nX: y\n",
      "subj\n# comment\n\nA: b\n# trailing comment\n",
      "subj\n\nnot: a trailer because\nof this line\n",
      "subj\n\nhttp://example.com: a url\n"
    )
    val trailer = "Git-Commit" -> "0123456789012345678901234567890123456789"
    messages.foreach { m =>
      val expected = String(
        gitIn(repo, utf8(m))("interpret-trailers", "--trailer", s"${trailer._1}: ${trailer._2}"),
        StandardCharsets.UTF_8
      )
      // git rewrites `http://...: x` as the trailer `http: //...: x`; we keep lines as they are
      if !m.contains("http://") then
        GitTrailers.append(m, Seq(trailer)) shouldBe expected
      val parsed = String(
        gitIn(repo, utf8(m))("interpret-trailers", "--parse"),
        StandardCharsets.UTF_8
      )
      GitTrailers.parse(m).map((k, v) => s"${k}: ${v}\n").mkString shouldBe parsed
    }
  }

end GitOracleTest
