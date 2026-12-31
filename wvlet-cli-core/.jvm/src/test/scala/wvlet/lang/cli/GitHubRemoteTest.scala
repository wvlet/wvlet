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
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.LogChangesets
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.LogWorkspaces.Upload
import wvlet.lang.engine.catalog.lstore.git.*
import wvlet.lang.engine.expr.Encoding
import wvlet.uni.http.*
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import scala.collection.mutable

/**
  * Rounds of [[GitSync]] over [[GitHubRemote]] against [[FakeGitHub]], a local server of the Git
  * Database and LFS batch APIs backed by a bare repository, with git as the oracle: an API export
  * writes the same commits a [[LocalGitRemote]] export does
  */
class GitHubRemoteTest extends UniTest:
  private val root  = File(s"target/github-remote-test/${System.nanoTime()}").getAbsoluteFile
  private val token = "test-token-0123456789"

  private def text(b: Array[Byte]): String = String(b, StandardCharsets.UTF_8)

  private def git(dir: File, args: String*): String =
    val o = GitProcessCompat.run(
      Seq(
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@example.com",
        "-c",
        "init.defaultBranch=main",
        // Not the signing or the hooks of the developer's own configuration
        "-c",
        "commit.gpgsign=false",
        "-c",
        "core.hooksPath=/dev/null",
        // The oracle must see LFS pointers as committed, even where git-lfs is installed (CI)
        "-c",
        "filter.lfs.process=",
        "-c",
        "filter.lfs.smudge=",
        "-c",
        "filter.lfs.clean=",
        "-c",
        "filter.lfs.required=false"
      ) ++ args,
      Some(dir.getPath),
      Array.emptyByteArray
    )
    if o.exitCode != 0 then
      throw IllegalStateException(s"git ${args.mkString(" ")}: ${o.stderr}")
    o.text.trim

  end git

  // A bare repository served by a fake GitHub, and a work tree that pushes to it with git
  private class Repo(name: String):
    val bare = File(root, s"${name}.git")
    val work = File(root, name)
    bare.mkdirs()
    work.mkdirs()
    git(bare, "init", "--bare", "-q")
    git(work, "init", "-q")
    git(work, "remote", "add", "origin", bare.getPath)
    val server = FakeGitHub(bare, token)

    def write(path: String, content: String): Unit = writeBytes(
      path,
      content.getBytes(StandardCharsets.UTF_8)
    )

    def writeBytes(path: String, content: Array[Byte]): Unit =
      val f = File(work, path)
      f.getParentFile.mkdirs()
      Files.write(f.toPath, content)

    def commit(message: String): String =
      git(work, "add", "-A")
      git(work, "commit", "-q", "--allow-empty", "-m", message)
      git(work, "rev-parse", "HEAD")

    def push(): Unit = git(work, "push", "-q", "-f", "origin", "HEAD:refs/heads/main")

    def pull(): Unit =
      git(work, "fetch", "-q", "origin")
      git(work, "reset", "-q", "--hard", "origin/main")

    def tip: String        = git(bare, "rev-parse", "main")
    def chain: Seq[String] = git(bare, "rev-list", "--first-parent", "main").linesIterator.toSeq
    def tree(c: String): String         = git(bare, "rev-parse", s"${c}^{tree}")
    def show(path: String): Array[Byte] =
      GitProcessCompat
        .run(Seq("-C", bare.getPath, "show", s"main:${path}"), None, Array.emptyByteArray)
        .stdout

    def pacing: GitHubPacing = GitHubPacing().withWriteIntervalMillis(0).withMaxRetries(3)

    def api(p: GitHubPacing = pacing): GitRemote = GitSyncTransport.remote(
      server.repoUrl,
      GitSyncTransport.Via.Api,
      Some(server.apiUrl),
      Some(token),
      IOPath.parse(File(root, "mirrors").getPath),
      p
    )

    // The bare repository through git, named by the API remote's URL, so both share sync rows
    def local: GitRemote =
      new GitRemote:
        private val r   = LocalGitRemote(bare.getPath, IOPath.parse(File(root, "mirrors").getPath))
        def url: String = server.repoUrl
        def readRef(branch: String): Option[GitSha]          = r.readRef(branch)
        def firstParents(tip: GitSha): Iterator[GitLogEntry] = r.firstParents(tip)
        def fetch(after: Option[GitSha], tip: GitSha)        = r.fetch(after, tip)
        def readBlob(sha: GitSha): Array[Byte]               = r.readBlob(sha)
        def files(sha: GitSha)                               = r.files(sha)
        def push(b: String, c: Seq[GitStreamCommand], m: Int, e: Option[GitSha]): GitPushResult = r
          .push(b, c, m, e)

    def lfs: Option[GitLfs] = GitSyncTransport.lfs(server.repoUrl, None, Some(token), gitHub = true)

    /** A copy of this repository as it is now, for an export through git to compare with */
    def cloneTo(name: String): File =
      val b = File(root, s"${name}.git")
      git(root, "clone", "-q", "--bare", bare.getPath, b.getPath)
      b

  end Repo

  private class Db:
    val path = File(root, s"db-${System.nanoTime()}").getPath
    LogWarehouse(path)
    on("main").createWorkspace(
      "src",
      Map("workspace.main_commits" -> "merges"),
      ifNotExists = false
    )

    def on(branch: String): LogWarehouse =
      val w = new LogWarehouse(path, LogWarehouse.open(path))
      if branch != "main" then
        w.useBranch(branch)
      w

    def sync(
        remote: GitRemote,
        options: GitSync.Options = GitSync.Options(),
        lfs: Option[GitLfs] = None
    ): GitSync.Result = GitSync(on("main"), "src", remote, options, lfs).round()

    def agent(message: String, files: (String, Array[Byte])*): Unit =
      val m = on("main")
      if !m.catalog.branches.exists(_.name == "agent") then
        m.catalog.createBranch("agent")
      val a = on("agent")
      a.mergeBranch("main")
      a.putFiles("src", files.map((p, b) => Upload(p, b)), Some(message))
      m.mergeBranch("agent", None, Some(s"Merge ${message}"))

    def remove(message: String, paths: String*): Unit =
      val a = on("agent")
      a.mergeBranch("main")
      a.removeFiles("src", paths, Some(message))
      on("main").mergeBranch("agent", None, Some(s"Merge ${message}"))

    def files: Map[String, Array[Byte]] =
      val w    = on("main")
      val head = w.catalog.head
      w.catalog
        .latest
        .entries(w.workspaceIdAt("src", head).get)
        .map((p, _) => p -> w.readFile("src", p, head)._2)
        .toMap

    def texts: Map[String, String] = files.map((p, b) => p -> text(b))

    def syncRows: Seq[String] =
      val w = on("main")
      w.tableAtVersion("src$git", w.catalog.head, "git")
        .scan(ScanSpec())
        .flatMap(b =>
          (0 until b.size).map(r =>
            (0 until 11).map(c => String.valueOf(b.column(c).get(r))).mkString(" ")
          )
        )
        .toSeq

    def importedCommits: Seq[String] =
      val c = on(GitSync.importBranchOf("main")).catalog
      LogChangesets.read(c, 0, c.head).flatMap(_.message).flatMap(GitTrailers.gitCommit).map(_.hex)

  end Db

  private def bytes(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)

  // A history with adds, edits, deletes, an executable, a rename, nested folders, and a merge
  private def history(repo: Repo): Seq[String] =
    repo.write("README.md", "# Project\n")
    repo.write("src/a.wv", "from t\n")
    val c1 = repo.commit("Start")
    repo.write("src/a.wv", "from t\nwhere x > 1\n")
    repo.write("docs/guide/intro.md", "Intro\n")
    val c2 = repo.commit("Add a guide\n\nWith a body line.")
    Files.write(File(repo.work, "run.sh").toPath, "#!/bin/sh\necho hi\n".getBytes)
    File(repo.work, "run.sh").setExecutable(true)
    val c3 = repo.commit("Add a script")
    git(repo.work, "mv", "docs/guide/intro.md", "docs/intro.md")
    File(repo.work, "README.md").delete()
    val c4 = repo.commit("Move the guide")
    git(repo.work, "checkout", "-q", "-b", "side")
    repo.write("src/b.wv", "from u\n")
    repo.commit("Side work")
    git(repo.work, "checkout", "-q", "main")
    repo.write("src/a.wv", "from t\nwhere x > 2\n")
    val c5 = repo.commit("Edit on main")
    git(repo.work, "merge", "-q", "--no-ff", "-m", "Merge side", "side")
    Seq(c1, c2, c3, c4, c5, git(repo.work, "rev-parse", "HEAD"))

  test("should import through the API what git imports") {
    val a = Repo("import")
    a.server
      .serve {
        val commits = history(a)
        a.push()
        val viaApi = Db()
        val viaGit = Db()
        // Recursive tree reads come back truncated, so the client walks trees level by level
        a.server.truncateTrees = true
        val r = viaApi.sync(a.api())
        r.imported.map(_.hex) shouldBe commits
        viaGit.sync(a.local)
        viaApi.texts shouldBe viaGit.texts
        viaApi.texts("src/b.wv") shouldBe "from u\n"
        viaApi.importedCommits shouldBe viaGit.importedCommits
        viaApi.sync(a.api()).imported shouldBe Nil
      }
  }

  test("should export through the API the commits git writes, uploading only new blobs") {
    val a = Repo("export")
    a.server
      .serve {
        a.write("README.md", "# Project\n")
        a.write("keep/same.md", "unchanged\n")
        a.commit("Start")
        a.push()
        val db = Db()
        db.sync(a.api()).imported.size shouldBe 1
        val before = a.cloneTo("export-oracle")

        db.agent("Add files", "src/a.wv" -> bytes("from t\n"), "docs/x/y.md" -> bytes("deep\n"))
        db.agent(
          "Edit and copy",
          "src/a.wv" -> bytes("from t\nwhere y\n"),
          "copy.md"  -> bytes("unchanged\n")
        )
        db.remove("Remove the readme", "README.md")
        val writesBefore = a.server.writes.size
        val r            = db.sync(a.api())
        r.exported.size shouldBe 3
        a.chain.take(3) shouldBe r.exported.reverse.map(_.hex)
        git(a.bare, "fsck", "--strict")
        text(a.show("src/a.wv")) shouldBe "from t\nwhere y\n"
        // copy.md holds a blob the remote has: 3 new blobs (2 adds, 1 edit), 3 trees, 3 commits, 1 ref
        (a.server.writes.size - writesBefore) shouldBe 10

        // The oracle: the same export through git, from the same starting point
        val oracle = LocalGitRemote(before.getPath, IOPath.parse(File(root, "mirrors").getPath))
        val asApi  =
          new GitRemote:
            def url: String                                      = a.server.repoUrl
            def readRef(branch: String): Option[GitSha]          = oracle.readRef(branch)
            def firstParents(tip: GitSha): Iterator[GitLogEntry] = oracle.firstParents(tip)
            def fetch(after: Option[GitSha], tip: GitSha)        = oracle.fetch(after, tip)
            def readBlob(sha: GitSha): Array[Byte]               = oracle.readBlob(sha)
            def files(sha: GitSha)                               = oracle.files(sha)
            def push(
                br: String,
                c: Seq[GitStreamCommand],
                m: Int,
                e: Option[GitSha]
            ): GitPushResult = oracle.push(br, c, m, e)
        db.sync(asApi).exported shouldBe r.exported
        git(before, "rev-parse", "main") shouldBe a.tip
        db.sync(a.api()).exported shouldBe Nil
      }
  }

  test("should pace writes and wait out secondary rate limits") {
    val a = Repo("pacing")
    a.server
      .serve {
        a.write("a.md", "one\n")
        a.commit("First")
        a.push()
        val db = Db()
        db.sync(a.api())
        db.agent(
          "Three files",
          "b.md" -> bytes("b\n"),
          "c.md" -> bytes("c\n"),
          "d.md" -> bytes("d\n")
        )
        a.server.writes.clear()
        a.server.throttle.set(2)
        a.server.secondaryLimit.set(1)
        val paced = a.pacing.withWriteIntervalMillis(200).withDefaultWaitMillis(100)
        val api   = a.api(paced)
        val r     = db.sync(api)
        r.exported.size shouldBe 1
        a.server.limited.get() shouldBe 3
        text(a.show("d.md")) shouldBe "d\n"

        db.agent("Two files", "e.md" -> bytes("e\n"), "f.md" -> bytes("f\n"))
        a.server.writes.clear()
        val start = System.currentTimeMillis()
        db.sync(api).exported.size shouldBe 1
        // The nth write is sent at least n intervals after the start; the time between two arrivals
        // can be shorter when the first is slow to arrive
        val times = a.server.writes.toSeq
        times.size > 1 shouldBe true
        times.zipWithIndex.foreach((t, i) => (t - start >= i * 200L) shouldBe true)
      }
  }

  test("should report a moved remote as a conflict, then import and export again") {
    val a = Repo("moved")
    a.server
      .serve {
        a.write("a.md", "one\n")
        a.commit("First")
        a.push()
        val db = Db()
        db.sync(a.api())
        val remote = a.api()
        val tip    = remote.readRef("main")
        // A stale expected value is refused before any write
        a.pull()
        a.write("b.md", "human\n")
        val human = a.commit("Human")
        a.push()
        remote.push(
          "main",
          Seq(
            GitStreamCommand.Commit(
              "refs/x",
              Some(1),
              None,
              None,
              GitIdent.at("W", "w@x", 0),
              "m\n",
              tip.map(GitCommitRef.Object(_)),
              Nil,
              Nil
            )
          ),
          1,
          tip
        ) match
          case GitPushResult.Rejected(reason) =>
            reason shouldContain "fetch first"
          case other =>
            fail(s"Expected a rejection: ${other}")
        db.sync(a.api()).imported.map(_.hex) shouldBe Seq(human)

        // A push that lands between the check and the ref update: the update isn't a fast-forward
        db.agent("Agent edit", "c.md" -> bytes("agent\n"))
        a.pull()
        a.write("d.md", "racer\n")
        git(a.work, "add", "-A")
        git(a.work, "commit", "-q", "-m", "Racer")
        var raced = false
        a.server.beforeRefUpdate =
          () =>
            if !raced then
              raced = true
              git(a.work, "push", "-q", "origin", "HEAD:refs/heads/main")
        val r = db.sync(a.api())
        raced shouldBe true
        r.imported.size shouldBe 1
        // The agent's commit, then a merge commit with the racer's as its second parent
        r.exported.size shouldBe 2
        git(a.bare, "rev-list", "--parents", "-n", "1", "main").split(' ').size shouldBe 3
        db.texts shouldBe
          Map("a.md" -> "one\n", "b.md" -> "human\n", "c.md" -> "agent\n", "d.md" -> "racer\n")
        text(a.show("c.md")) shouldBe "agent\n"
      }
  }

  test("should fail with the API's message when it refuses to move an unmoved branch") {
    val a = Repo("protected")
    a.server
      .serve {
        a.write("a.md", "one\n")
        a.commit("First")
        a.push()
        val db = Db()
        db.sync(a.api())
        db.agent("Agent edit", "b.md" -> bytes("agent\n"))
        a.server.protectedBranch = true
        val e = intercept[WvletLangException](db.sync(a.api()))
        e.statusCode shouldBe StatusCode.PERMISSION_DENIED
        e.getMessage shouldContain "Changes must be made through a pull request"
        a.server.refUpdates.get() shouldBe 2
      }
  }

  test("should name a branch in URLs so that it isn't taken for another") {
    val a = Repo("branch-names")
    a.server
      .serve {
        a.write("a.md", "one\n")
        a.commit("First")
        git(a.work, "push", "-q", "origin", "HEAD:refs/heads/fix")
        a.write("b.md", "two\n")
        val second = a.commit("Second")
        git(a.work, "push", "-q", "origin", "HEAD:refs/heads/fix#12%41/x")
        a.api().readRef("fix#12%41/x").map(_.hex) shouldBe Some(second)
        a.api().readRef("fix#12") shouldBe None
      }
  }

  test("should refuse to write to an empty repository through the API") {
    val a = Repo("empty")
    a.server
      .serve {
        val db = Db()
        db.agent("Agent", "a.md" -> bytes("one\n"))
        val e  = intercept[WvletLangException](db.sync(a.api()))
        e.getMessage shouldContain "empty repository"
        e.getMessage shouldContain "--via git"
      }
  }

  test("should keep the token out of rows, messages, and the remote's URL") {
    val a = Repo("token")
    a.server
      .serve {
        a.write("a.md", "one\n")
        a.commit("First")
        a.push()
        val db = Db()
        db.sync(a.api())
        db.agent("Agent", "b.md" -> bytes("two\n"))
        db.sync(a.api())
        a.server.authorizations.contains(s"Bearer ${token}") shouldBe true
        db.syncRows.foreach(_.contains(token) shouldBe false)
        val wrong = GitSyncTransport.remote(
          a.server.repoUrl,
          GitSyncTransport.Via.Api,
          Some(a.server.apiUrl),
          Some("wrong-secret"),
          IOPath.parse(root.getPath)
        )
        val e = intercept[WvletLangException](wrong.readRef("main"))
        e.statusCode shouldBe StatusCode.UNAUTHENTICATED
        e.getMessage shouldNotContain "wrong-secret"
        val withUser = GitSyncTransport.remote(
          s"http://user:${token}@127.0.0.1/org/repo",
          GitSyncTransport.Via.Api,
          Some(a.server.apiUrl),
          Some(token),
          IOPath.parse(root.getPath)
        )
        withUser.url shouldNotContain token
      }
  }

  test("should send the headers of a request to its own host only, not to one it redirects to") {
    val seen = mutable.ArrayBuffer.empty[(String, Option[String], Option[String])]
    def serve[A](name: String, location: => Option[String])(f: Int => A): A = Http
      .server
      .withHost("127.0.0.1")
      .withPort(0)
      .withHandler { (r: Request) =>
        seen.synchronized(seen += ((name, r.header("Authorization"), r.header("Accept"))))
        location match
          case Some(l) if !r.path.startsWith("/end") =>
            Response(HttpStatus.ofCode(302)).setHeader("Location", l)
          case _ =>
            Response.ok.withTextContent("done")
      }
      .start(s => f(s.localPort))
    def send(port: Int): Unit =
      seen.clear()
      GitHubHttp(Some("own")).send(
        HttpMethod.GET,
        s"http://127.0.0.1:${port}/start",
        headers = Seq("authorization" -> "action", "Accept" -> "x/y"),
        authorize = false
      )
    serve("storage", None) { storage =>
      serve("first", Some(s"http://127.0.0.1:${storage}/file")) { first =>
        send(first)
        seen.toSeq shouldBe
          Seq(("first", Some("action"), Some("x/y")), ("storage", None, Some("x/y")))
      }
    }
    serve("first", Some("/end")) { first =>
      send(first)
      seen.map(_._2).toSeq shouldBe Seq(Some("action"), Some("action"))
    }
  }

  private val big   = Array.tabulate[Byte](5000)(i => (i % 251).toByte)
  private val other = Array.tabulate[Byte](6000)(i => (i % 13).toByte)
  // Files over 1 KB go to LFS
  private val small = GitSync.Options().withLfsThreshold(1024)

  test("should round-trip LFS files over the threshold through the API") {
    val a = Repo("lfs")
    a.server
      .serve {
        a.write(".gitattributes", "*.bin filter=lfs diff=lfs merge=lfs -text\n")
        a.commit("Track bin files")
        a.push()
        val db = Db()
        db.sync(a.api(), small, a.lfs)
        db.agent(
          "Large files",
          "data/big.bin" -> big,
          "small.bin"    -> bytes("tiny\n"),
          "data/big.dat" -> big
        )
        val r = db.sync(a.api(), small, a.lfs)
        r.exported.size shouldBe 1
        r.skipped.exists(_.startsWith("data/big.dat: 5000 bytes")) shouldBe true
        GitLfsPointer.parse(a.show("data/big.bin")) shouldBe Some(GitLfsPointer.of(big))
        text(a.show("small.bin")) shouldBe "tiny\n"
        a.server.lfs.get(Encoding.sha256(big)) shouldBe big
        a.server.uploads.get() shouldBe 1

        // The same content at another path needs no upload
        db.agent("Copy", "copy.bin" -> big)
        db.sync(a.api(), small, a.lfs).exported.size shouldBe 1
        a.server.uploads.get() shouldBe 1

        // A human's pointer imports as the file, once the server holds it
        a.pull()
        a.server.lfs.put(Encoding.sha256(other), other)
        a.writeBytes("human.bin", GitLfsPointer.of(other).toBytes)
        a.commit("Human adds a large file")
        a.push()
        a.server.lfsDown = true
        val down = intercept[WvletLangException](
          db.sync(
            a.api(),
            small,
            a.lfs
              .map(_ =>
                GitLfsClient(
                  s"${a.server.repoUrl}.git/info/lfs",
                  GitHubHttp(Some(GitHubAuth.basic(token)), GitHubPacing().withMaxRetries(0))
                )
              )
          )
        )
        down.getMessage shouldContain "503"
        db.files.contains("human.bin") shouldBe false
        a.server.lfsDown = false
        db.sync(a.api(), small, a.lfs).imported.size shouldBe 1
        db.files("human.bin") shouldBe other
        db.files("data/big.bin") shouldBe big
      }
  }

  test("should keep the pointers and large files of a git commit in a merge commit") {
    Seq(true, false).foreach { api =>
      val a = Repo(s"lfs-merged-${api}")
      a.server
        .serve {
          a.write(".gitattributes", "*.bin filter=lfs\n")
          a.commit("Track bin files")
          a.push()
          val db     = Db()
          def sync() = db.sync(
            if api then
              a.api()
            else
              a.local
            ,
            small,
            a.lfs
          )
          sync()
          db.agent("Agent edit", "a.md" -> bytes("one\n"))
          val tiny = bytes("tiny\n")
          a.server.lfs.put(Encoding.sha256(tiny), tiny)
          a.writeBytes("tiny.bin", GitLfsPointer.of(tiny).toBytes)
          a.writeBytes("big.dat", big)
          a.commit("Human adds files")
          a.push()
          sync().imported.size shouldBe 1
          db.files("tiny.bin") shouldBe tiny
          GitLfsPointer.parse(a.show("tiny.bin")) shouldBe Some(GitLfsPointer.of(tiny))
          a.show("big.dat") shouldBe big
          text(a.show("a.md")) shouldBe "one\n"
        }
    }
  }

  test("should export LFS pointers over local git too") {
    val a = Repo("lfs-git")
    a.server
      .serve {
        a.write(".gitattributes", "data/** filter=lfs\n")
        a.commit("Track data")
        a.push()
        val db = Db()
        db.sync(a.local, small, a.lfs)
        db.agent("Large", "data/x/big.bin" -> big)
        db.sync(a.local, small, a.lfs).exported.size shouldBe 1
        GitLfsPointer.parse(a.show("data/x/big.bin")) shouldBe Some(GitLfsPointer.of(big))
        a.server.lfs.get(Encoding.sha256(big)) shouldBe big
        // Without an LFS server the file is skipped, with a warning in the round's result
        db.agent("Larger", "data/other.bin" -> other)
        val r = db.sync(a.local, small, None)
        r.skipped.exists(_.contains("data/other.bin")) shouldBe true
        a.chain.size shouldBe 3
      }
  }

  test("should choose a transport and parse sizes") {
    GitSyncTransport.viaOf(Some("api"), true) shouldBe GitSyncTransport.Via.Api
    GitSyncTransport.viaOf(Some("git"), false) shouldBe GitSyncTransport.Via.Git
    GitSyncTransport.viaOf(None, true) shouldBe GitSyncTransport.Via.Git
    GitSyncTransport.viaOf(None, false) shouldBe GitSyncTransport.Via.Api
    intercept[WvletLangException](GitSyncTransport.viaOf(Some("ftp"), true))
    GitSyncTransport.parseSize("50MB") shouldBe 50L * 1024 * 1024
    GitSyncTransport.parseSize("512k") shouldBe 512L * 1024
    GitSyncTransport.parseSize("100") shouldBe 100L
    GitSyncTransport.normalize("github.com/org/repo") shouldBe "https://github.com/org/repo"
    GitSyncTransport.lfs("/tmp/repo.git", None, Some(token), gitHub = true) shouldBe None
    // Without git, only a GitHub remote picks the API on its own
    intercept[WvletLangException](GitSyncTransport.viaOf(None, false, "https://example.org/o/r"))
    GitSyncTransport.viaOf(
      None,
      false,
      "https://example.org/o/r",
      Some("https://example.org/api")
    ) shouldBe GitSyncTransport.Via.Api
    GitSyncTransport.isGitHub("https://gitlab.com/o/r", None, None) shouldBe false
  }

end GitHubRemoteTest
