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

import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.LogWorkspaces.Upload
import wvlet.lang.engine.catalog.lstore.git.GitSync
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files

/**
  * `git clone`, `fetch`, and `push` through `git-remote-wvlet` against L-Store databases under
  * target/, with git as the oracle. Each git command starts the helper in a JVM of its own
  */
class GitRemoteHelperTest extends UniTest:
  private val root = File(s"target/git-remote-test/${System.nanoTime()}").getAbsoluteFile
  private val bin  = File(root, "bin")

  // The forked test JVM loads the classes through sbt's class loaders, not java.class.path
  private def classpath: String =
    val urls =
      Iterator
        .iterate(getClass.getClassLoader)(_.getParent)
        .takeWhile(_ != null)
        .collect { case u: java.net.URLClassLoader =>
          u.getURLs.toSeq
        }
        .flatten
        .map(u => java.nio.file.Paths.get(u.toURI).toString)
        .toSeq
    (urls :+ sys.props("java.class.path")).distinct.mkString(File.pathSeparator)

  bin.mkdirs()
  locally {
    val java   = s"${sys.props("java.home")}/bin/java"
    val helper = File(bin, "git-remote-wvlet")
    Files.write(
      helper.toPath,
      s"""#!/bin/sh
         |exec "${java}" -cp "${classpath}" wvlet.lang.cli.WvletMain git-remote-helper "$$@"
         |""".stripMargin.getBytes(StandardCharsets.UTF_8)
    )
    helper.setExecutable(true)
  }

  private case class Out(code: Int, out: String, err: String)

  // git with this test's helper on the path, and no user or system configuration
  private def run(dir: File, args: String*): Out =
    val pb = ProcessBuilder(
      (
        Seq(
          "git",
          "-c",
          "user.name=Test",
          "-c",
          "user.email=test@example.com",
          "-c",
          "init.defaultBranch=main"
        ) ++ args
      )*
    )
    pb.directory(dir)
    val env = pb.environment()
    env.put("PATH", s"${bin.getPath}:${env.getOrDefault("PATH", "/usr/bin:/bin")}")
    env.put("HOME", root.getPath)
    env.put("GIT_CONFIG_NOSYSTEM", "1")
    env.put("GIT_CONFIG_GLOBAL", "/dev/null")
    env.put("GIT_TERMINAL_PROMPT", "0")
    val out = File.createTempFile("git-out", ".txt", root)
    val err = File.createTempFile("git-err", ".txt", root)
    pb.redirectOutput(out)
    pb.redirectError(err)
    pb.redirectInput(ProcessBuilder.Redirect.from(File("/dev/null")))
    val code = pb.start().waitFor()
    Out(
      code,
      String(Files.readAllBytes(out.toPath), StandardCharsets.UTF_8).trim,
      String(Files.readAllBytes(err.toPath), StandardCharsets.UTF_8).trim
    )

  end run

  private def git(dir: File, args: String*): String =
    val o = run(dir, args*)
    if o.code != 0 then
      throw IllegalStateException(s"git ${args.mkString(" ")}: ${o.err}")
    o.out

  private def write(dir: File, path: String, content: String): Unit =
    val f = File(dir, path)
    f.getParentFile.mkdirs()
    Files.write(f.toPath, content.getBytes(StandardCharsets.UTF_8))

  private def read(dir: File, path: String): String = String(
    Files.readAllBytes(File(dir, path).toPath),
    StandardCharsets.UTF_8
  )

  private def commit(dir: File, message: String): String =
    git(dir, "add", "-A")
    git(dir, "commit", "-q", "-m", message)
    git(dir, "rev-parse", "HEAD")

  // A database with workspace `src`
  private class Db(props: Map[String, String] = Map.empty):
    val path = File(root, s"db-${System.nanoTime()}").getPath
    LogWarehouse(path)
    on("main").createWorkspace("src", props, ifNotExists = false)

    def url: String = s"wvlet::${path}#src"

    def on(branch: String): LogWarehouse =
      val w = new LogWarehouse(path, LogWarehouse.open(path))
      if branch != "main" then
        w.useBranch(branch)
      w

    def put(branch: String, message: Option[String], files: (String, String)*): Unit =
      val w = on(branch)
      w.putFiles("src", files.map((p, s) => Upload(p, s.getBytes(StandardCharsets.UTF_8))), message)

    def branch(name: String): Unit = on("main").catalog.createBranch(name)

    def file(branch: String, path: String): String =
      val w = on(branch)
      String(w.readFile("src", path, w.catalog.head)._2, StandardCharsets.UTF_8)

    def paths(branch: String): Seq[String] =
      val w = on(branch)
      w.catalog.latest.entries(w.workspaceIdAt("src", w.catalog.head).get).map(_._1).toSeq

    def clone(name: String): File =
      git(root, "clone", "-q", url, name)
      File(root, name)

  end Db

  private def tip(dir: File, rev: String): String = git(dir, "rev-parse", rev)

  test("should clone a workspace that passes git fsck, and give the same ids on a re-clone") {
    val db           = Db()
    db.put("main", Some("Start"), "README.md"           -> "# Project\n", "src/a.wv" -> "from t\n")
    db.put("main", None, "src/a.wv"                     -> "from t\nwhere x > 1\n")
    db.put("main", Some("Filter rows"), "docs/guide.md" -> "Guide\n")
    db.branch("dev")
    db.put("dev", Some("Work on dev"), "src/b.wv" -> "from u\n")

    val c1 = db.clone("fsck1")
    read(c1, "src/a.wv") shouldBe "from t\nwhere x > 1\n"
    read(c1, "docs/guide.md") shouldBe "Guide\n"
    git(c1, "fsck", "--strict", "--no-progress")
    // The checkpoint folds into the next commit
    git(c1, "log", "--format=%s", "main").linesIterator.toSeq shouldBe Seq("Filter rows", "Start")
    git(c1, "log", "--format=%s", "origin/dev").linesIterator.toSeq shouldBe
      Seq("Work on dev", "Filter rows", "Start")
    git(c1, "log", "-1", "--format=%B", "main") shouldContain "Wvlet-Changeset: "

    val c2 = db.clone("fsck2")
    tip(c2, "main") shouldBe tip(c1, "main")
    tip(c2, "origin/dev") shouldBe tip(c1, "origin/dev")
  }

  test("should push commits that a fetch and a new clone give back with the same ids") {
    val db = Db()
    db.put("main", Some("Start"), "README.md" -> "# Project\n")
    val c1 = db.clone("push1")
    val c2 = db.clone("push2")

    write(c1, "src/a.wv", "from t\n")
    val first = commit(c1, "Add a query")
    write(c1, "src/a.wv", "from t\nlimit 10\n")
    git(c1, "rm", "-q", "README.md")
    val second = commit(c1, "Limit rows\n\nSigned-off-by: Test <test@example.com>")
    git(c1, "push", "-q", "origin", "main")
    db.file("main", "src/a.wv") shouldBe "from t\nlimit 10\n"
    db.paths("main").contains("README.md") shouldBe false

    git(c2, "fetch", "-q", "origin")
    tip(c2, "origin/main") shouldBe second
    tip(c2, "origin/main~1") shouldBe first
    tip(db.clone("push3"), "main") shouldBe second

    // A new branch forks from the commit it starts from
    git(c1, "checkout", "-q", "-b", "feature_x")
    write(c1, "src/b.wv", "from u\n")
    val feature = commit(c1, "Add b")
    git(c1, "push", "-q", "origin", "feature_x")
    db.file("feature_x", "src/b.wv") shouldBe "from u\n"
    git(c2, "fetch", "-q", "origin")
    tip(c2, "origin/feature_x") shouldBe feature

    // One push of new commits and of a branch that starts at them
    write(c1, "src/c.wv", "from v\n")
    val third = commit(c1, "Add c")
    git(c1, "push", "-q", "origin", "feature_x", "feature_x:feature_z")
    db.file("feature_z", "src/c.wv") shouldBe "from v\n"
    git(c2, "fetch", "-q", "origin")
    tip(c2, "origin/feature_z") shouldBe third
  }

  test("should refuse a relative database path") {
    intercept[wvlet.lang.api.WvletLangException] {
      GitRemoteHelper.parseUrl("./db#src")
    }
    GitRemoteHelper.parseUrl("s3://bucket/db#src") shouldBe ("s3://bucket/db", "src")
  }

  test("should reject a push to a branch that moved since the fetch") {
    val db            = Db()
    db.put("main", Some("Start"), "README.md"            -> "# Project\n")
    val c             = db.clone("moved")
    db.put("main", Some("An agent's change"), "agent.md" -> "From an agent\n")
    write(c, "src/a.wv", "from t\n")
    commit(c, "Add a query")
    val o = run(c, "push", "origin", "main")
    o.code shouldNotBe 0
    o.err shouldContain "fetch first"
    db.paths("main").contains("src/a.wv") shouldBe false

    git(c, "pull", "-q", "--rebase", "origin", "main")
    read(c, "agent.md") shouldBe "From an agent\n"
    git(c, "push", "-q", "origin", "main")
    db.file("main", "src/a.wv") shouldBe "from t\n"
  }

  test("should refuse a merge commit") {
    val db = Db()
    db.put("main", Some("Start"), "README.md" -> "# Project\n")
    val c  = db.clone("merge")
    git(c, "checkout", "-q", "-b", "side")
    write(c, "src/a.wv", "from t\n")
    commit(c, "On the side")
    git(c, "checkout", "-q", "main")
    write(c, "src/b.wv", "from u\n")
    commit(c, "On main")
    git(c, "merge", "-q", "--no-ff", "-m", "Merge side", "side")
    val o = run(c, "push", "origin", "main")
    o.code shouldNotBe 0
    o.err shouldContain "merge commit"
  }

  test("should fetch only new commits through marks") {
    val db    = Db()
    db.put("main", Some("Start"), "README.md" -> "# Project\n")
    db.put("main", Some("Second"), "a.md"     -> "A\n")
    val c     = db.clone("marks")
    val marks = File(c, ".git/wvlet/origin/wvlet.marks")
    val n     = Files.readAllLines(marks.toPath).size
    n shouldBe 2
    val before = tip(c, "origin/main")
    db.put("main", Some("Third"), "b.md" -> "B\n")
    git(c, "fetch", "-q", "origin")
    Files.readAllLines(marks.toPath).size shouldBe n + 1
    tip(c, "origin/main~1") shouldBe before
    git(c, "fsck", "--no-progress")
  }

  test("should refuse a push to a main that takes merges only, and take a branch") {
    val db = Db(Map("workspace.main_commits" -> "merges"))
    db.branch("agent")
    db.put("agent", Some("Start"), "README.md" -> "# Project\n")
    db.on("main").mergeBranch("agent", None, Some("Merge agent"))
    val c = db.clone("merges")
    write(c, "src/a.wv", "from t\n")
    commit(c, "Add a query")
    val o = run(c, "push", "origin", "main")
    o.code shouldNotBe 0
    o.err shouldContain "takes changes only by merges"

    val bad = run(c, "push", "origin", "main:Feature-X")
    bad.code shouldNotBe 0
    bad.err shouldContain "isn't an L-Store branch name"

    git(c, "push", "-q", "origin", "main:feature_y")
    db.file("feature_y", "src/a.wv") shouldBe "from t\n"
  }

  test("should agree on ids with workspace sync, for exports and imports") {
    val db = Db(Map("workspace.main_commits" -> "merges"))
    db.branch("agent")
    db.put("agent", Some("Start"), "README.md" -> "# Project\n")
    db.on("main").mergeBranch("agent", None, Some("Merge start"))
    db.on("agent").mergeBranch("main")
    db.put("agent", Some("More"), "a.md" -> "A\n")
    db.on("main").mergeBranch("agent", None, Some("Merge more"))

    val bare = File(root, "sync.git")
    bare.mkdirs()
    git(bare, "init", "--bare", "-q")
    val remote = LocalGitRemote(bare.getPath, IOPath.parse(File(root, "mirrors").getPath))
    GitSync(db.on("main"), "src", remote).round()
    tip(db.clone("sync1"), "main") shouldBe git(bare, "rev-parse", "main")

    // A developer's commit through git, imported and merged by the next round
    val work = File(root, "sync-work")
    git(root, "clone", "-q", bare.getPath, work.getPath)
    write(work, "b.md", "B\n")
    val dev = commit(work, "From git")
    git(work, "push", "-q", "origin", "main")
    GitSync(db.on("main"), "src", remote).round()
    git(bare, "rev-parse", "main") shouldBe dev
    tip(db.clone("sync2"), "main") shouldBe dev
  }

end GitRemoteHelperTest
