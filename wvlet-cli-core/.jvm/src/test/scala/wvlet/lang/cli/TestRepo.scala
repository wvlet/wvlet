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

import wvlet.lang.engine.catalog.lstore.LogChangesets
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.LogWorkspaces.Upload
import wvlet.lang.engine.catalog.lstore.git.*
import wvlet.lang.engine.distributed.WorkerLauncher

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files

/** git as the oracle of a test, without the developer's own settings */
object TestGit:
  val settings: Seq[String] = Seq(
    "user.name=Test",
    "user.email=test@example.com",
    "init.defaultBranch=main",
    "commit.gpgsign=false",
    "core.hooksPath=/dev/null",
    // The oracle must see LFS pointers as committed, even where git-lfs is installed (CI)
    "filter.lfs.process=",
    "filter.lfs.smudge=",
    "filter.lfs.clean=",
    "filter.lfs.required=false"
  ).flatMap(s => Seq("-c", s))

  /** Runs git in `dir` and gives its output. Throws when git fails */
  def git(dir: File, args: String*): String =
    val o = GitProcessCompat.run(settings ++ args, Some(dir.getPath), Array.emptyByteArray)
    if o.exitCode != 0 then
      throw IllegalStateException(s"git ${args.mkString(" ")}: ${o.stderr}")
    o.text.trim

/**
  * git that finds `git-remote-wvlet`, a script under `root` that starts `command` (a main class and
  * its first arguments) in a JVM of its own, and that reads no user or system configuration
  */
class GitWithRemoteHelper(root: File, command: String):
  private val bin = File(root, "bin")
  bin.mkdirs()

  locally {
    val java      = s"${sys.props("java.home")}/bin/java"
    val classpath = WorkerLauncher.LocalProcess.currentClasspath
    val helper    = File(bin, "git-remote-wvlet")
    Files.write(
      helper.toPath,
      s"""#!/bin/sh
         |exec "${java}" -cp "${classpath}" ${command} "$$@"
         |""".stripMargin.getBytes(StandardCharsets.UTF_8)
    )
    helper.setExecutable(true)
  }

  def run(dir: File, args: String*): GitWithRemoteHelper.Out =
    val pb = ProcessBuilder((("git" +: TestGit.settings) ++ args)*)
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
    GitWithRemoteHelper.Out(
      code,
      String(Files.readAllBytes(out.toPath), StandardCharsets.UTF_8).trim,
      String(Files.readAllBytes(err.toPath), StandardCharsets.UTF_8).trim
    )

  /** The output of git. Throws when git fails */
  def git(dir: File, args: String*): String =
    val o = run(dir, args*)
    if o.code != 0 then
      throw IllegalStateException(s"git ${args.mkString(" ")}: ${o.err}")
    o.out

end GitWithRemoteHelper

object GitWithRemoteHelper:
  case class Out(code: Int, out: String, err: String)

/** A bare repository under `root`, and a work tree that pushes to it */
class TestRepo(root: File, name: String):
  import TestGit.git

  val bare = File(root, s"${name}.git")
  val work = File(root, name)
  bare.mkdirs()
  work.mkdirs()
  git(bare, "init", "--bare", "-q")
  git(work, "init", "-q")
  git(work, "remote", "add", "origin", bare.getPath)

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

  def push(rev: String = "HEAD"): Unit = git(
    work,
    "push",
    "-q",
    "-f",
    "origin",
    s"${rev}:refs/heads/main"
  )

  def pull(): Unit =
    git(work, "fetch", "-q", "origin")
    git(work, "reset", "-q", "--hard", "origin/main")

  def tip: String             = git(bare, "rev-parse", "main")
  def chain: Seq[String]      = git(bare, "rev-list", "--first-parent", "main").linesIterator.toSeq
  def tree(c: String): String = git(bare, "rev-parse", s"${c}^{tree}")

  /**
    * Commits adds, edits, deletes, an executable, a rename, nested folders, and a merge. Gives the
    * commits of main
    */
  def history(): Seq[String] =
    write("README.md", "# Project\n")
    write("src/a.wv", "from t\n")
    val c1 = commit("Start")
    write("src/a.wv", "from t\nwhere x > 1\n")
    write("docs/guide/intro.md", "Intro\n")
    val c2 = commit("Add a guide\n\nWith a body line.")
    write("run.sh", "#!/bin/sh\necho hi\n")
    File(work, "run.sh").setExecutable(true)
    val c3 = commit("Add a script")
    git(work, "mv", "docs/guide/intro.md", "docs/intro.md")
    File(work, "README.md").delete()
    val c4 = commit("Move the guide")
    git(work, "checkout", "-q", "-b", "side")
    write("src/b.wv", "from u\n")
    commit("Side work")
    git(work, "checkout", "-q", "main")
    write("src/a.wv", "from t\nwhere x > 2\n")
    val c5 = commit("Edit on main")
    git(work, "merge", "-q", "--no-ff", "-m", "Merge side", "side")
    Seq(c1, c2, c3, c4, c5, git(work, "rev-parse", "HEAD"))

end TestRepo

/** A database under `root` with source workspace `src` */
class TestSourceDb(root: File, properties: Map[String, String] = Map.empty):
  val path = File(root, s"db-${System.nanoTime()}").getPath
  LogWarehouse(path)
  on("main").createWorkspace("src", properties, ifNotExists = false)

  def on(branch: String): LogWarehouse =
    val w = new LogWarehouse(path, LogWarehouse.open(path))
    if branch != "main" then
      w.useBranch(branch)
    w

  /** An agent's change: a commit on branch `agent`, merged into main */
  def commitAsAgent(message: String, files: Seq[(String, Array[Byte])]): Unit =
    val m = on("main")
    if !m.catalog.branches.exists(_.name == "agent") then
      m.catalog.createBranch("agent")
    val a = on("agent")
    a.mergeBranch("main")
    a.putFiles("src", files.map((p, b) => Upload(p, b)), Some(message))
    m.mergeBranch("agent", None, Some(s"Merge ${message}"))

  def contents(branch: String = "main"): Map[String, Array[Byte]] =
    val w    = on(branch)
    val head = w.catalog.head
    w.catalog
      .latest
      .entries(w.workspaceIdAt("src", head).get)
      .map((p, _) => p -> w.readFile("src", p, head)._2)
      .toMap

  /** The git commits that the import branch of main names */
  def importedCommits: Seq[String] =
    val c = on(GitSync.importBranchOf("main")).catalog
    LogChangesets.read(c, 0, c.head).flatMap(_.message).flatMap(GitTrailers.gitCommit).map(_.hex)

end TestSourceDb

object TestSourceDb:
  /** The properties of a workspace whose main takes merges only */
  val MergesOnly: Map[String, String] = Map("workspace.main_commits" -> "merges")
