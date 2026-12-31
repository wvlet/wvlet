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
import wvlet.lang.engine.catalog.lstore.git.*
import wvlet.lang.engine.expr.Encoding
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files

/**
  * `git clone wvlet::` and `wvlet workspace sync` agree on the ids of commits with Git LFS
  * pointers. git runs `git-remote-wvlet` in a JVM of its own, and the LFS server is
  * [[FakeGitHub]]'s
  */
class GitRemoteLfsTest extends UniTest:
  private val root  = File(s"target/git-remote-lfs-test/${System.nanoTime()}").getAbsoluteFile
  private val bin   = File(root, "bin")
  private val token = "test-token-0123456789"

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
         |exec "${java}" -cp "${classpath}" wvlet.lang.cli.GitRemoteHelper "$$@"
         |""".stripMargin.getBytes(StandardCharsets.UTF_8)
    )
    helper.setExecutable(true)
  }

  // git with this test's helper on the path, no user or system configuration, and LFS filters off,
  // so the oracle sees pointers as committed even where git-lfs is installed (CI)
  private def git(dir: File, args: String*): String =
    val pb = ProcessBuilder(
      (
        Seq(
          "git",
          "-c",
          "user.name=Test",
          "-c",
          "user.email=test@example.com",
          "-c",
          "init.defaultBranch=main",
          "-c",
          "filter.lfs.process=",
          "-c",
          "filter.lfs.smudge=",
          "-c",
          "filter.lfs.clean=",
          "-c",
          "filter.lfs.required=false"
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
    if code != 0 then
      throw IllegalStateException(
        s"git ${args.mkString(" ")}: ${String(
            Files.readAllBytes(err.toPath),
            StandardCharsets.UTF_8
          )}"
      )
    String(Files.readAllBytes(out.toPath), StandardCharsets.UTF_8).trim

  end git

  private def bytes(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)

  private val big   = Array.tabulate[Byte](5000)(i => (i % 251).toByte)
  private val other = Array.tabulate[Byte](6000)(i => (i % 13).toByte)

  test("should give a clone the commit ids sync gives, with LFS pointers") {
    val bare = File(root, "repo.git")
    bare.mkdirs()
    git(bare, "init", "--bare", "-q")
    val server = FakeGitHub(bare, token)
    server.lfsAnonymous = true
    server.serve {
      val endpoint = s"${server.repoUrl}.git/info/lfs"
      val path     = File(root, "db").getPath
      LogWarehouse(path)
      def main = new LogWarehouse(path, LogWarehouse.open(path))
      main.createWorkspace("src", Map.empty, ifNotExists = false)
      main.putFiles(
        "src",
        Seq(Upload(".gitattributes", bytes("*.bin filter=lfs diff=lfs merge=lfs -text\n"))),
        Some("Track bin files")
      )
      main.putFiles(
        "src",
        Seq(
          Upload("data/big.bin", big),
          Upload("small.bin", bytes("tiny\n")),
          Upload("big.dat", big)
        ),
        Some("Large files")
      )
      val url = s"wvlet::${path}#src"
      // The helper's LFS settings, as git configuration
      val lfsConfig = Seq("-c", "wvlet.lfsThreshold=1KB", "-c", s"lfs.url=${endpoint}")

      // A clone before any sync: the helper uploads the content and commits the pointer
      git(root, (lfsConfig ++ Seq("clone", "-q", url, "c1"))*)
      val c1 = File(root, "c1")
      git(c1, "fsck", "--strict")
      GitLfsPointer.parse(Files.readAllBytes(File(c1, "data/big.bin").toPath)) shouldBe
        Some(GitLfsPointer.of(big))
      String(Files.readAllBytes(File(c1, "small.bin").toPath), StandardCharsets.UTF_8) shouldBe
        "tiny\n"
      // Not tracked by LFS: skipped, as sync skips it
      File(c1, "big.dat").exists() shouldBe false
      server.lfs.get(Encoding.sha256(big)) shouldBe big

      // Sync to a local bare repository gives the same ids
      val lfs    = GitSyncTransport.lfs(path, Some(endpoint), None, gitHub = false)
      val remote = LocalGitRemote(bare.getPath, IOPath.parse(File(root, "mirrors").getPath))
      val r = GitSync(main, "src", remote, GitSync.Options().withLfsThreshold(1024), lfs).round()
      r.skipped.exists(_.startsWith("big.dat: 5000 bytes")) shouldBe true
      git(bare, "rev-parse", "main") shouldBe git(c1, "rev-parse", "HEAD")
      git(bare, "rev-list", "main").linesIterator.size shouldBe 2

      // Pushed pointers import as their files, even one under the threshold, and a large file
      // that LFS doesn't track stays: a clone gives back the pushed commit
      val tiny = bytes("a small file in LFS\n")
      server.lfs.put(Encoding.sha256(other), other)
      server.lfs.put(Encoding.sha256(tiny), tiny)
      Files.write(File(c1, "human.bin").toPath, GitLfsPointer.of(other).toBytes)
      Files.write(File(c1, "tiny.bin").toPath, GitLfsPointer.of(tiny).toBytes)
      Files.write(File(c1, "raw.dat").toPath, other)
      git(c1, "add", "-A")
      git(c1, "commit", "-q", "-m", "Human adds large files")
      val pushed = git(c1, "rev-parse", "HEAD")
      git(c1, (lfsConfig ++ Seq("push", "-q", "origin", "main"))*)
      val head = main.catalog.head
      main.readFile("src", "human.bin", head)._2 shouldBe other
      main.readFile("src", "tiny.bin", head)._2 shouldBe tiny
      main.readFile("src", "raw.dat", head)._2 shouldBe other
      git(root, (lfsConfig ++ Seq("clone", "-q", url, "c2"))*)
      git(File(root, "c2"), "rev-parse", "HEAD") shouldBe pushed

      // A merge commit keeps the pointer that the git commit has, in sync and in a clone
      def sync() = GitSync(main, "src", remote, GitSync.Options().withLfsThreshold(1024), lfs)
        .round()
      sync()
      git(root, "clone", "-q", bare.getPath, "work")
      val work = File(root, "work")
      val more = bytes("another small file in LFS\n")
      server.lfs.put(Encoding.sha256(more), more)
      Files.write(File(work, "more.bin").toPath, GitLfsPointer.of(more).toBytes)
      git(work, "add", "-A")
      git(work, "commit", "-q", "-m", "Human adds a pointer")
      git(work, "push", "-q", "origin", "main")
      main.putFiles("src", Seq(Upload("note.md", bytes("note\n"))), Some("Note"))
      sync().imported.size shouldBe 1
      git(bare, "rev-list", "--merges", "main").linesIterator.size shouldBe 1
      GitLfsPointer.parse(bytes(git(bare, "show", "main:more.bin") + "\n")) shouldBe
        Some(GitLfsPointer.of(more))
      def checkClone(name: String): Unit =
        git(root, (lfsConfig ++ Seq("clone", "-q", url, name))*)
        git(File(root, name), "rev-parse", "HEAD") shouldBe git(bare, "rev-parse", "main")
      checkClone("c3")

      def put(path: String, content: Array[Byte]) = main.putFiles(
        "src",
        Seq(Upload(path, content)),
        Some(s"Agent puts ${path}")
      )
      def human(files: (String, Array[Byte])*): Unit =
        files.foreach((p, b) => Files.write(File(work, p).toPath, b))
        git(work, "add", "-A")
        git(work, "commit", "-q", "-m", s"Human puts ${files.map(_._1).mkString(", ")}")
        git(work, "push", "-q", "origin", "main")
      def pull() = git(work, "pull", "-q", "origin", "main")

      // The workspace changes a file that the merge took as a pointer, while a commit follows it
      pull()
      put("more.bin", bytes("changed\n"))
      human("h1.md" -> bytes("1\n"))
      sync().imported.size shouldBe 1
      checkClone("c4")

      // git keeps the old content of a file that grew too large for an export
      put("data.csv", bytes("1\n"))
      sync()
      put("data.csv", big)
      sync().skipped.exists(_.startsWith("data.csv")) shouldBe true
      pull()
      git(work, "show", "HEAD:data.csv") shouldBe "1"
      human("h2.md" -> bytes("2\n"))
      put("note.md", bytes("note 2\n"))
      sync().imported.size shouldBe 1
      checkClone("c5")

      // Many changes that aren't exported yet when a commit follows the last export
      pull()
      (1 to 10).foreach(i => put(s"n${i}.md", bytes(s"${i}\n")))
      human("h3.md" -> bytes("3\n"))
      sync().imported.size shouldBe 1
      checkClone("c6")

      // A raw file that a later commit of the same round has LFS track
      pull()
      put("note.md", bytes("note 3\n"))
      human("raw.dat2" -> bytes("raw\n"))
      human(
        ".gitattributes" -> bytes("*.bin filter=lfs diff=lfs merge=lfs -text\n*.dat2 filter=lfs\n")
      )
      sync().imported.size shouldBe 2
      git(bare, "show", "main:raw.dat2") shouldBe "raw"
      checkClone("c7")

      // More imports than main has versions, then an export and another commit
      pull()
      (1 to 40).foreach { i =>
        Files.write(File(work, "count.md").toPath, bytes(s"${i}\n"))
        git(work, "add", "-A")
        git(work, "commit", "-q", "-m", s"Count ${i}")
      }
      git(work, "push", "-q", "origin", "main")
      sync().imported.size shouldBe 40
      put("note.md", bytes("note 4\n"))
      sync().exported.size shouldBe 1
      pull()
      put("note.md", bytes("note 5\n"))
      human("h4.md" -> bytes("4\n"))
      sync().imported.size shouldBe 1
      checkClone("c8")

      // Two commits in place of one that a force-push drops
      pull()
      human("h5.md" -> bytes("5\n"), "h6.md" -> bytes("6\n"))
      sync().imported.size shouldBe 1
      git(work, "reset", "-q", "--hard", "HEAD~1")
      Files.write(File(work, "h5.md").toPath, bytes("five\n"))
      git(work, "add", "-A")
      git(work, "commit", "-q", "-m", "Again")
      Files.write(File(work, "h7.md").toPath, bytes("7\n"))
      git(work, "add", "-A")
      git(work, "commit", "-q", "-m", "And another")
      git(work, "push", "-q", "-f", "origin", "main")
      sync().imported.size shouldBe 2
      checkClone("c9")
    }
  }

  test("should give a clone the commits with time zones that git refuses by default") {
    val bare = File(root, "zones.git")
    bare.mkdirs()
    git(bare, "init", "--bare", "-q")
    val file = File(root, "zones.txt")
    Files.write(file.toPath, bytes("text\n"))
    val blob = git(bare, "hash-object", "-w", file.getPath)
    val tree =
      git(bare, "update-index", "--add", "--cacheinfo", s"100644,${blob},a.txt")
      git(bare, "write-tree")
    var parent = ""
    // The second one has more digits, the third only a wrong value
    Seq("+0900", "+051800", "-7500").foreach { tz =>
      val who = s"A <a@example.com> 1000000000 ${tz}"
      Files.write(
        file.toPath,
        bytes(s"tree ${tree}\n${parent}author ${who}\ncommitter ${who}\n\nIn ${tz}\n")
      )
      val sha = git(bare, "hash-object", "-t", "commit", "-w", "--literally", file.getPath)
      parent = s"parent ${sha}\n"
      git(bare, "update-ref", "refs/heads/main", sha)
      val path = File(root, s"zones-db${tz}").getPath
      LogWarehouse(path)
      def main = new LogWarehouse(path, LogWarehouse.open(path))
      main.createWorkspace("src", Map.empty, ifNotExists = false)
      val remote = LocalGitRemote(bare.getPath, IOPath.parse(File(root, s"zones${tz}").getPath))
      GitSync(main, "src", remote, GitSync.Options()).round()
      val name = s"zones-clone${tz}"
      git(root, "clone", "-q", s"wvlet::${path}#src", name)
      git(File(root, name), "rev-parse", "HEAD") shouldBe sha
      git(root, "clone", "-q", "--single-branch", s"wvlet::${path}#src", s"${name}-single")
      git(File(root, s"${name}-single"), "rev-parse", "HEAD") shouldBe sha
    }
  }

end GitRemoteLfsTest
