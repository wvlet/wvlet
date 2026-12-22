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
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.io.ByteArrayOutputStream

/** `wvlet workspace ls|get|put|rm|log|diff <db> <workspace>` */
class WvletWorkspaceCommandTest extends UniTest:
  private def output(args: String*): String =
    val out = ByteArrayOutputStream()
    Console.withOut(out) {
      val saved = System.out
      System.setOut(java.io.PrintStream(out, true))
      try WvletMain.main(args.toArray)
      finally System.setOut(saved)
    }
    out.toString("UTF-8")

  private val base = s"target/cli-workspace/${System.nanoTime()}"
  private val db   = s"${base}/db"
  private val src  = s"${base}/src"
  FileSystem.writeString(IOPath.parse(s"${src}/a.md"), "# A")
  FileSystem.writeString(IOPath.parse(s"${src}/notes/b.md"), "# B")
  WvletMain.main(Array("run", s"create database '${db}' as d\nuse d\ncreate workspace docs"))

  test("should put, list, get, remove, log, and diff a workspace's files") {
    output("workspace", "put", db, "docs", src, "-m", "first") shouldContain
      "Committed version 2: 2 written, 0 unchanged"
    output("workspace", "put", db, "docs", src) shouldContain "No file changed"
    val ls = output("workspace", "ls", db, "docs").trim.split("\n").toSeq
    ls.size shouldBe 2
    ls.head shouldContain "\"path\":\"a.md\""
    output("workspace", "ls", db, "docs", "notes/").trim.split("\n").toSeq.size shouldBe 1
    output("workspace", "get", db, "docs", "notes/b.md") shouldBe "# B"
    output("workspace", "get", db, "docs", "a.md", "-o", s"${base}/out.md")
    FileSystem.readString(IOPath.parse(s"${base}/out.md")) shouldBe "# A"
    output("workspace", "rm", db, "docs", "a.md", "-m", "clean") shouldContain "Committed version 3"
    val log = output("workspace", "log", db, "docs").trim.split("\n").toSeq
    log.size shouldBe 2
    log.head shouldContain "\"message\":\"clean\""
    log.last shouldContain "\"message\":\"first\""
    output("workspace", "diff", db, "docs", "--from", "1").trim shouldContain
      "\"path\":\"notes/b.md\""
    output("workspace", "get", db, "docs", "a.md", "--at", "2") shouldBe "# A"
    output("changes", db, "docs", "--from", "2").trim shouldContain "\"_change\":\"delete\""
  }

  test("should clone, commit, pull, and resolve a workspace folder") {
    output("workspace", "put", db, "docs", src, "-m", "first")
    val wc = s"${base}/wc"
    output("workspace", "clone", db, "docs", wc) shouldContain "Cloned docs (branch main"
    FileSystem.readString(IOPath.parse(s"${wc}/notes/b.md")) shouldBe "# B"
    output("workspace", "status", "--dir", wc) shouldContain "No local changes"
    FileSystem.writeString(IOPath.parse(s"${wc}/a.md"), "# A2\n")
    FileSystem.writeString(IOPath.parse(s"${wc}/c.md"), "c\n")
    val st = output("workspace", "status", "--dir", wc)
    st shouldContain "M a.md"
    st shouldContain "A c.md"
    output("workspace", "diff", "--dir", wc) shouldContain "+# A2"
    output("workspace", "commit", "-m", "edit", "--dir", wc) shouldContain "2 changed"
    output("workspace", "get", db, "docs", "a.md") shouldBe "# A2\n"
    // Another writer changes the same file: the commit fails, and pull leaves a conflict
    FileSystem.writeString(IOPath.parse(s"${src}/a.md"), "# theirs\n")
    output("workspace", "put", db, "docs", s"${src}/a.md", "-m", "theirs")
    FileSystem.writeString(IOPath.parse(s"${wc}/a.md"), "# ours\n")
    intercept[WvletLangException](
      WvletMain.main(Array("workspace", "commit", "-m", "x", "--dir", wc))
    ).statusCode shouldBe StatusCode.COMMIT_CONFLICT
    output("workspace", "pull", "--dir", wc) shouldContain "CONFLICT (text): a.md"
    output("workspace", "status", "--dir", wc) shouldContain "C a.md (text conflict)"
    output("workspace", "resolve", "a.md", "--theirs", "--dir", wc) shouldContain
      "No conflicts left"
    FileSystem.readString(IOPath.parse(s"${wc}/a.md")) shouldBe "# theirs\n"
    output("workspace", "commit", "--dir", wc) shouldContain "Nothing to commit"
  }

  test("should branch, merge, and show the log from a workspace folder") {
    val db2 = s"${base}/db-folder"
    WvletMain.main(Array("run", s"create database '${db2}' as d2\nuse d2\ncreate workspace docs"))
    output("workspace", "put", db2, "docs", src, "-m", "first")
    val wc = s"${base}/wc-folder"
    output("workspace", "clone", db2, "docs", wc)
    output("workspace", "branch", "exp", "--dir", wc) shouldContain
      "Switched to new branch exp at version 2"
    FileSystem.writeString(IOPath.parse(s"${wc}/c.md"), "c\n")
    output("workspace", "commit", "-m", "on exp", "--dir", wc) shouldContain "Committed version"
    output("workspace", "checkout", "main", "--dir", wc)
    output("workspace", "merge", "exp", "--dir", wc) shouldContain
      "Merged exp into branch main; pulled version"
    FileSystem.readString(IOPath.parse(s"${wc}/c.md")) shouldBe "c\n"
    output("workspace", "log", "--dir", wc).trim.split("\n").toSeq.size shouldBe 2
    output("workspace", "log", "notes", "--dir", wc).trim.split("\n").toSeq.size shouldBe 1
    output("workspace", "log", db2, "docs", "--path", "c.md") shouldContain "\"c.md\""
    output("workspace", "blame", db2, "docs", "c.md") shouldContain
      "\"message\":\"Merge branch 'exp' into main\""
    output("workspace", "blame", "c.md", "--dir", wc) shouldContain "\"text\":\"c\""
  }

  test("should need --from for diff and a path for rm") {
    intercept[WvletLangException](WvletMain.main(Array("workspace", "diff", db, "docs")))
      .statusCode shouldBe StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException](WvletMain.main(Array("workspace", "rm", db, "docs")))
      .statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("should merge branches, and list, resolve, and abort conflicts") {
    val mdb                         = s"${base}/mdb"
    def write(text: String): String =
      val f = s"${base}/m/a.md"
      FileSystem.writeString(IOPath.parse(f), text)
      f
    WvletMain.main(
      Array(
        "run",
        s"""create database '${mdb}' as d
           |use d
           |create workspace docs
           |put '${write("base")}' to docs
           |create branch dev
           |create branch qa
           |use branch qa
           |put '${src}/notes' to docs""".stripMargin
      )
    )
    WvletMain.main(
      Array(
        "run",
        s"import database '${mdb}' as d\nuse d\nuse branch dev\nput '${write("dev")}' to docs"
      )
    )
    output("workspace", "merge", mdb, "qa", "-m", "take qa") shouldContain "Merged as version"
    output("workspace", "merge", mdb, "qa") shouldContain "Already up to date"
    output("workspace", "put", mdb, "docs", write("main"))
    def merge() = intercept[WvletLangException](
      WvletMain.main(Array("workspace", "merge", mdb, "dev"))
    )
    merge().statusCode shouldBe StatusCode.MERGE_CONFLICT
    output("workspace", "merge-conflicts", mdb) shouldContain "\"path\":\"a.md\""
    output("workspace", "merge-abort", mdb) shouldContain "Aborted merge"
    output("workspace", "merge-conflicts", mdb).trim shouldBe ""
    merge()
    intercept[WvletLangException](
      WvletMain.main(Array("workspace", "merge-resolve", mdb, "docs", "a.md"))
    ).statusCode shouldBe StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException](
      WvletMain.main(
        Array("workspace", "merge-resolve", mdb, "docs", "a.md", "--file", s"${base}/none.md")
      )
    ).statusCode shouldBe StatusCode.FILE_NOT_FOUND
    output("workspace", "merge-resolve", mdb, "docs", "a.md", "--theirs") shouldContain
      "Merged as version"
    output("workspace", "get", mdb, "docs", "a.md") shouldBe "dev"
    output("workspace", "put", mdb, "docs", write("main again"))
    WvletMain.main(
      Array(
        "run",
        s"import database '${mdb}' as d\nuse d\nuse branch dev\nput '${write("dev again")}' to docs"
      )
    )
    intercept[WvletLangException](
      WvletMain.main(Array("workspace", "merge", mdb, "main", "--into", "dev"))
    ).getMessage shouldContain "merge-conflicts --into dev"
    output("workspace", "merge-abort", mdb, "--into", "dev") shouldContain "Aborted merge"
  }

  test("should settle a merge's conflicts with a resolver command") {
    // Server tests in the same JVM turn user code off for the process
    wvlet.lang.compiler.udf.UdfPolicy.resetProcessPolicyForTest()
    val db3 = s"${base}/db-resolver"
    // Each version in a folder of its own, since a script's files are all written first
    def write(text: String): String =
      val f = s"${base}/r-${text.trim}/r.md"
      FileSystem.writeString(IOPath.parse(f), text)
      f
    WvletMain.main(
      Array(
        "run",
        s"""create database '${db3}' as d3
           |use d3
           |create workspace docs
           |put '${write("base\n")}' to docs
           |create branch dev
           |put '${write("main\n")}' to docs""".stripMargin
      )
    )
    WvletMain.main(
      Array(
        "run",
        s"import database '${db3}' as d3\nuse d3\nuse branch dev\nput '${write("dev\n")}' to docs"
      )
    )
    val script = s"${base}/resolve.sh"
    FileSystem.writeString(
      IOPath.parse(script),
      "cat > /dev/null\nprintf '%s\\n' " +
        "'{\"workspace\":\"docs\",\"path\":\"r.md\",\"using\":\"ours\"}'\n"
    )
    output("workspace", "merge", db3, "dev", "--resolver", s"sh ${script}") shouldContain "Merged"
    output("workspace", "get", db3, "docs", "r.md") shouldBe "main\n"
  }

  test("should revert and cherry-pick changesets") {
    val pdb                                      = s"${base}/pdb"
    def file(name: String, text: String): String =
      val f = s"${base}/p/${name}"
      FileSystem.writeString(IOPath.parse(f), text)
      f
    WvletMain.main(
      Array(
        "run",
        s"""create database '${pdb}' as d
           |use d
           |create workspace docs
           |put '${file("one.md", "one")}' to docs/'a.md'
           |put '${file("two.md", "two")}' to docs/'a.md'
           |create branch dev
           |use branch dev
           |put '${file("b.md", "b")}' to docs/'b.md'""".stripMargin
      )
    )
    output("workspace", "revert", pdb, "3", "-m", "undo") shouldContain "Committed version 4"
    output("workspace", "get", pdb, "docs", "a.md") shouldBe "one"
    output("workspace", "cherry-pick", pdb, "4", "--from", "dev") shouldContain
      "Committed version 5"
    output("workspace", "get", pdb, "docs", "b.md") shouldBe "b"
    output("workspace", "cherry-pick", pdb, "4.0", "--from", "dev") shouldContain
      "Already up to date"
    output("workspace", "rebase", pdb, "dev", "--as", "dev2") shouldContain
      "Rebased onto main as branch dev2: 0 changesets replayed"
    output("workspace", "rebase", pdb, "dev") shouldContain "as branch dev: 0 changesets"
    for bad <- Seq("x", "1.9999999999") do
      intercept[WvletLangException](WvletMain.main(Array("workspace", "revert", pdb, bad)))
        .statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("should repack lone small files with the CLI and call repack()") {
    val rdb                                      = s"${base}/rdb"
    def file(name: String, text: String): String =
      val f = s"${base}/r/${name}"
      FileSystem.writeString(IOPath.parse(f), text)
      f
    WvletMain.main(
      Array(
        "run",
        s"""create database '${rdb}' as d
           |use d
           |create workspace docs
           |put '${file("a.md", "a")}' to docs/'a.md'
           |put '${file("b.md", "b")}' to docs/'b.md'""".stripMargin
      )
    )
    output("workspace", "repack", rdb, "docs") shouldContain "2 files from 2 objects"
    output("workspace", "repack", rdb, "docs") shouldContain "Nothing to repack"
    output("workspace", "get", rdb, "docs", "b.md") shouldBe "b"
    WvletMain.main(
      Array(
        "run",
        s"""import database '${rdb}' as d
           |use d
           |put '${file("c.md", "c")}' to docs/'c.md'
           |put '${file("d.md", "d")}' to docs/'d.md'""".stripMargin
      )
    )
    output("run", s"import database '${rdb}' as d\ncall d.repack('docs')") shouldContain
      "\"entries\":2"
  }

  test("should clone lazily and fetch the files left out") {
    val ldb = s"${base}/ldb"
    val big = s"${base}/l/model.bin"
    FileSystem.writeBytes(IOPath.parse(big), Array.fill[Byte](300 * 1024)(5))
    WvletMain.main(
      Array(
        "run",
        s"""create database '${ldb}' as d
           |use d
           |create workspace docs
           |put '${big}' to docs/'model.bin'""".stripMargin
      )
    )
    val wc = s"${base}/lwc"
    output("workspace", "clone", ldb, "docs", wc, "--lazy") shouldContain "Cloned docs"
    FileSystem.exists(IOPath.parse(s"${wc}/model.bin")) shouldBe false
    output("workspace", "status", "--dir", wc) shouldContain "1 files not fetched yet"
    output("workspace", "fetch", "--dir", wc) shouldContain "Fetched 1 files"
    FileSystem.readBytes(IOPath.parse(s"${wc}/model.bin")).length shouldBe 300 * 1024
    output("workspace", "fetch", "--dir", wc) shouldContain "Nothing to fetch"
  }

  test("should mount a folder, checkpoint on request, and unmount") {
    val mdb = s"${base}/mountdb"
    WvletMain.main(Array("run", s"create database '${mdb}' as d\nuse d\ncreate workspace docs"))
    val dir   = s"${base}/mnt"
    val mount = Thread(() =>
      WvletMain.main(Array("workspace", "mount", mdb, "docs", dir, "--checkpoint", "manual"))
    )
    mount.start()
    // Written after the mount's first checkpoint, which would commit an edit made before it
    val mounted  = IOPath.parse(s"${dir}/.wvlet/mount.json")
    val deadline = System.currentTimeMillis() + 30000
    while !FileSystem.exists(mounted) && System.currentTimeMillis() < deadline do
      Thread.sleep(50)
    FileSystem.exists(mounted) shouldBe true
    FileSystem.writeString(IOPath.parse(s"${dir}/a.md"), "mounted")
    output("workspace", "checkpoint", "-m", "save", "--dir", dir) shouldContain "version 2"
    output("workspace", "get", mdb, "docs", "a.md") shouldBe "mounted"
    FileSystem.writeString(IOPath.parse(s"${dir}/b.md"), "last")
    output("workspace", "unmount", "--dir", dir) shouldContain "Unmounted: checkpoint version"
    mount.join(30000)
    mount.isAlive shouldBe false
    // The last edit committed at unmount
    output("workspace", "get", mdb, "docs", "b.md") shouldBe "last"
    intercept[WvletLangException](WvletMain.main(Array("workspace", "unmount", "--dir", dir)))
      .statusCode shouldBe StatusCode.INVALID_ARGUMENT
    WvletWorkspaceCommand.parseInterval("500ms") shouldBe Some(500L)
    WvletWorkspaceCommand.parseInterval("2m") shouldBe Some(120000L)
    WvletWorkspaceCommand.parseInterval("manual") shouldBe None
  }

end WvletWorkspaceCommandTest
