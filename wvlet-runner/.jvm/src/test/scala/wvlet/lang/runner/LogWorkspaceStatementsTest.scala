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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.embedded.WvletEmbed
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

/** Workspaces of an L-Store database through Wvlet statements: put, remove, reads, and history */
class LogWorkspaceStatementsTest extends UniTest:
  private def withDocs[A](body: (WvletEmbed, String) => A): A =
    val e    = WvletEmbed.open(".")
    val base = s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    val src  = s"${base}-src"
    FileSystem.writeString(IOPath.parse(s"${src}/a.md"), "# A")
    FileSystem.writeString(IOPath.parse(s"${src}/notes/b.md"), "# B")
    FileSystem.writeString(IOPath.parse(s"${src}/notes/c.json"), "{}")
    FileSystem.writeString(IOPath.parse(s"${src}-other/[draft].md"), "d")
    try
      e.query(s"create database '${base}' as prod")
      e.query("use prod")
      e.query("create workspace docs")
      body(e, src)
    finally
      e.close()

  private def errorOf(e: WvletEmbed, q: String): WvletLangException = intercept[WvletLangException](
    e.query(q).rows
  )

  test("should put a folder's files and list them") {
    withDocs { (e, src) =>
      e.query(s"put '${src}' to docs with message: 'first'")
      e.query("from docs\nselect path, bytes, content_type, version").rows shouldBe
        Seq(
          Seq("a.md", 3L, "text/markdown", 2L),
          Seq("notes/b.md", 3L, "text/markdown", 2L),
          Seq("notes/c.json", 2L, "application/json", 2L)
        )
    }
  }

  test("should put a glob's matches under a target folder and one file at a path") {
    withDocs { (e, src) =>
      e.query(s"put '${src}/**/*.md' to docs/'md/'")
      e.query(s"put '${src}/notes/c.json' to docs/'conf/app.json'")
      e.query("from docs\nselect path").rows.flatten shouldBe
        Seq("conf/app.json", "md/a.md", "md/notes/b.md")
    }
  }

  test("should read text and base64 content of matching files") {
    withDocs { (e, src) =>
      e.query(s"put '${src}' to docs")
      e.query("from read_text(docs, '**/*.md')\nselect path, text").rows shouldBe
        Seq(Seq("a.md", "# A"), Seq("notes/b.md", "# B"))
      e.query("from read_bytes(docs, 'notes/*.json')\nselect base64").rows shouldBe Seq(Seq("e30="))
      e.query("from files(docs, 'notes/')\nselect path").rows.flatten shouldBe
        Seq("notes/b.md", "notes/c.json")
    }
  }

  test("should blame each line on the commit that last changed it") {
    withDocs { (e, src) =>
      e.query(s"put '${src}/a.md' to docs/'a.md' with message: 'first'")
      FileSystem.writeString(IOPath.parse(s"${src}/a.md"), "# A\nmore\n")
      e.query(s"put '${src}/a.md' to docs/'a.md' with message: 'second'")
      e.query("from blame(docs, 'a.md')\nselect line, text, message").rows shouldBe
        Seq(Seq(1L, "# A", "second"), Seq(2L, "more", "second"))
      FileSystem.writeString(IOPath.parse(s"${src}/a.md"), "# A\nmore\nend\n")
      e.query(s"put '${src}/a.md' to docs/'a.md' with message: 'third'")
      e.query("from blame(docs)\nwhere message = 'second'\nselect text").rows.flatten shouldBe
        Seq("# A", "more")
    }
  }

  test("should commit workspace writes of a transaction block at one version") {
    withDocs { (e, src) =>
      e.query(s"""transaction {
                 |  create workspace notes
                 |  put '${src}/a.md' to notes/'a.md'
                 |  put '${src}' to docs
                 |  remove docs/'notes/c.json'
                 |}""".stripMargin)
      e.query("from notes\nselect path, version").rows shouldBe Seq(Seq("a.md", 2L))
      e.query("from docs\nselect path, version").rows shouldBe
        Seq(Seq("a.md", 2L), Seq("notes/b.md", 2L))
      errorOf(
        e,
        s"transaction {\n  put '${src}/notes/c.json' to docs/'c.json'\n  put '${src}/none.md' to docs\n}"
      )
      e.query("from docs\nselect path").rows.flatten shouldBe Seq("a.md", "notes/b.md")
    }
  }

  test("should remove files and folders and read an older version") {
    withDocs { (e, src) =>
      e.query(s"put '${src}' to docs")
      e.query("remove docs/'a.md', docs/'notes/' with message: 'clean'")
      e.query("from docs").rows shouldBe Nil
      e.query("from docs at version 2\nselect path").rows.flatten shouldBe
        Seq("a.md", "notes/b.md", "notes/c.json")
    }
  }

  test("should show a workspace's log and its path changes") {
    withDocs { (e, src) =>
      e.query(s"put '${src}' to docs with message: 'first'")
      e.query("remove docs/'notes/c.json'")
      e.query("show log in docs\nselect version, message, added, deleted").rows shouldBe
        Seq(Seq(3L, null, 0L, 1L), Seq(2L, "first", 3L, 0L))
      e.query("from changes(docs, from: 1)\nselect path, _change, _version").rows shouldBe
        Seq(
          Seq("a.md", "add", 2L),
          Seq("notes/b.md", "add", 2L),
          Seq("notes/c.json", "add", 2L),
          Seq("notes/c.json", "delete", 3L)
        )
      e.query("show diff in docs from version 1\nselect path, _change").rows shouldBe
        Seq(Seq("a.md", "add"), Seq("notes/b.md", "add"))
      e.query("from system.workspace_log\nselect workspace, version").rows shouldBe
        Seq(Seq("docs", 3L), Seq("docs", 2L))
    }
  }

  test("should share the table name space and drop a workspace") {
    withDocs { (e, _) =>
      errorOf(e, "create workspace docs").statusCode shouldBe StatusCode.TABLE_ALREADY_EXISTS
      e.query("create workspace docs if not exists")
      e.query("drop workspace docs")
      e.query("drop workspace docs if exists")
      errorOf(e, "from docs").statusCode shouldBe StatusCode.TABLE_NOT_FOUND
    }
  }

  test("should restore a dropped workspace and set its own retention") {
    withDocs { (e, src) =>
      e.query(s"put '${src}' to docs")
      e.query("call set_retention(table: 'docs', days: 30)").rows.flatten.mkString shouldContain
        "\"days\":30"
      e.query("drop workspace docs")
      e.query("restore table docs")
      e.query("from docs\nselect path").rows.flatten shouldBe
        Seq("a.md", "notes/b.md", "notes/c.json")
    }
  }

  test("should keep a source workspace's history forever") {
    withDocs { (e, src) =>
      e.query("create workspace src with template: 'source'")
      // main takes merges only
      errorOf(e, s"put '${src}' to src").statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.query("call set_retention(table: 'src', versions: 1)").rows.flatten.mkString shouldContain
        "\"days\":\"inf\""
      e.query("call set_retention(table: 'docs', days: 'inf')").rows.flatten.mkString shouldContain
        "\"days\":\"inf\""
      errorOf(e, "call set_retention(days: 'inf')").statusCode shouldBe StatusCode.INVALID_ARGUMENT
    }
  }

  test("should read brackets in a local path literally") {
    withDocs { (e, src) =>
      e.query(s"put '${src}-other/[draft].md' to docs/'d.md'")
      e.query("from docs\nselect path").rows.flatten shouldBe Seq("d.md")
    }
  }

  // docs/'a.md' reads `main` on main and `dev` on dev, the current branch is main
  private def withConflict[A](body: (WvletEmbed, String) => A): A = withDocs { (e, src) =>
    def put(text: String): Unit =
      FileSystem.writeString(IOPath.parse(s"${src}/a.md"), text)
      e.query(s"put '${src}/a.md' to docs")
    put("base")
    e.query("create branch dev")
    put("main")
    e.query("use branch dev")
    put("dev")
    e.query(s"put '${src}/notes/b.md' to docs")
    e.query("use branch main")
    body(e, src)
  }

  private def textOf(e: WvletEmbed): Any =
    e.query("from read_text(docs, 'a.md')\nselect text").rows.flatten.head

  // A resolver script under `src` that settles a.md with `json` (fields after workspace and path)
  private def resolver(src: String, json: String): String =
    val f = s"${src}/resolve-${System.nanoTime()}.sh"
    FileSystem.writeString(
      IOPath.parse(f),
      "cat > /dev/null\nprintf '%s\\n' '{\"workspace\":\"docs\",\"path\":\"a.md\"," + json + "}'\n"
    )
    s"sh ${f}"

  test("should settle merge conflicts with a resolver command") {
    withConflict { (e, src) =>
      e.query(s"merge branch dev with resolver: '${resolver(src, "\"using\":\"theirs\"")}'")
      textOf(e) shouldBe "dev"
      e.query("from read_text(docs, 'b.md')\nselect text").rows.flatten shouldBe Seq("# B")
    }
  }

  test("should hand the resolver each conflict's sides and keep what it leaves open") {
    withConflict { (e, src) =>
      val seen = s"${src}/seen.json"
      val err  = errorOf(e, s"merge branch dev with resolver: 'cat > ${seen}'")
      err.statusCode shouldBe StatusCode.MERGE_CONFLICT
      val line = FileSystem.readString(IOPath.parse(seen))
      line shouldContain "\"workspace\":\"docs\",\"path\":\"a.md\",\"reason\":\"text\""
      line shouldContain "\"base\":\"base\",\"ours\":\"main\",\"theirs\":\"dev\""
      line shouldContain "<<<<<<< ours"
      errorOf(e, "merge branch dev with resolver: 'exit 3'").getMessage shouldContain
        "exited with 3"
      val markers = resolver(src, "\"text\":\"<<<<<<< ours\\nx\\n=======\\ny\\n>>>>>>> theirs\\n\"")
      errorOf(e, s"merge branch dev with resolver: '${markers}'").getMessage shouldContain
        "still has conflict markers"
      val twice = s"${src}/twice.sh"
      FileSystem.writeString(
        IOPath.parse(twice),
        "cat > /dev/null\necho '{\"workspace\":\"docs\",\"path\":\"a.md\",\"using\":\"ours\"}'\n" +
          "echo '{\"workspace\":\"docs\",\"path\":\"a.md\",\"using\":\"theirs\"}'\n"
      )
      errorOf(e, s"merge branch dev with resolver: 'sh ${twice}'").getMessage shouldContain
        "more than once"
      e.query("from system.merge_conflicts\nwhere resolution is null\nselect path")
        .rows
        .flatten shouldBe Seq("a.md")
      val fixed = resolver(src, "\"text\":\"both\\n\"")
      e.query(s"merge branch dev with resolver: '${fixed}'")
      textOf(e) shouldBe "both\n"
    }
  }

  test("should take a resolver's answers for a file and a folder of the same name in any order") {
    withDocs { (e, src) =>
      def put(text: String, path: String): Unit =
        FileSystem.writeString(IOPath.parse(s"${src}/a.md"), text)
        e.query(s"put '${src}/a.md' to docs/'${path}'")
      put("base", "d")
      e.query("create branch dev")
      put("main", "d")
      e.query("use branch dev")
      e.query("remove docs/'d'")
      put("dev", "d/e.md")
      e.query("use branch main")
      val f = s"${src}/folder.sh"
      FileSystem.writeString(
        IOPath.parse(f),
        "cat > /dev/null\necho '{\"workspace\":\"docs\",\"path\":\"d\",\"using\":\"theirs\"}'\n" +
          "echo '{\"workspace\":\"docs\",\"path\":\"d/e.md\",\"using\":\"ours\"}'\n"
      )
      e.query(s"merge branch dev with resolver: 'sh ${f}'")
      e.query("from docs\nselect path").rows.flatten shouldBe Nil
    }
  }

  test("should refuse a merge resolver where user code is disabled") {
    withConflict { (e, _) =>
      wvlet
        .lang
        .compiler
        .udf
        .UdfPolicy
        .resetProcessPolicyForTest(wvlet.lang.compiler.udf.UdfPolicy.default.withEnabled(false))
      try
        errorOf(e, "merge branch dev with resolver: 'true'").statusCode shouldBe
          StatusCode.PERMISSION_DENIED
      finally wvlet.lang.compiler.udf.UdfPolicy.resetProcessPolicyForTest()
    }
  }

  test("should merge a branch") {
    withDocs { (e, src) =>
      e.query(s"put '${src}/a.md' to docs")
      e.query("create branch dev")
      e.query("use branch dev")
      e.query(s"put '${src}/notes' to docs")
      // Into another branch than the current one
      e.query("merge branch dev into main with message: 'take dev'")
      e.query("use branch main")
      e.query("from docs\nselect path").rows.flatten shouldBe Seq("a.md", "b.md", "c.json")
      e.query("show log in docs\nlimit 1\nselect message").rows.flatten shouldBe Seq("take dev")
      e.query("merge branch dev")
      errorOf(e, "merge branch none").getMessage shouldContain "none"
      errorOf(e, "transaction {\n  merge branch dev\n}").statusCode shouldBe
        StatusCode.NOT_IMPLEMENTED
    }
  }

  test("should stage conflicts, list them, and commit the merge with the last resolution") {
    withConflict { (e, src) =>
      val err = errorOf(e, "merge branch dev")
      err.statusCode shouldBe StatusCode.MERGE_CONFLICT
      err.getMessage shouldContain "docs/'a.md' (text)"
      err.getMessage shouldContain "from system.merge_conflicts"
      val rows =
        e.query("from system.merge_conflicts\nselect source, workspace, path, reason, text").rows
      rows.size shouldBe 1
      rows.head.take(4) shouldBe Seq("dev", "docs", "a.md", "text")
      rows.head(4).toString shouldContain "<<<<<<<"
      // Nothing of the merge shows until then
      e.query("from docs\nselect path").rows.flatten shouldBe Seq("a.md")
      errorOf(e, "resolve docs/'b.md' using ours").statusCode shouldBe StatusCode.INVALID_ARGUMENT
      errorOf(e, s"resolve docs/'a.md' using '${src}-other/none.md'").statusCode shouldBe
        StatusCode.FILE_NOT_FOUND
      FileSystem.writeString(IOPath.parse(s"${src}-other/both.md"), "both")
      e.query(s"resolve docs/'a.md' using '${src}-other/both.md'")
      textOf(e) shouldBe "both"
      e.query("from docs\nselect path").rows.flatten shouldBe Seq("a.md", "b.md")
      e.query("from system.merge_conflicts").rows shouldBe Nil
    }
  }

  test("should abort a staged merge, and name a merge by its id") {
    withConflict { (e, _) =>
      errorOf(e, "merge branch dev")
      e.query("abort merge")
      e.query("from system.merge_conflicts").rows shouldBe Nil
      textOf(e) shouldBe "main"
      errorOf(e, "abort merge").statusCode shouldBe StatusCode.INVALID_ARGUMENT
      errorOf(e, "merge branch dev")
      val id = e.query("from system.merge_conflicts\nselect merge_id").rows.flatten.head
      e.query(s"resolve docs/'a.md' using theirs with merge_id: '${id}'")
      textOf(e) shouldBe "dev"
    }
  }

  test("should revert and cherry-pick changesets, staging a conflict") {
    withConflict { (e, _) =>
      def lastVersion(): Long = e
        .query("show log in docs\nlimit 1\nselect version")
        .rows
        .flatten
        .head
        .asInstanceOf[Long]
      e.query("use branch dev")
      val devA = lastVersion() - 1
      val devB = lastVersion()
      e.query("use branch main")
      val mainA = lastVersion()
      e.query(s"cherry-pick changeset ${devB} from branch dev")
      e.query("from docs\nselect path").rows.flatten shouldBe Seq("a.md", "b.md")
      val err = errorOf(e, s"cherry-pick changeset ${devA} from branch dev with message: 'take a'")
      err.statusCode shouldBe StatusCode.MERGE_CONFLICT
      err.getMessage shouldContain "commits the cherry-pick"
      e.query("from system.merge_conflicts\nselect operation, source, source_version, path")
        .rows shouldBe Seq(Seq("cherry-pick", "dev", devA, "a.md"))
      e.query("resolve docs/'a.md' using theirs")
      textOf(e) shouldBe "dev"
      e.query("show log in docs\nlimit 1\nselect message").rows.flatten shouldBe Seq("take a")
      e.query(s"revert changeset ${lastVersion()}")
      textOf(e) shouldBe "main"
      e.query("show log in docs\nlimit 1\nselect message").rows.flatten shouldBe
        Seq(s"Revert changeset ${lastVersion() - 1} of branch main")
      e.query(s"revert changeset ${mainA}")
      textOf(e) shouldBe "base"
      errorOf(e, "revert changeset 999").getMessage shouldContain "has no version 999"
      errorOf(e, "transaction {\n  revert changeset 2\n}").statusCode shouldBe
        StatusCode.NOT_IMPLEMENTED
    }
  }

  test("should rebase a branch, stop at a conflict, and go on") {
    withConflict { (e, _) =>
      val err = errorOf(e, "rebase branch dev onto main as dev2")
      err.statusCode shouldBe StatusCode.MERGE_CONFLICT
      err.getMessage shouldContain "`use branch dev2`"
      e.query("use branch dev2")
      e.query("resolve docs/'a.md' using theirs")
      e.query("rebase branch dev onto main as dev2")
      textOf(e) shouldBe "dev"
      e.query("from docs\nselect path").rows.flatten shouldBe Seq("a.md", "b.md")
      e.query("use branch dev")
      e.query("rebase branch dev onto dev2")
      e.query("from docs\nselect path").rows.flatten shouldBe Seq("a.md", "b.md")
    }
  }

  test("should say which branch to use when a merge into another branch conflicts") {
    withConflict { (e, _) =>
      e.query("use branch dev")
      errorOf(e, "merge branch dev into main").getMessage shouldContain "`use branch main`"
    }
  }

  test("should keep direct commits off main where a workspace takes only merges") {
    withDocs { (e, src) =>
      e.query("create workspace notes with main_commits: 'merges'")
      val err = errorOf(e, s"put '${src}' to notes")
      err.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      err.getMessage shouldContain "only by merges"
      e.query("create branch dev")
      e.query("use branch dev")
      e.query(s"put '${src}/a.md' to notes")
      e.query("use branch main")
      e.query("merge branch dev")
      e.query("from notes\nselect path").rows.flatten shouldBe Seq("a.md")
      errorOf(e, "remove notes/'a.md'").getMessage shouldContain "only by merges"
      errorOf(e, "transaction {\n  call set_workspace('notes', main_commits: 'direct')\n}")
        .statusCode shouldBe StatusCode.NOT_IMPLEMENTED
      e.query("call set_workspace('notes', main_commits: 'direct')")
        .rows
        .flatten
        .mkString
        .shouldContain("direct")
      e.query("remove notes/'a.md'")
      errorOf(e, "call set_workspace('notes', main_commits: 'none')").statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
      errorOf(e, "create workspace w with main_commits: 'none'").statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
    }
  }

  test("should refuse a missing local file") {
    withDocs { (e, src) =>
      errorOf(e, s"put '${src}/none.md' to docs").statusCode shouldBe StatusCode.FILE_NOT_FOUND
    }
  }

end LogWorkspaceStatementsTest
