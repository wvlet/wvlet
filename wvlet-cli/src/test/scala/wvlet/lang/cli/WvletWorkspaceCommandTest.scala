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

  test("should need --from for diff and a path for rm") {
    intercept[WvletLangException](WvletMain.main(Array("workspace", "diff", db, "docs")))
      .statusCode shouldBe StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException](WvletMain.main(Array("workspace", "rm", db, "docs")))
      .statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

end WvletWorkspaceCommandTest
