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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.LogWorkspaces.Upload
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets

class WorkspaceBlameTest extends UniTest:
  private val base = s"target/workspace-blame/${System.nanoTime()}"
  private var n    = 0

  private def fresh(): LogWarehouse =
    n += 1
    val root = s"${base}/db${n}"
    FileSystem.createDirectoryIfNotExists(IOPath.parse(root))
    val w = LogWarehouse(root)
    w.createWorkspace("docs", Map.empty, ifNotExists = false)
    w

  private def put(w: LogWarehouse, path: String, s: String, message: String): Long =
    w.putFiles("docs", Seq(Upload(path, s.getBytes(StandardCharsets.UTF_8))), Some(message))
      .version
      .get

  // (path, line, text, version, message) of each blamed line
  private def blame(w: LogWarehouse, glob: Option[String] = None): Seq[Seq[Any]] =
    val t    = w.workspaceFiles("docs", w.catalog.head, glob, "blame", Some("blame"))
    val cols = Seq("path", "line", "text", "version", "message").map(c => t.schema.names.indexOf(c))
    t.scan(ScanSpec())
      .toSeq
      .flatMap(b => (0 until b.size).map(r => cols.map(c => b.column(c).get(r))))

  test("should name the changeset that last changed each line") {
    val w  = fresh()
    val v1 = put(w, "a.md", "one\ntwo\nthree\n", "first")
    val v2 = put(w, "a.md", "one\n2\nthree\nfour\n", "second")
    val v3 = put(w, "a.md", "zero\none\n2\nthree\nfour\n", "third")
    blame(w) shouldBe
      Seq(
        Seq("a.md", 1L, "zero", v3, "third"),
        Seq("a.md", 2L, "one", v1, "first"),
        Seq("a.md", 3L, "2", v2, "second"),
        Seq("a.md", 4L, "three", v1, "first"),
        Seq("a.md", 5L, "four", v2, "second")
      )
  }

  test("should restart a deleted file's lines and leave out binary files") {
    val w = fresh()
    put(w, "a.md", "one\n", "first")
    w.putFiles("docs", Seq(Upload("img.png", Array[Byte](0, 1, 2))))
    w.removeFiles("docs", Seq("a.md"))
    val v = put(w, "a.md", "one\n", "again")
    put(w, "b.md", "b", "b")
    blame(w, Some("*.md")).map(r => (r(0), r(3), r(4))) shouldBe
      Seq(("a.md", v, "again"), ("b.md", v + 1, "b"))
    blame(w, Some("img.png")) shouldBe Nil
  }

  test("should start at the oldest readable version once older ones expired") {
    val w = fresh()
    put(w, "a.md", "one\n", "first")
    put(w, "a.md", "one\ntwo\n", "second")
    val v = put(w, "a.md", "one\ntwo\nthree\n", "third")
    // Expired versions' objects are deleted, while their log entries stay for 3 more days
    // Past every commit, whose times may be ahead of the clock
    w.catalog.expire(Some(RetentionPolicy(0, 1)), System.currentTimeMillis() + 1000)
    blame(w) shouldBe
      Seq(
        Seq("a.md", 1L, "one", v, null),
        Seq("a.md", 2L, "two", v, null),
        Seq("a.md", 3L, "three", v, null)
      )
  }

end WorkspaceBlameTest
