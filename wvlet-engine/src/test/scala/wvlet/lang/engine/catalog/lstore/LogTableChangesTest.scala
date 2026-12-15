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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

class LogTableChangesTest extends UniTest:
  private val cols = Seq(ColumnDef("id", "int"))

  private def file(path: String): DataFile = DataFile(path, 10, 100)

  // Each transaction of `from` + 1 to the head that changed the table: its added and retired paths
  private def pathsOf(c: LogCatalog, t: LogId, from: Long): Seq[(Long, Seq[String], Seq[String])] =
    LogTableChanges
      .txFiles(c, t, c.at(from).files(t), LogChangesets.read(c, from, c.head), "t")
      .map(x => (x.c.seq, x.added.map(_._2.file.path), x.retired.map(_._2.file.path)))

  test("should give each transaction's added and retired files, not a compaction's") {
    val c = LogCatalog.create(MemoryLogStorage())
    c.commit(Seq(CreateTable("t", cols), AddFiles(LogId.created(0), 1, Seq(file("a")))))
    val t = c.latest.tableId("t").get
    c.commit(Seq(AddFiles(t, 1, Seq(file("b"), file("c")))))
    // A copy-on-write delete of a
    c.commit(Seq(RetireFiles(t, Seq(FileId(1, 0, 1, 0))), AddFiles(t, 1, Seq(file("a2")))))
    // A compaction of b and c
    c.commit(
      Seq(
        AddFiles(t, 1, Seq(file("bc"))),
        RewriteFiles(t, Seq(FileId(2, 0, 0, 0), FileId(2, 0, 0, 1)), 0)
      )
    )
    c.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file("d")))))
    pathsOf(c, t, 1) shouldBe
      Seq((2L, Seq("b", "c"), Nil), (3L, Seq("a2"), Seq("a")), (5L, Seq("d"), Seq("a2", "bc")))
  }

  test("should refuse delete files") {
    val c = LogCatalog.create(MemoryLogStorage())
    c.commit(Seq(CreateTable("t", cols), AddFiles(LogId.created(0), 1, Seq(file("a")))))
    val t = c.latest.tableId("t").get
    c.commit(Seq(AddDeletes(t, 1, Seq(0), file("del"))))
    val e = intercept[WvletLangException](pathsOf(c, t, 1))
    e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    e.getMessage shouldContain "delete files"
  }

end LogTableChangesTest
