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
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

class LogTableChangesTest extends UniTest:
  private val cols = Seq(ColumnDef("id", "int"))

  private def file(path: String): DataFile = DataFile(path, 10, 100)

  // Each transaction of `from` + 1 to the head that changed the table: its added and retired paths
  private def pathsOf(c: LogCatalog, t: LogId, from: Long): Seq[(Long, Seq[String], Seq[String])] =
    txsOf(c, t, from).map(x =>
      (x.c.get.seq, x.added.map(_._2.file.path), x.retired.map(_._2.file.path))
    )

  private def txsOf(c: LogCatalog, t: LogId, from: Long): Seq[LogTableChanges.TxFiles] =
    LogTableChanges.txFiles(
      c,
      t,
      c.at(from).files(t),
      c.at(from).deleteFiles(t),
      LogChangesets.read(c, from, c.head),
      "t",
      pruning = true,
      exists = true
    )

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

  test("should toggle the older files a delete file applies to, pruned by key statistics") {
    val c                                                 = LogCatalog.create(MemoryLogStorage())
    def keyed(path: String, lo: Long, hi: Long): DataFile = DataFile(
      path,
      10,
      100,
      Seq(ColumnStats(0, LogValue.LongValue(lo), LogValue.LongValue(hi), 0))
    )
    c.commit(
      Seq(
        CreateTable("t", cols),
        AddFiles(LogId.created(0), 1, Seq(keyed("a", 0, 9), keyed("b", 10, 19)))
      )
    )
    val t = c.latest.tableId("t").get
    // An upsert of key 5: a delete file, then the new row's file, which it doesn't hide
    c.commit(
      Seq(AddDeletes(t, 1, Seq(0), keyed("del", 5, 5)), AddFiles(t, 1, Seq(keyed("c", 5, 5))))
    )
    val Seq(tx) = txsOf(c, t, 1)
    tx.added.map(_._2.file.path) shouldBe Seq("c")
    tx.toggled.map(_._2.file.path) shouldBe Seq("a")
    tx.beforeDels shouldBe Nil
    tx.afterDels.map(_._2.file.path) shouldBe Seq("del")
    tx.deleteKeys shouldBe Seq(Seq(0))
  }

  test("should date a compaction's output so later delete files still toggle it") {
    val c = LogCatalog.create(MemoryLogStorage())
    c.commit(Seq(CreateTable("t", cols), AddFiles(LogId.created(0), 1, Seq(file("a")))))
    val t = c.latest.tableId("t").get
    c.commit(Seq(AddFiles(t, 1, Seq(file("b")))))
    // A compaction of a and b with a delete file in the same transaction
    c.commit(
      Seq(
        AddDeletes(t, 1, Seq(0), file("del")),
        AddFiles(t, 1, Seq(file("ab"))),
        RewriteFiles(t, Seq(FileId(1, 0, 1, 0), FileId(2, 0, 0, 0)), 1)
      )
    )
    val Seq(tx) = txsOf(c, t, 2)
    tx.added shouldBe Nil
    tx.retired shouldBe Nil
    tx.toggled.map(_._2.file.path) shouldBe Seq("ab")
    tx.toggled.head._2.since shouldBe Some(2L)
  }

end LogTableChangesTest
