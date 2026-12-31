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
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

class LogChangesetsTest extends UniTest:
  private val cols = Seq(ColumnDef("id", "int"))

  private def file(path: String): DataFile = DataFile(path, 10, 100)

  private def committed(r: CommitResult): Long =
    r match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"Expected a commit: ${other}")

  private def relationsOf(c: LogCatalog, seq: Long): Seq[Seq[Seq[String]]] = LogChangesets
    .read(c, seq - 1, seq)
    .map(LogChangesets.relations(c.latest, _, "main"))

  test("should list the transactions of a group commit in replay order") {
    val c = LogCatalog.create(MemoryLogStorage())
    committed(c.commit(Seq(CreateTable("t", cols), AddFiles(LogId.created(0), 1, Nil))))
    val t   = c.latest.tables.toSeq.head._1
    val txs = Seq(
      c.transaction(Seq(AddFiles(t, 1, Seq(file("data/1.parquet")))), author = "a"),
      c.transaction(Seq(CreateTable("u", cols)), author = "b"),
      c.transaction(Seq(RenameTable(t, "orders")), author = "c")
    )
    c.commitAll(txs).map(committed) shouldBe Seq(2L, 2L, 2L)
    val sets = LogChangesets.read(c, 1, 2)
    sets.map(s => (s.seq, s.ordinal, s.tx.txId, s.tx.author)) shouldBe
      txs.zipWithIndex.map((tx, i) => (2L, i, tx.txId, tx.author))
    relationsOf(c, 2) shouldBe
      Seq(
        Seq(Seq(t.toString, "orders", "table", "append")),
        Seq(Seq("2.1.0", "u", "table", "create")),
        Seq(Seq(t.toString, "orders", "table", "rename"))
      )
  }

  test("should show what a version did to one table when it changed others too") {
    val w = new LogWarehouse("memory", LogCatalog.create(MemoryLogStorage()))
    val c = w.catalog
    committed(
      c.commit(
        Seq(
          CreateTable("t", cols),
          AddFiles(LogId.created(0), 1, Seq(file("data/t1.parquet"), file("data/t2.parquet"))),
          CreateTable("u", cols),
          AddFiles(LogId.created(2), 1, Seq(file("data/u1.parquet"))),
          CreateSchema("s")
        )
      )
    )
    val t                  = c.latest.tableId("t").get
    val u                  = c.latest.tableId("u").get
    val key                = c.latest.columns(t, 1).head._1
    val files              = c.latest.files(t).map(_._1)
    val s                  = c.latest.schemaRows.head._1
    val deletes            = AddDeletes(t, 1, Seq(key), file("data/d1.parquet"))
    def changes(n: String) =
      w.refresh()
      val b = w.versionsTable(n, "v").scan(ScanSpec()).next()
      (0 until b.size).map(i => b.column(2).get(i).toString)
    committed(c.commit(Seq(deletes, AddFiles(u, 1, Seq(file("data/u2.parquet"))))))
    committed(c.commit(Seq(deletes, SetProperties(u, Map("a" -> "1")))))
    // Files of t are merged while u loses one, and t moves to another schema with its name
    committed(
      c.commit(
        Seq(
          RetireFiles(u, c.latest.files(u).take(1).map(_._1)),
          AddFiles(t, 1, Seq(file("data/t3.parquet"))),
          RewriteFiles(t, files, 1, Some(c.head))
        )
      )
    )
    committed(c.commit(Seq(RenameTable(u, "u", Some(s)))))
    changes("t") shouldBe Seq("rewrite", "update", "update", "create")
    changes("s.u") shouldBe Seq("rename", "update", "properties", "append", "create")
  }

  test("should summarize a table's changes in one transaction") {
    val c = LogCatalog.create(MemoryLogStorage())
    committed(
      c.commit(
        Seq(CreateTable("t", cols), AddFiles(LogId.created(0), 1, Seq(file("data/1.parquet"))))
      )
    )
    relationsOf(c, 1) shouldBe Seq(Seq(Seq("1.0.0", "t", "table", "create,append")))
    val t = LogId(1, 0, 0)
    // A copy-on-write delete: retire a file and add the rows it keeps
    committed(
      c.commit(
        Seq(RetireFiles(t, Seq(FileId(1, 0, 1, 0))), AddFiles(t, 1, Seq(file("data/2.parquet"))))
      )
    )
    relationsOf(c, 2) shouldBe Seq(Seq(Seq("1.0.0", "t", "table", "update")))
    // A compaction: its add is part of the rewrite, not an append
    committed(
      c.commit(
        Seq(
          AddFiles(t, 1, Seq(file("data/3.parquet"))),
          RewriteFiles(t, Seq(FileId(2, 0, 1, 0)), 0)
        )
      )
    )
    relationsOf(c, 3) shouldBe Seq(Seq(Seq("1.0.0", "t", "table", "rewrite")))
    // `save to`: retire every file and add the new rows, as `show versions` calls `replace`
    committed(c.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file("data/4.parquet"))))))
    relationsOf(c, 4) shouldBe Seq(Seq(Seq("1.0.0", "t", "table", "replace")))
    committed(c.commit(Seq(RetireAll(t))))
    relationsOf(c, 5) shouldBe Seq(Seq(Seq("1.0.0", "t", "table", "replace")))
    committed(c.commit(Seq(DropTable(t), CreateSnapshot("s", None, 2))))
    relationsOf(c, 6) shouldBe
      Seq(Seq(Seq("1.0.0", "t", "table", "drop"), Seq("6.0.1", "s", "snapshot", "create")))
  }

  test("should give null ordinals and relations below the log's horizon") {
    val c = LogCatalog.create(MemoryLogStorage())
    for n <- 1 to 5 do
      committed(c.commit(Seq(CreateTable(s"t${n}", cols))))
    committed(c.commit(Seq(SetHorizon(4)))) shouldBe 6
    val table = LogChangesets.table(c, c.latest, "changesets", "main")
    val rows  =
      table
        .scan(ScanSpec())
        .flatMap(b => (0 until b.size).map(i => (0 until 8).map(b.column(_).get(i))))
        .toSeq
    rows.map(r => (r(0), r(1))) shouldBe
      Seq((6L, 0L), (5L, 0L), (4L, 0L), (3L, null), (2L, null), (1L, null))
    rows.filter(_(1) == null).forall(_(7) == null) shouldBe true
    rows.find(_(0) == 5L).map(_(7)) shouldBe Some(Seq(Seq("5.0.0", "t5", "table", "create")))
    // A read pinned below the latest horizon reads no batch, which truncation may have deleted
    val pinned =
      LogChangesets
        .table(c, c.at(3), "changesets", "main")
        .scan(ScanSpec())
        .flatMap(b => (0 until b.size).map(i => (b.column(0).get(i), b.column(1).get(i))))
        .toSeq
    pinned shouldBe Seq((3L, null), (2L, null), (1L, null))
  }

end LogChangesetsTest
