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
import wvlet.lang.engine.catalog.lstore.CatalogCondition.*
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogOperation
import wvlet.lang.lstore.LogValue.*
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

class LogCatalogTest extends UniTest:
  protected def newStorage(): LogStorage = MemoryLogStorage()

  private val cols = Seq(ColumnDef("id", "int"), ColumnDef("name", "string"))

  private def file(path: String, lo: Long = 0, hi: Long = 100): DataFile = DataFile(
    path,
    10,
    100,
    Seq(ColumnStats(0, LongValue(lo), LongValue(hi), 0))
  )

  private def committed(r: CommitResult): Long =
    r match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"Expected a commit: ${other}")

  private def conflict(r: CommitResult): String =
    r match
      case CommitResult.Conflict(reason) =>
        reason
      case other =>
        fail(s"Expected a conflict: ${other}")

  /** A catalog with table `t` and one file in it */
  private def withTable(): (LogCatalog, LogId) =
    val c = LogCatalog.create(newStorage())
    committed(
      c.commit(
        Seq(CreateTable("t", cols), AddFiles(LogId.created(0), 1, Seq(file("data/1.parquet"))))
      )
    )
    (c, c.latest.tableId("t").get)

  private def paths(v: CatalogView, t: LogId): Seq[String] = v.files(t).map(_._2.file.path).sorted

  test("should read every version: dropped tables, old names, old files") {
    val (c, t) = withTable()
    committed(c.commit(Seq(AddFiles(t, 1, Seq(file("data/2.parquet"))))))
    committed(c.commit(Seq(RenameTable(t, "u"))))
    committed(c.commit(Seq(DropTable(t))))
    c.head shouldBe 4
    paths(c.at(1), t) shouldBe Seq("data/1.parquet")
    paths(c.at(2), t) shouldBe Seq("data/1.parquet", "data/2.parquet")
    c.at(2).tableId("t") shouldBe Some(t)
    c.at(3).tableId("t") shouldBe None
    c.at(3).tableId("u") shouldBe Some(t)
    c.at(4).table(t) shouldBe None
    c.at(0).tables.isEmpty shouldBe true
    intercept[WvletLangException](c.at(5)).statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("should give a recreated name a new table") {
    val (c, t) = withTable()
    committed(c.commit(Seq(DropTable(t), CreateTable("t", cols))))
    val t2 = c.latest.tableId("t").get
    (t2 != t) shouldBe true
    c.latest.files(t2) shouldBe Seq.empty
    // A condition on the dropped table fails
    conflict(c.commit(Seq(AddFiles(t, 1, Seq(file("data/3.parquet")))))) shouldContain
      "doesn't exist"
  }

  test("should let concurrent appends commit, and fail save to after one") {
    val (c, t) = withTable()
    val base   = c.head
    // Another process appends after the base
    val other = LogCatalog.open(c.storage)
    committed(other.commit(Seq(AddFiles(t, 1, Seq(file("data/2.parquet"))))))
    // An append carries no condition
    committed(c.commit(Seq(AddFiles(t, 1, Seq(file("data/3.parquet"))))))
    // save to on the old base
    val saveTo = Seq(RetireAll(t), AddFiles(t, 1, Seq(file("data/4.parquet"))))
    conflict(c.commit(saveTo, Seq(NoFileChangeSince(t, base)))) shouldContain "changed at seq"
    // ... and on the current one
    val seq = committed(c.commit(saveTo, Seq(NoFileChangeSince(t, c.head))))
    paths(c.at(seq), t) shouldBe Seq("data/4.parquet")
  }

  test("should let save to survive a schema change") {
    val (c, t) = withTable()
    val base   = c.head
    committed(
      c.commit(
        Seq(
          SetSchema(
            t,
            1,
            Seq(SchemaColumn(Some(0), "id", "long"), SchemaColumn(Some(1), "name", "string"))
          )
        )
      )
    )
    committed(
      c.commit(
        Seq(RetireAll(t), AddFiles(t, 2, Seq(file("data/2.parquet")))),
        Seq(NoFileChangeSince(t, base))
      )
    )
  }

  test("should fail a delete only when a file added since its base can match the predicate") {
    val (c, t) = withTable()
    val base   = c.head
    val f1     = c.latest.files(t).head._1
    val delete = Seq(RetireFiles(t, Seq(f1)), AddFiles(t, 1, Seq(file("data/1b.parquet"))))
    val pred   = Seq(ColumnRange(0, LongValue(10), LongValue(20)))
    // An append outside [10, 20]
    committed(c.commit(Seq(AddFiles(t, 1, Seq(file("data/2.parquet", 50, 60))))))
    // A file with only nulls in the column, and one without statistics
    committed(
      c.commit(
        Seq(
          AddFiles(
            t,
            1,
            Seq(DataFile("data/3.parquet", 5, 1, Seq(ColumnStats(0, NullValue, NullValue, 5))))
          )
        )
      )
    )
    committed(c.commit(delete, Seq(NoMatchingFileSince(t, base, pred))))
    // A file without statistics can match
    val base2 = c.head
    val f2    = c.latest.files(t).find(_._2.file.path == "data/1b.parquet").get._1
    committed(c.commit(Seq(AddFiles(t, 1, Seq(DataFile("data/4.parquet", 5, 1))))))
    conflict(
      c.commit(Seq(RetireFiles(t, Seq(f2))), Seq(NoMatchingFileSince(t, base2, pred)))
    ) shouldContain "may match"
    // Retiring a file that is gone fails whatever the predicate
    conflict(c.commit(Seq(RetireFiles(t, Seq(f1))))) shouldContain "isn't live"
  }

  test("should check schema changes: kept ids, widening only, base version") {
    val (c, t) = withTable()
    val keep   = SchemaColumn(Some(1), "name", "string")
    conflict(
      c.commit(Seq(SetSchema(t, 1, Seq(SchemaColumn(Some(1), "name", "int")))))
    ) shouldContain "can't change"
    conflict(c.commit(Seq(SetSchema(t, 1, Seq(SchemaColumn(Some(7), "x", "int")))))) shouldContain
      "isn't in"
    conflict(c.commit(Seq(SetSchema(t, 2, Seq(keep))))) shouldContain "schema version 1"
    // Drop id, then add a column named id: it gets a new id
    committed(c.commit(Seq(SetSchema(t, 1, Seq(keep)))))
    committed(c.commit(Seq(SetSchema(t, 2, Seq(keep, SchemaColumn(None, "id", "long"))))))
    c.latest.schema(t) shouldBe Seq(1 -> ColumnRow("name", "string"), 2 -> ColumnRow("id", "long"))
    c.latest.columns(t, 1) shouldBe
      Seq(0 -> ColumnRow("id", "int"), 1 -> ColumnRow("name", "string"))
    c.latest.files(t).map(_._2.schemaVersion) shouldBe Seq(1)
    conflict(c.commit(Seq(AddFiles(t, 4, Seq(file("data/2.parquet")))))) shouldContain
      "no schema version"
  }

  test("should clone a table without copying, isolated from its parent") {
    val (c, t) = withTable()
    val fork   = c.head
    committed(c.commit(Seq(CloneTable("t2", t, fork))))
    val t2 = c.latest.tableId("t2").get
    committed(c.commit(Seq(AddFiles(t, 1, Seq(file("data/2.parquet"))))))
    committed(c.commit(Seq(AddFiles(t2, 1, Seq(file("data/3.parquet"))))))
    paths(c.latest, t) shouldBe Seq("data/1.parquet", "data/2.parquet")
    paths(c.latest, t2) shouldBe Seq("data/1.parquet", "data/3.parquet")
    c.latest.schema(t2) shouldBe c.latest.schema(t)
    // Retiring an inherited file leaves the parent alone
    val inherited = c.latest.inheritedFiles(t2).head._1
    committed(c.commit(Seq(RetireFiles(t2, Seq(inherited)))))
    paths(c.latest, t) shouldBe Seq("data/1.parquet", "data/2.parquet")
    paths(c.latest, t2) shouldBe Seq("data/3.parquet")
    // Dropping the parent doesn't change the clone
    committed(c.commit(Seq(DropTable(t))))
    paths(c.latest, t2) shouldBe Seq("data/3.parquet")
    conflict(c.commit(Seq(CloneTable("t3", t, c.head)))) shouldContain "doesn't exist"
  }

  test("should stop clone chains at the maximum depth") {
    val (c, t) = withTable()
    var parent = t
    (1 to CatalogSemantics.maxCloneDepth).foreach { i =>
      committed(c.commit(Seq(CloneTable(s"c${i}", parent, c.head))))
      parent = c.latest.tableId(s"c${i}").get
    }
    paths(c.latest, parent) shouldBe Seq("data/1.parquet")
    conflict(c.commit(Seq(CloneTable("deep", parent, c.head)))) shouldContain "at most"
  }

  test("should name snapshots once, at committed versions") {
    val (c, t) = withTable()
    committed(c.commit(Seq(CreateSnapshot("all", None, 1), CreateSnapshot("one", Some(t), 1))))
    c.latest.snapshot("one") shouldBe Some(SnapshotRow(Some(t), 1))
    conflict(c.commit(Seq(CreateSnapshot("all", None, 2)))) shouldContain "exists"
    conflict(c.commit(Seq(CreateSnapshot("future", None, 5)))) shouldContain "isn't committed"
    conflict(c.commit(Seq(CreateSnapshot("before", Some(t), 0)))) shouldContain
      "doesn't exist at seq 0"
  }

  test("should commit a transaction id at most once") {
    val (c, _) = withTable()
    val tx     = c.transaction(Seq(CreateTable("u", cols)), author = "agent")
    committed(c.commitAll(Seq(tx)).head)
    conflict(c.commitAll(Seq(tx)).head) shouldContain "already committed"
    val row = c.latest.commits.toMap.apply(tx.txId)
    row.author shouldBe "agent"
    row.kind shouldBe "create_table"
  }

  test("should drop only the failing transaction of a group commit") {
    val (c, t)  = withTable()
    val results = c.commitAll(
      Seq(
        c.transaction(Seq(CreateTable("a", cols))),
        c.transaction(Seq(CreateTable("a", cols))),
        c.transaction(Seq(AddFiles(t, 1, Seq(file("data/2.parquet")))))
      )
    )
    committed(results(0)) shouldBe 2
    conflict(results(1)) shouldContain "has the name 'a'"
    committed(results(2)) shouldBe 2
  }

  test("should refuse paths outside the catalog and references to later operations") {
    val (c, t) = withTable()
    Seq(
      "/abs.parquet",
      "../x.parquet",
      "s3://b/x.parquet",
      "data//x",
      "data/x/",
      "file:x",
      "data\\x",
      "data/./x"
    ).foreach { p =>
      conflict(c.commit(Seq(AddFiles(t, 1, Seq(DataFile(p, 1, 1)))))) shouldContain
        "invalid data file path"
    }
    conflict(
      c.commit(Seq(AddFiles(LogId.created(1), 1, Seq.empty), CreateTable("x", cols)))
    ) shouldContain "not before"
    def attach(path: String) = c.commit(Seq(AttachPartitionSet(t, 1, PartitionSet(path, 1, 1, 0L))))
    conflict(attach("data/x.parquet")) shouldContain "invalid partition set path"
    conflict(attach("partition_sets/x.json")) shouldContain "invalid partition set path"
    conflict(attach("partition_sets/../x.parquet")) shouldContain "invalid data file path"
    committed(attach("partition_sets/x.parquet"))
  }

  test("should replay the same state in another process") {
    val (c, t) = withTable()
    committed(c.commit(Seq(CloneTable("t2", t, 1), CreateSnapshot("s", None, 1))))
    val reopened = LogCatalog.open(c.storage)
    reopened.id shouldBe c.id
    reopened.head shouldBe c.head
    (0L to c.head).foreach { seq =>
      val (a, b) = (c.at(seq), reopened.at(seq))
      b.tables.toSeq shouldBe a.tables.toSeq
      b.partitions.toSeq shouldBe a.partitions.toSeq
      b.allColumns.toSeq shouldBe a.allColumns.toSeq
      b.snapshots.toSeq shouldBe a.snapshots.toSeq
      b.commits.toSeq shouldBe a.commits.toSeq
    }
  }

  test("should create a catalog once and open only an existing one") {
    val storage = newStorage()
    intercept[WvletLangException](LogCatalog.open(storage)).statusCode shouldBe
      StatusCode.CATALOG_NOT_FOUND
    LogCatalog.create(storage)
    LogCatalog.exists(storage) shouldBe true
    intercept[WvletLangException](LogCatalog.create(storage)).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
  }

  test("should merge table properties and give a clone its parent's") {
    val (c, t) = withTable()
    val first  = committed(c.commit(Seq(SetProperties(t, Map("a" -> "1", "b" -> "2")))))
    committed(c.commit(Seq(SetProperties(t, Map("b" -> "3")))))
    c.latest.table(t).get.properties shouldBe Map("a" -> "1", "b" -> "3")
    committed(c.commit(Seq(CloneTable("t2", t, c.head))))
    val t2 = c.latest.tableId("t2").get
    committed(c.commit(Seq(SetProperties(t2, Map("a" -> "9")))))
    c.latest.table(t2).get.properties shouldBe Map("a" -> "9", "b" -> "3")
    c.latest.table(t).get.properties shouldBe Map("a" -> "1", "b" -> "3")
    c.at(first).table(t).get.properties shouldBe Map("a" -> "1", "b" -> "2")
    conflict(c.commit(Seq(DropTable(t), SetProperties(t, Map("x" -> "y"))))) shouldContain
      "doesn't exist"
  }

  test("should encode every operation and condition losslessly") {
    val t   = LogId(3, 1, 2)
    val fid = FileId(4, 0, 1, 2)
    val ops = Seq(
      CreateTable("t", cols),
      DropTable(t),
      RenameTable(t, "u"),
      SetSchema(t, 2, Seq(SchemaColumn(Some(0), "a", "long"), SchemaColumn(None, "b", "int"))),
      AddFiles(
        t,
        1,
        Seq(
          DataFile(
            "data/x.parquet",
            3,
            4,
            Seq(ColumnStats(0, StringValue("a"), DoubleValue(1.5), 1))
          )
        )
      ),
      RetireFiles(t, Seq(fid)),
      RetireAll(t),
      CreateSnapshot("s", Some(t), 5),
      CreateSnapshot("all", None, 5),
      CloneTable("c", t, 6),
      SetProperties(t, Map("k" -> "v", "e" -> ""))
    )
    ops.foreach(op => CatalogCodec.decode(CatalogCodec.encode(op)) shouldBe op)
    val conds = Seq(
      NoFileChangeSince(t, 7),
      NoMatchingFileSince(t, 7, Seq(ColumnRange(0, NullValue, LongValue(3))))
    )
    conds.foreach(c => CatalogCodec.decode(CatalogCodec.encode(c)) shouldBe c)
    intercept[WvletLangException](CatalogCodec.decode(LogOperation(99, Seq.empty)))
      .statusCode shouldBe StatusCode.UNSUPPORTED_LOG_FORMAT
  }

  test("should reject an unknown operation at commit without stopping the committer") {
    val (c, _) = withTable()
    val bad    = c.transaction(Seq.empty).copy(operations = Seq(LogOperation(99, Seq.empty)))
    conflict(c.commitAll(Seq(bad)).head) shouldContain "invalid transaction"
    committed(c.commit(Seq(CreateTable("u", cols))))
  }

end LogCatalogTest
