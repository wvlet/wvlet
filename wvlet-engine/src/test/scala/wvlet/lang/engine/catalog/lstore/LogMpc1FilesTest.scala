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

import wvlet.lang.api.search.TextAnalyzer
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.engine.catalog.ObjectDatabases
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.StoreAccess
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.msgpack.spi.Value
import wvlet.uni.test.UniTest

/** MPC1 files that tables read where they are, outside the database ([[ExternalFiles]]) */
class LogMpc1FilesTest extends UniTest:
  private val schema = Schema(
    IndexedSeq(Field("id", PType.Int64), Field("name", PType.Str), Field("score", PType.Float64))
  )

  private val names = schema.names

  private def batch(rows: Seq[Any]*): Seq[Batch] = batchOf(schema, rows)

  private def batchOf(s: Schema, rows: Seq[Seq[Any]]): Seq[Batch] = Seq(
    Batch(s.fields.indices.map(i => Vec.fromValues(s(i).ptype, rows.map(_(i)))).toArray, rows.size)
  )

  private def newRoot(): String =
    s"target/lstore-mpc1/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def newWarehouse(root: String = newRoot()): LogWarehouse =
    new LogWarehouse(root, LogWarehouse.openOrCreate(root))

  private def rowsOf(t: TableSource, columns: Option[Seq[String]] = None): Seq[Seq[Any]] = t
    .scan(ScanSpec(columns = columns))
    .flatMap(b => (0 until b.size).map(b.row(_).toSeq))
    .toSeq
    .sortBy(_.mkString("|"))

  private def latest(w: LogWarehouse, table: String = "t"): TableSource =
    w.refresh()
    w.table(table)

  private def error(body: => Any): WvletLangException = intercept[WvletLangException](body)

  // A table with one Parquet file and one MPC1 file of two rows each
  private def mixed(): (LogWarehouse, String) =
    val w    = newWarehouse()
    val file = Mpc1TestFiles.write(
      s"${Mpc1TestFiles.folder()}/a.mpc1",
      names,
      Seq(Seq(3L, "c", 3.5), Seq(4L, null, 4))
    )
    w.replace("t", schema, batch(Seq(1L, "a", 1.5), Seq(2L, "b", null)), Map.empty)
    w.refresh()
    w.addFiles("t", file)
    (w, file)

  private val mixedRows = Seq(
    Seq(1L, "a", 1.5),
    Seq(2L, "b", null),
    Seq(3L, "c", 3.5),
    Seq(4L, null, 4.0)
  )

  test("read a table of Parquet and MPC1 files as one") {
    val (w, file) = mixed()
    val t         = latest(w)
    rowsOf(t) shouldBe mixedRows
    rowsOf(t, Some(Seq("score", "id"))) shouldBe
      mixedRows.map(r => Seq(r(2), r(0))).sortBy(_.mkString("|"))
    t.scan(ScanSpec(columns = Some(Nil))).map(_.size).sum shouldBe 4
    t.estimatedRows shouldBe Some(4L)
    t.columnRange("id") shouldBe Some((1L, 4L))
    t.noNulls("id") shouldBe true
    t.noNulls("name") shouldBe false
    // By parts, each file on its own
    val splits = t.scanSplits(ScanSpec()).get
    splits.parts.flatMap(_().map(_.size)).sum shouldBe 4
    splits.rows.sum shouldBe 4L
    splits.close()
    // Statistics prune either kind
    val log = t.asInstanceOf[LogTable]
    log.logFiles.count(_.isExternal) shouldBe 1
    log.logFiles.find(_.isExternal).map(_.path) shouldBe Some(file)
    val own = log.over(log.logFiles.filterNot(_.isExternal))
    rowsOf(own) shouldBe mixedRows.take(2)
    own.getClass.getSimpleName shouldBe "ParquetLogTable"
    rowsOf(log.over(log.logFiles.filter(_.isExternal))) shouldBe mixedRows.drop(2)
    // Another process
    rowsOf(newWarehouse(w.root).table("t")) shouldBe mixedRows
    w.checkNow().issues shouldBe Nil
  }

  test("add the files of a folder or a glob once, and tell what was added") {
    val w   = newWarehouse()
    val dir = Mpc1TestFiles.folder()
    w.replace("t", schema, Nil, Map.empty)
    w.refresh()
    Seq("a", "b", "c").foreach(n =>
      Mpc1TestFiles.write(s"${dir}/${n}.mpc1", names, Seq(Seq(1L, n, 0.5)))
    )
    FileSystem.writeString(s"${dir}/_SUCCESS", "")
    val some = w.addFiles("t", s"${dir}/*b.mpc1")
    (some.files, some.rows, some.skipped) shouldBe (1, 1L, 0)
    some.version.isDefined shouldBe true
    val rest = w.addFiles("t", dir)
    (rest.files, rest.rows, rest.skipped) shouldBe (2, 2L, 1)
    val none = w.addFiles("t", s"${dir}/")
    (none.files, none.skipped, none.version) shouldBe (0, 3, None)
    rowsOf(latest(w), Some(Seq("name"))) shouldBe Seq(Seq("a"), Seq("b"), Seq("c"))
    error(w.addFiles("t", s"${dir}/*.nothing")).statusCode shouldBe StatusCode.FILE_NOT_FOUND
  }

  test("remove the files that a folder or a glob would add, and no hidden ones") {
    val w      = newWarehouse()
    val dir    = Mpc1TestFiles.folder()
    val hidden = s"${dir}/_b.mpc1"
    w.replace("t", schema, Nil, Map.empty)
    w.refresh()
    Seq(s"${dir}/", s"${dir}/*").foreach { files =>
      Seq(s"${dir}/a.mpc1", hidden).foreach { f =>
        Mpc1TestFiles.write(f, names, Seq(Seq(1L, "a", 0.5)))
        w.addFiles("t", f, addAgain = true)
      }
      w.removeFiles("t", files).files shouldBe 1
      w.removeFiles("t", hidden).files shouldBe 1
    }
  }

  test("refuse a file whose values would read as others than they are") {
    val w     = newWarehouse()
    val dir   = Mpc1TestFiles.folder()
    val typed = Schema(
      IndexedSeq(
        Field("i", PType.Int32),
        Field("l", PType.Int64),
        Field("d", PType.Float64),
        Field("b", PType.Bool),
        Field("s", PType.Str),
        Field("day", PType.Date)
      )
    )
    w.replace("t", typed, Nil, Map.empty)
    w.refresh()
    var n                                                     = 0
    def add(columns: Seq[String], rows: Seq[Any]*): Throwable =
      n += 1
      error(w.addFiles("t", Mpc1TestFiles.write(s"${dir}/${n}.mpc1", columns, rows)))
    add(Seq("i"), Seq(1L << 40)).getMessage shouldContain "out of the range of int"
    add(Seq("l"), Seq(1L), Seq("x")).getMessage shouldContain "several types"
    add(Seq("l"), Seq(Value.BigIntegerValue(java.math.BigInteger("18446744073709551615"))))
      .getMessage shouldContain "out of the range of long"
    add(Seq("l"), Seq(1.5)).getMessage shouldContain "values of type double"
    add(Seq("b"), Seq(1L)).getMessage shouldContain "column b is boolean"
    add(Seq("s"), Seq(true)).getMessage shouldContain "column s is string"
    add(Seq("day"), Seq(1L)).getMessage shouldContain "can't hold"
    add(Seq("l", "other"), Seq(1L, 2L)).getMessage shouldContain "no column other"
    add(Seq("other"), Seq(2L)).getMessage shouldContain "no column other"
    FileSystem.writeString(s"${dir}/text.mpc1", "not an MPC1 file, but some text of a length")
    error(w.addFiles("t", s"${dir}/text.mpc1")).statusCode shouldBe StatusCode.CORRUPTED_DATA_FILE
    // Nothing was committed, and older builds still open the database
    w.catalog.protocol.lists(Set(LogProtocol.DataFileMpc1)) shouldBe false
    rowsOf(latest(w)) shouldBe Nil

    val extra = Mpc1TestFiles.write(s"${dir}/extra.mpc1", Seq("i", "other"), Seq(Seq(7L, 8L)))
    w.addFiles("t", extra, ignoreExtra = true).rows shouldBe 1L
    rowsOf(latest(w)) shouldBe Seq(Seq(7, null, null, null, null, null))
  }

  test("refuse a database's own folder, a missing table, and a declared key") {
    val (w, file) = mixed()
    error(w.addFiles("t", s"${w.root}/data")).getMessage shouldContain
      "in the folder of the database"
    error(w.addFiles("nope", file)).statusCode shouldBe StatusCode.TABLE_NOT_FOUND
    ExternalFiles.checkPath("/a/../b.mpc1").isDefined shouldBe true
    ExternalFiles.checkPath("data/x.mpc1").isDefined shouldBe true
    ExternalFiles.checkPath("s3://bucket").isDefined shouldBe true
    ExternalFiles.checkPath("s3://bucket/a/b.mpc1") shouldBe None
    ExternalFiles.checkPath("/a/b.mpc1") shouldBe None
    // A database on an object store must not choose files of this host
    error(ExternalFiles.open(file, "s3://bucket/db/data/1.0.0")).statusCode shouldBe
      StatusCode.PERMISSION_DENIED
  }

  test("read no file outside of the location that the database is in") {
    val store = MemoryObjectStore()
    for team <- Seq("eu", "us") do
      store.put(ObjectUri("mpc1-places", s"${team}/x.mpc1"), team.getBytes("UTF-8"))
    ObjectDatabases.register("s3://mpc1-places", store, StoreAccess())
    def read(team: String, database: String): Seq[String] =
      val path   = s"s3://mpc1-places/${team}/x.mpc1"
      val source = ExternalFiles.open(path, database)
      try
        ExternalFiles.find(path, database) shouldBe Seq(path)
        ExternalFiles.chunks(source).map(String(_, "UTF-8")).toSeq
      finally
        source.close()
    val prev = RemoteAccess.policy
    RemoteAccess.setProcessPolicy(
      RemoteAccessPolicy.allowPrefixes(
        Seq("s3://mpc1-places/"),
        Map("eu" -> "s3://mpc1-places/eu/", "us" -> "s3://mpc1-places/us/")
      )
    )
    try
      val inEu = "s3://mpc1-places/eu/db/data/1.0.0"
      read("eu", inEu) shouldBe Seq("eu")
      error(read("us", inEu)).statusCode shouldBe StatusCode.PERMISSION_DENIED
      error(ExternalFiles.find("s3://mpc1-places/us/*", inEu)).statusCode shouldBe
        StatusCode.PERMISSION_DENIED
      // Nothing confines a database that is in no location
      read("us", "s3://mpc1-places/db/data/1.0.0") shouldBe Seq("us")
    finally
      RemoteAccess.setProcessPolicy(prev)
  }

  test("match columns by the names the file was added with") {
    val (w, _) = mixed()
    w.refresh()
    def alter(changes: TableAlteration*): Unit =
      w.alter("t", changes, () => fail("no rewrite is needed"), rewriteFiles = false)
      w.refresh()
    alter(TableAlteration.RenameColumn("name", "label"))
    rowsOf(w.table("t")) shouldBe mixedRows
    alter(TableAlteration.AddColumn(Field("name", PType.Str)))
    // The new column doesn't read the values of the old one of its name
    rowsOf(w.table("t")) shouldBe mixedRows.map(_ :+ null)
    alter(TableAlteration.DropColumn("score"))
    alter(TableAlteration.AddColumn(Field("score", PType.Float64)))
    rowsOf(w.table("t")) shouldBe mixedRows.map(r => Seq(r(0), r(1), null, null))
    // A file added now has the new names
    val file = Mpc1TestFiles.write(
      s"${Mpc1TestFiles.folder()}/b.mpc1",
      Seq("id", "name", "score"),
      Seq(Seq(5L, "e", 5.5))
    )
    w.addFiles("t", file)
    rowsOf(latest(w)) shouldBe
      mixedRows.map(r => Seq(r(0), r(1), null, null)) :+ Seq(5L, null, "e", 5.5)
    w.checkNow().issues shouldBe Nil
  }

  test("widen a column of an MPC1 file on read") {
    val w = newWarehouse()
    val s = Schema(IndexedSeq(Field("n", PType.Int32)))
    w.replace("t", s, Nil, Map.empty)
    w.refresh()
    w.addFiles(
      "t",
      Mpc1TestFiles.write(s"${Mpc1TestFiles.folder()}/n.mpc1", Seq("n"), Seq(Seq(1L), Seq(null)))
    )
    w.refresh()
    w.alter(
      "t",
      Seq(TableAlteration.WidenColumn("n", PType.Float64)),
      () => fail("no rewrite is needed"),
      rewriteFiles = false
    )
    rowsOf(latest(w)) shouldBe Seq(Seq(1.0), Seq(null)).sortBy(_.mkString("|"))
  }

  test("apply delete files to the rows of an MPC1 file") {
    val (w, _) = mixed()
    w.refresh()
    val key = Schema(IndexedSeq(Field("id", PType.Int64)))
    w.upsertByKey(
      "t",
      schema,
      Seq("id"),
      batchOf(key, Seq(Seq(2L), Seq(3L))),
      batch(Seq(3L, "new", 0.0))
    )
    val expected = Seq(mixedRows(0), Seq(3L, "new", 0.0), mixedRows(3))
    val t        = latest(w)
    t.isInstanceOf[DeletedLogTable] shouldBe true
    rowsOf(t) shouldBe expected
    val splits = t.scanSplits(ScanSpec()).get
    splits.parts.flatMap(_().map(_.size)).sum shouldBe 3
    splits.close()
    w.rewriteFiles("t")
    rowsOf(latest(w)) shouldBe expected
    w.catalog.latest.files(w.catalog.latest.tables.next()._1).exists(_._2.file.isExternal) shouldBe
      false
  }

  test("compact MPC1 files to Parquet, and refuse to add them again") {
    val w    = newWarehouse()
    val file = Mpc1TestFiles.write(
      s"${Mpc1TestFiles.folder()}/a.mpc1",
      names,
      Seq(Seq(3L, "c", 3.5))
    )
    w.replace("t", schema, Nil, Map.empty)
    w.refresh()
    w.addFiles("t", file)
    // One file alone is rewritten too, whatever the size that counts as small
    val r = w.rewriteFiles("t", RewriteOptions().withSmallBytes(1))
    (r.filesBefore, r.filesAfter, r.filesMerged) shouldBe (1, 1, 1)
    val t = latest(w).asInstanceOf[LogTable]
    t.logFiles.map(_.format) shouldBe Seq(None)
    rowsOf(t) shouldBe Seq(Seq(3L, "c", 3.5))
    error(w.addFiles("t", file)).getMessage shouldContain "add_again: true"
    w.addFiles("t", file, addAgain = true).files shouldBe 1
    rowsOf(latest(w)).size shouldBe 2
    FileSystem.exists(IOPath.parse(file)) shouldBe true
  }

  test("leave MPC1 files out of the automatic rewrite") {
    val file =
      (i: Int, format: Option[String]) =>
        FileId(i, 0, 0, 0) -> PartitionRow(DataFile(s"f${i}", 1, 100, format = format), 1)
    val mpc1  = (1 to 40).map(file(_, Some(DataFile.Mpc1)))
    val files = mpc1 ++ (41 to 43).map(file(_, None))
    FileRewrite.groups(files, RewriteOptions().withTiered(true)).flatten.map(_._1.seq) shouldBe
      Seq(41L, 42L, 43L)
    FileRewrite.groups(files, RewriteOptions()).flatten.size shouldBe 43
    val w   = newWarehouse()
    val dir = Mpc1TestFiles.folder()
    w.replace("t", schema, Nil, Map.empty)
    w.refresh()
    (1 to 40).foreach(i => Mpc1TestFiles.write(s"${dir}/${i}.mpc1", names, Seq(Seq(i, "x", 1.0))))
    w.addFiles("t", dir).files shouldBe 40
    w.rewriteIfDue("t") shouldBe None
    w.compactNow()
    newWarehouse(w.root).rewriteIfDue("t") shouldBe None
    rowsOf(latest(w)).size shouldBe 40
  }

  test("never delete a file outside the database") {
    val (w, file)        = mixed()
    val bytes            = FileSystem.readBytes(file).toSeq
    def isThere: Boolean =
      FileSystem.exists(IOPath.parse(file)) && FileSystem.readBytes(file).toSeq == bytes
    def clean(): Unit =
      w.setRetention(None, Some(0.0), Some(1), Some(0.0))
      w.expireNow()
      w.removeOrphansNow()
      w.compactNow()
      w.expireNow()
      isThere shouldBe true
    w.refresh()
    w.cloneTable("copy", "t", None)
    w.refresh()
    w.catalog.createBranch("dev", None)
    // The clone and the branch still read the file
    w.drop("t")
    clean()
    rowsOf(latest(w, "copy")) shouldBe mixedRows
    val dev = newWarehouse(w.root)
    dev.useBranch("dev")
    rowsOf(dev.table("t")) shouldBe mixedRows
    dev.drop("t")
    dev.drop("copy")
    clean()
    w.catalog.dropBranch("dev")
    clean()
    w.drop("copy")
    clean()
    // The passes do delete the table's own files
    w.catalog.database.list("data/", limit = Int.MaxValue) shouldBe Nil
    w.catalog.latest.tables.isEmpty shouldBe true
    w.checkNow().issues shouldBe Nil
  }

  test("restore a dropped table, and one whose MPC1 file was retired, with its rows") {
    val (w, file) = mixed()
    val added     = w.catalog.head
    w.refresh()
    w.drop("t")
    w.restoreTable("t", None, None)
    rowsOf(latest(w)) shouldBe mixedRows
    w.removeFiles("t", file)
    rowsOf(latest(w)) shouldBe mixedRows.take(2)
    w.restoreTable("t", Some(added), None)
    rowsOf(latest(w)) shouldBe mixedRows
    w.expireNow()
    FileSystem.exists(IOPath.parse(file)) shouldBe true
  }

  test("check each entry of a file that was replaced and added again") {
    val (w, file) = mixed()
    w.removeFiles("t", file)
    Mpc1TestFiles.write(file, names, Seq(Seq(9L, "another row", 1.0)))
    w.addFiles("t", file, addAgain = true)
    // The version before still reads the first content
    val issues = w.checkNow().issues
    issues.map(i => (i.kind, i.path)) shouldBe Seq(("data_file", file))
    w.catalog.expire(Some(RetentionPolicy(0, 1)), System.currentTimeMillis() + 1000)
    w.checkNow().issues shouldBe Nil
  }

  test("tell of a file that is gone or replaced, and take it out") {
    val (w, file) = mixed()
    val bytes     = FileSystem.readBytes(file)
    Mpc1TestFiles.write(file, names, Seq(Seq(9L, "another row", 1.0)))
    val replaced = error(rowsOf(latest(w)))
    replaced.statusCode shouldBe StatusCode.CORRUPTED_DATA_FILE
    replaced.getMessage shouldContain "replaced after it was added"
    // Same size, other bytes: found by check
    val other = bytes.clone()
    other(other.length - 1) = (other.last ^ 1).toByte
    FileSystem.writeBytes(file, other)
    w.checkNow().issues.map(i => (i.kind, i.path)) shouldBe Seq(("data_file", file))
    FileSystem.delete(IOPath.parse(file))
    val gone = error(rowsOf(latest(w)))
    gone.statusCode shouldBe StatusCode.CORRUPTED_DATA_FILE
    gone.getMessage shouldContain "remove_files"
    w.checkNow().issues.size shouldBe 1
    error(w.removeFiles("t", s"${file}.no")).getMessage shouldContain "no file outside"
    val removed = w.removeFiles("t", file)
    (removed.files, removed.rows) shouldBe (1, 2L)
    rowsOf(latest(w)) shouldBe mixedRows.take(2)
  }

  test("add the reader feature, also when a partition set lists the files") {
    val (w, _) = mixed()
    LogProtocol.read(w.catalog.database).readerFeatures.keySet shouldBe Set("data_file_mpc1")
    val old = LogProtocol.current.copy(known = LogProtocol.current.known - LogProtocol.DataFileMpc1)
    old.cannotRead(LogProtocol.read(w.catalog.database)).get shouldContain "data_file_mpc1"

    val root = newRoot()
    val c    = LogWarehouse.openOrCreate(root)
    val sets = new LogWarehouse(root, c, maxInlineFileBytes = 1)
    val dir  = Mpc1TestFiles.folder()
    sets.replace("t", schema, batch(Seq(1L, "a", 1.5)), Map.empty)
    sets.refresh()
    LogProtocol.read(c.database).readerFeatures shouldBe Map.empty
    (2 to 4).foreach(i => Mpc1TestFiles.write(s"${dir}/${i}.mpc1", names, Seq(Seq(i, "x", 1.0))))
    sets.addFiles("t", dir)
    LogProtocol.read(c.database).readerFeatures.keySet shouldBe Set("data_file_mpc1")
    rowsOf(latest(sets)).size shouldBe 4
    // From a root, whose sets hold the files, and with the same state hash
    val hash = CatalogStateHash.of(c.latest)
    sets.compactNow()
    val reopened = newWarehouse(root)
    rowsOf(reopened.table("t")).size shouldBe 4
    CatalogStateHash.of(reopened.catalog.latest) shouldBe hash
    reopened.checkNow().issues shouldBe Nil
    sets.addFiles("t", dir).skipped shouldBe 3
  }

  test("keep the entries and partition sets of Parquet files as they were") {
    val f     = DataFile("data/1.0.0/a.parquet", 2, 100, Nil, Some(7))
    val entry = CatalogCodec.dataFile(f)
    entry shouldBe
      LogValue.ArrayValue(
        Seq(
          LogValue.StringValue("data/1.0.0/a.parquet"),
          LogValue.LongValue(2),
          LogValue.LongValue(100),
          LogValue.ArrayValue(Nil),
          LogValue.LongValue(7)
        )
      )
    CatalogCodec.toDataFile(entry) shouldBe f
    val m = f.copy(path = "/plazma/a.mpc1", format = Some(DataFile.Mpc1))
    CatalogCodec.toDataFile(CatalogCodec.dataFile(m)) shouldBe m
    error(CatalogCodec.toDataFile(CatalogCodec.dataFile(m.copy(format = Some("orc")))))
      .getMessage shouldContain "orc"

    val columns                   = Seq(0 -> PType.Int64)
    def hasFormat(b: Array[Byte]) =
      wvlet.uni.cloud.parquet.Parquet.open(b).schema.field(PartitionSets.FormatColumn).isDefined
    val parquet = PartitionSets.encode("1.0.0", 1, columns, Seq(f))
    hasFormat(parquet) shouldBe false
    val both = PartitionSets.encode("1.0.0", 1, columns, Seq(f, m))
    hasFormat(both) shouldBe true
    PartitionSets.decode(both, 1).map(_._2.file) shouldBe Seq(f, m)
    PartitionSets.list(both, 1).map(_._2.file.format) shouldBe Seq(None, Some("mpc1"))
    val rows = Seq(f, m)
      .zipWithIndex
      .map((x, i) => RootFile(FileId(1, 0, 0, i), PartitionRow(x, 1)))
    PartitionSets.decodeRoot(PartitionSets.encodeRoot("1.0.0", rows)).map(_.row.file) shouldBe
      Seq(f, m)
  }

  test("reject entries whose path and format don't agree") {
    def reason(f: DataFile) = CatalogSemantics.checkDataFile(f)
    reason(DataFile("data/a.parquet", 1, 1)) shouldBe None
    reason(DataFile("/a.parquet", 1, 1)).isDefined shouldBe true
    reason(DataFile("/a.mpc1", 1, 1, format = Some("mpc1"))) shouldBe None
    reason(DataFile("data/a.mpc1", 1, 1, format = Some("mpc1"))).isDefined shouldBe true
  }

  test("fail an Iceberg export of a table with MPC1 files, naming rewrite_files") {
    val (w, _) = mixed()
    w.refresh()
    val e = error(w.exportIceberg("t", None))
    e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    e.getMessage shouldContain "mpc1"
    e.getMessage shouldContain "rewrite_files('t')"
    w.rewriteFiles("t")
    w.refresh()
    w.exportIceberg("t", None).toJSON shouldContain "metadata"
  }

  test("leave files outside out of what a branch costs") {
    val (w, _) = mixed()
    w.catalog.createBranch("dev", None)
    val dev = newWarehouse(w.root)
    dev.useBranch("dev")
    val file = Mpc1TestFiles.write(
      s"${Mpc1TestFiles.folder()}/dev.mpc1",
      names,
      Seq(Seq(9L, "z", 0.0))
    )
    dev.addFiles("t", file)
    val usage = BranchUsage.of(w.catalog)("dev")
    (usage.ownFiles, usage.ownBytes) shouldBe (0, 0L)
  }

  test("count no bytes to free for a retired file outside") {
    val (w, file) = mixed()
    w.refresh()
    val before = w.catalog.retiredBytes
    w.removeFiles("t", file).files shouldBe 1
    w.catalog.latest
    w.catalog.retiredBytes shouldBe before
  }

  test("read objects on an object store, from databases there and local ones") {
    val store = MemoryObjectStore()
    LogDatabases.setStore("s3://mpc1-files", store)
    ObjectDatabases.register("s3://mpc1-files", store, StoreAccess())
    val dir = s"s3://mpc1-files/${System.nanoTime()}"
    Seq("a" -> 3L, "b" -> 4L, "sub/c" -> 5L).foreach((n, id) =>
      store.put(
        ObjectUri.parse(s"${dir}/in/${n}.mpc1"),
        Mpc1TestFiles.bytes(names, Seq(Seq(id, n, 1.0))),
        "application/octet-stream"
      )
    )
    val remote = new LogWarehouse(s"${dir}/db", LogWarehouse.create(s"${dir}/db"))
    Seq(remote, newWarehouse()).foreach { w =>
      w.replace("t", schema, batch(Seq(1L, "a", 1.5)), Map.empty)
      w.refresh()
      w.addFiles("t", s"${dir}/in/*.mpc1").files shouldBe 2
      rowsOf(latest(w), Some(Seq("id"))) shouldBe Seq(Seq(1L), Seq(3L), Seq(4L))
      val splits = w.table("t").scanSplits(ScanSpec()).get
      splits.remote shouldBe true
      splits.close()
      w.checkNow().issues shouldBe Nil
      w.removeFiles("t", s"${dir}/in/").files shouldBe 2
      // A folder without its slash, and a scheme in upper case
      w.addFiles("t", s"S3${dir.stripPrefix("s3")}/in", addAgain = true).files shouldBe 2
      w.removeFiles("t", s"${dir}/in").files shouldBe 2
      rowsOf(latest(w)).size shouldBe 1
    }
    // A file that is gone
    remote.addFiles("t", s"${dir}/in/a.mpc1", addAgain = true)
    store.delete(ObjectUri.parse(s"${dir}/in/a.mpc1"))
    val gone = error(rowsOf(latest(remote)))
    gone.statusCode shouldBe StatusCode.CORRUPTED_DATA_FILE
    gone.getMessage shouldContain "remove_files"
    // Neither a file of this host for a database there, nor its own folder
    val local = Mpc1TestFiles.write(
      s"${Mpc1TestFiles.folder()}/a.mpc1",
      names,
      Seq(Seq(1L, "x", 1.0))
    )
    error(remote.addFiles("t", local)).statusCode shouldBe StatusCode.PERMISSION_DENIED
    error(remote.addFiles("t", s"${dir}/db/data")).getMessage shouldContain "in the folder"
    error(remote.addFiles("t", s"S3${dir.stripPrefix("s3")}/db/data")).getMessage shouldContain
      "in the folder"
    val here = newWarehouse()
    here.replace("t", schema, Nil, Map.empty)
    here.refresh()
    for path <- Seq("gs://bucket/a.mpc1", "az://bucket/a.mpc1") do
      val e = error(here.addFiles("t", path))
      e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
      e.getMessage shouldContain "reads local files and s3:// objects"
  }

  test("search a table with a text index whose MPC1 files have no segment") {
    val (w, _) = mixed()
    w.refresh()
    w.createTextIndex("t", Seq("name"), TextAnalyzer.default)
    w.refresh()
    w.buildIndex(TextIndexes, "t").toJSON shouldContain "\"files\""
    w.buildNewIndex(TextIndexes, "t") shouldBe 0
    // A newer Parquet file, with only an MPC1 file between it and the last build
    w.append("t", schema, batch(Seq(5L, "e", 5.5)))
    w.refresh()
    w.buildNewIndex(TextIndexes, "t") shouldBe 1
    rowsOf(latest(w)).size shouldBe 5
    w.checkNow().issues shouldBe Nil
  }

  test("refuse a commit of a file that another one added since the version it read") {
    val w    = newWarehouse()
    val file = Mpc1TestFiles.write(
      s"${Mpc1TestFiles.folder()}/a.mpc1",
      names,
      Seq(Seq(3L, "c", 3.5))
    )
    w.replace("t", schema, Nil, Map.empty)
    w.refresh()
    val other = newWarehouse(w.root)
    val base  = w.catalog.latest
    val id    = base.tables.next()._1
    other.addFiles("t", file)
    // A commit of a view from before the other's
    val add = CatalogOp.AddFiles(id, 1, Seq(DataFile(file, 1, 10, format = Some(DataFile.Mpc1))))
    w.catalog
      .commit(Seq(add), Seq(CatalogCondition.NoFileChangeSince(id, base.seq)))
      .toString shouldContain "Conflict"
    w.addFiles("t", file).skipped shouldBe 1
    rowsOf(latest(w)).size shouldBe 1
  }

end LogMpc1FilesTest
