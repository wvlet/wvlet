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
package wvlet.lang.engine.catalog

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Name
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.TableWriter.AlterOp
import wvlet.lang.engine.TableWriter.ColumnSpec
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.distributed.PublishResult
import wvlet.lang.engine.vector.*
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.uni.cloud.iceberg.Iceberg
import wvlet.uni.cloud.iceberg.IcebergCommitUncertain
import wvlet.uni.cloud.iceberg.IcebergSnapshotConflict
import wvlet.uni.cloud.parquet.ParquetException
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.util.zip.GZIPOutputStream
import scala.jdk.CollectionConverters.*

/**
  * A command whose query reads the Iceberg table that it writes, while another writer commits
  * between the query and the commit: the other writer's rows stay, or the command fails
  */
class IcebergConcurrentCommandsTest extends UniTest:
  private val base = Files.createDirectories(
    Path.of(s"target/iceberg-race-test/${System.nanoTime()}")
  )

  private given Context = Context.testGlobalContext(".").getContextOf(CompilationUnit.empty)

  private val schema = Schema(IndexedSeq(Field("k", PType.Int64), Field("v", PType.Int64)))

  private def batches(rows: (Long, Long)*): Seq[Batch] = Seq(
    Batch(
      Array(
        Vec.fromValues(PType.Int64, rows.map(_._1)),
        Vec.fromValues(PType.Int64, rows.map(_._2))
      ),
      rows.size
    )
  )

  private def newRoot(): String = Files.createTempDirectory(base, "t").toString

  private def contentOf(root: String): Seq[Seq[Any]] = IcebergWarehouse(root)
    .table("t")
    .scan(ScanSpec())
    .flatMap(b => (0 until b.size).map(b.row(_).toSeq))
    .toSeq
    .sortBy(_.mkString(","))

  /** Runs `other` once, after the query of a command and before the warehouse writes its rows */
  private class AfterQuery(root: String, other: IcebergWarehouse => Unit)
      extends IcebergWarehouse(root):
    private var pending                 = true
    protected def interruptOnce(): Unit =
      if pending then
        pending = false
        other(IcebergWarehouse(root))

    override def replace(
        key: String,
        schema: Schema,
        batches: Seq[Batch],
        properties: Map[String, String],
        reads: Seq[TableRead]
    ): ManagedTable =
      interruptOnce()
      super.replace(key, schema, batches, properties, reads)

    override def parts(
        key: String,
        schema: Schema,
        filter: Option[ParquetFilter],
        reads: Seq[TableRead]
    ): (Seq[DataFilePart], () => Unit) =
      interruptOnce()
      super.parts(key, schema, filter, reads)

  end AfterQuery

  private def writerOf(w: IcebergWarehouse): TableWriter =
    val engine = WvletEngine()
    w.tables.foreach(engine.catalog.register)
    TableWriter(engine, _ => Some(w))

  private def scan(name: String): Relation =
    val types = schema.fields.map(f => NamedType(Name.termName(f.name), f.ptype.toDataType)).toList
    TableScan(TableName(name), SchemaType(None, Name.typeName(name), types), types, NoSpan)

  private def onlyKeys: Relation = Project(
    scan("t"),
    List(SingleColumn(NameExpr.EmptyName, UnquotedIdentifier("k", NoSpan), NoSpan)),
    NoSpan
  )

  private val commands: Seq[(String, TableWriter => Any)] = Seq(
    "save to"                    -> (_.saveTo("t", scan("t"))),
    "save to with other columns" -> (_.saveTo("t", onlyKeys)),
    "keyed append"               -> (_.appendTo("t", scan("t"), keys = Seq("k"))),
    "merge"                      -> (
      _.mergeInto(
        "t",
        "t",
        scan("t"),
        Seq("k"),
        Seq(MergeClause(MergeKind.Matched, None, MergeAction.Update(Nil), NoSpan))
      )
    ),
    "alter table that rewrites the rows" ->
      (_.alterTable("t", Seq(AlterOp.AddColumn(ColumnSpec("x", PType.Int64, 7L), false))))
  )

  private val others: Seq[(String, IcebergWarehouse => Any)] = Seq(
    "an append"               -> (_.append("t", schema, batches(2L -> 20L))),
    "a replace"               -> (_.replace("t", schema, batches(1L -> 11L))),
    "a new table of its name" -> { w =>
      w.drop("t")
      w.replace("t", schema, batches(1L -> 12L))
    },
    "a new column" -> (addColumn(_))
  )

  private def addColumn(w: IcebergWarehouse): Unit =
    val c = TableAlteration.AddColumn(Field("c", PType.Int64))
    w.alter("t", Seq(c), () => Nil, rewriteFiles = false, Nil)

  for
    (command, run)  <- commands
    (change, other) <- others
  do
    test(s"should keep the rows of ${change} during a ${command} of the same table") {
      val root = newRoot()
      IcebergWarehouse(root).replace("t", schema, batches(1L -> 10L))
      var after = Seq.empty[Seq[Any]]
      val w     = AfterQuery(
        root,
        { o =>
          other(o)
          after = contentOf(root)
        }
      )
      val e = intercept[WvletLangException](run(writerOf(w)))
      e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
      contentOf(root) shouldBe after
    }

  /**
    * Runs `other` with the number of each check of a write, right after it read the table's state
    */
  private class AfterEachCheck(root: String, other: Int => Unit) extends IcebergWarehouse(root):
    var checks = 0

    override private[catalog] def metadataOf(key: String): Option[IcebergRead.Metadata] =
      val m = super.metadataOf(key)
      checks += 1
      other(checks)
      m

  /** Appends a row right after the last check of a replace, when only its commit can notice it */
  private def AfterCheck(root: String): IcebergWarehouse = AfterEachCheck(
    root,
    n =>
      if n == 2 then
        IcebergWarehouse(root).append("t", schema, batches(2L -> 20L))
  )

  for
    onWorkers <- Seq(false, true)
    before    <- Seq(Seq(1L -> 10L), Nil)
    after     <- Seq(Seq(3L -> 30L), Nil)
  do
    test(
      s"should keep a row appended just before the commit of a replace, with ${before
          .size} rows read and ${after.size} written${
          if onWorkers then
            ", by workers"
          else
            ""
        }"
    ) {
      val root = newRoot()
      IcebergWarehouse(root).replace("t", schema, batches(before*))
      val w     = AfterCheck(root)
      val reads = w.table("t").read.toSeq
      if onWorkers then
        val id     = "01TESTREADS"
        val target = w.writeTarget("t", id, false, Map.empty, false, () => reads)
        target.prepare()
        val files = target
          .sink(schema, IndexedSeq(0, 1))
          .write(s"${id}-0-0-", schema, batches(after*).iterator)
        target.publish(target.version(), files) shouldBe PublishResult.Committed
        target.close()
      else
        w.replace("t", schema, batches(after*), Map.empty, reads)
      contentOf(root) shouldBe Seq(Seq(2L, 20L)) ++ after.map((k, v) => Seq(k, v))
    }

  end for

  // Such a replace removes every file, so its commit expects the snapshot that it read
  for
    onWorkers <- Seq(false, true)
    before    <- Seq(Seq(1L -> 10L), Nil)
  do
    test(
      s"should conflict with a row appended just before the commit of a replace that changes the columns, with ${before
          .size} rows read${
          if onWorkers then
            ", by workers"
          else
            ""
        }"
    ) {
      val root = newRoot()
      IcebergWarehouse(root).replace("t", schema, batches(before*))
      val w        = AfterCheck(root)
      val reads    = w.table("t").read.toSeq
      val keys     = Schema(schema.fields.take(1))
      val keyBatch = Batch(Array(Vec.fromValues(PType.Int64, Seq(3L))), 1)
      if onWorkers then
        val id     = "01TESTREADS"
        val target = w.writeTarget("t", id, false, Map.empty, false, () => reads)
        target.prepare()
        val files = target.sink(keys, IndexedSeq(0)).write(s"${id}-0-0-", keys, Iterator(keyBatch))
        target.publish(target.version(), files) match
          case PublishResult.Refused(e) =>
            e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
          case r =>
            fail(s"Unexpected ${r}")
        target.close()
      else
        val e = intercept[WvletLangException] {
          w.replace("t", keys, Seq(keyBatch), Map.empty, reads)
        }
        e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
      contentOf(root) shouldBe (before :+ (2L -> 20L)).map((k, v) => Seq(k, v))
    }

  end for

  for (change, other) <- others do
    test(s"should refuse the files of workers after ${change} of the table that they read") {
      val root = newRoot()
      val w    = IcebergWarehouse(root)
      w.replace("t", schema, batches(1L -> 10L))
      val reads  = w.table("t").read.toSeq
      val id     = "01TESTREADS"
      val target = w.writeTarget("t", id, false, Map.empty, false, () => reads)
      target.prepare()
      val files = target
        .sink(schema, IndexedSeq(0, 1))
        .write(s"${id}-0-0-", schema, batches(3L -> 30L).iterator)
      other(IcebergWarehouse(root))
      val after = contentOf(root)
      target.publish(target.version(), files) match
        case PublishResult.Refused(e) =>
          e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
        case r =>
          fail(s"Unexpected ${r}")
      target.close()
      contentOf(root) shouldBe after
    }

  test("should conflict when another command rewrote a file that a keyed append changes") {
    val root  = newRoot()
    val other = IcebergWarehouse(root)
    other.replace("t", schema, batches(1L -> 10L))
    val w =
      new IcebergWarehouse(root):
        override def replaceFiles(
            key: String,
            schema: Schema,
            files: Seq[String],
            batches: Seq[Batch],
            filter: Option[ParquetFilter],
            reads: Seq[TableRead],
            inserted: Option[InsertedKeys]
        ): ManagedTable =
          other.replace("t", schema, IcebergConcurrentCommandsTest.this.batches(1L -> 11L))
          super.replaceFiles(key, schema, files, batches, filter, reads, inserted)
    other.replace("src", schema, batches(1L -> 12L))
    val e = intercept[WvletLangException](writerOf(w).appendTo("t", scan("src"), keys = Seq("k")))
    e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    contentOf(root) shouldBe Seq(Seq(1L, 11L))
  }

  for (command, run) <- Seq[(String, TableWriter => Any)](
      "keyed append of other rows" -> (_.appendTo("t", scan("src"), keys = Seq("k"))),
      "delete" -> (_.delete("t", Filter(scan("t"), TrueLiteral(NoSpan), NoSpan)))
    )
  do
    test(s"should keep the values of a column added before a ${command} lists the files") {
      val root = newRoot()
      IcebergWarehouse(root).replace("t", schema, batches(1L -> 10L))
      IcebergWarehouse(root).replace("src", schema, batches(1L -> 11L))
      val w = AfterQuery(root, o => addColumn(o))
      val e = intercept[WvletLangException](run(writerOf(w)))
      e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
      contentOf(root) shouldBe Seq(Seq(1L, 10L, null))
      // Run again, the command sees the column
      run(writerOf(w))
      w.table("t").schema.names shouldBe Seq("k", "v", "c")
    }

  test("should not replace a table that another command made again under a name in another case") {
    val root = newRoot()
    IcebergWarehouse(root).replace("T", schema, batches(1L -> 10L))
    val w = AfterQuery(
      root,
      { o =>
        o.drop("t")
        o.replace("t", schema, batches(1L -> 12L))
      }
    )
    val e = intercept[WvletLangException](writerOf(w).saveTo("t", scan("t")))
    e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    contentOf(root) shouldBe Seq(Seq(1L, 12L))
  }

  test("should conflict when the columns change after a write opened its target") {
    val root = newRoot()
    val w    = IcebergWarehouse(root)
    w.replace("t", schema, batches(1L -> 10L))
    val target = w.writeTo("t").get
    target.schema.size shouldBe 2
    // Rows added before the query's scan are read
    w.append("t", schema, batches(2L -> 20L))
    w.checkUnchanged("t", w.readsOf("t", target.read.toSeq))
    addColumn(w)
    val e = intercept[WvletLangException] {
      w.replace("t", schema, batches(1L -> 10L), Map.empty, target.read.toSeq)
    }
    e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    w.table("t").schema.names shouldBe Seq("k", "v", "c")
  }

  test("should append to a table with a unique key that got other rows during the query") {
    val root = newRoot()
    val spec = TableWriter.TableSpec(
      Seq(ColumnSpec("k", PType.Int64), ColumnSpec("v", PType.Int64)),
      Seq(Seq("k"))
    )
    val w      = IcebergWarehouse(root)
    val writer = writerOf(w)
    writer.createTable("t", spec)
    // Another writer commits after the append opened its target, as its query starts
    val engine = WvletEngine()
    engine.catalog.register(w.table("t"))
    val src =
      new MemTable("src", schema, batches(1L -> 10L)):
        override def scan(spec: ScanSpec): Iterator[Batch] =
          IcebergWarehouse(root).append(
            "t",
            IcebergConcurrentCommandsTest.this.schema,
            IcebergConcurrentCommandsTest.this.batches(2L -> 20L)
          )
          super.scan(spec)
    engine.catalog.register(src)
    TableWriter(engine, _ => Some(w)).appendTo("t", scan("src"))
    contentOf(root) shouldBe Seq(Seq(1L, 10L), Seq(2L, 20L))
  }

  /** Runs `other` once, after a command read the files it rewrites and before it replaces them */
  private class BeforeReplace(root: String, keep: Option[Int], other: () => Unit)
      extends IcebergWarehouse(root, keepSnapshots = keep):
    override def replaceFiles(
        key: String,
        schema: Schema,
        files: Seq[String],
        batches: Seq[Batch],
        filter: Option[ParquetFilter],
        reads: Seq[TableRead],
        inserted: Option[InsertedKeys]
    ): ManagedTable =
      other()
      super.replaceFiles(key, schema, files, batches, filter, reads, inserted)

  // Each changes the row of key 1
  private val rewrites: Seq[(String, TableWriter => Any)] = Seq(
    "delete" -> (
      _.delete(
        "t",
        Filter(
          scan("t"),
          Eq(UnquotedIdentifier("k", NoSpan), LongLiteral(1, "1", NoSpan), NoSpan),
          NoSpan
        )
      )
    ),
    "keyed append" -> (_.appendTo("t", scan("src"), keys = Seq("k"))),
    "merge"        -> (
      _.mergeInto(
        "t",
        "t",
        scan("src"),
        Seq("k"),
        Seq(MergeClause(MergeKind.Matched, None, MergeAction.Update(Nil), NoSpan))
      )
    ),
    "change of an incremental model" ->
      (_.applyChanges("t", schema, Nil, Seq(IndexedSeq(1L, 10L) -> 1L))),
    "keyed change of an incremental model" ->
      (_.applyChanges("t", schema, Nil, Seq(IndexedSeq(1L, 10L) -> 1L), keys = Seq("k")))
  )

  // As an engine that deletes merge-on-read does: a delete file, and the data file stays
  private def deleteByFile(root: String, k: Long): Unit =
    Iceberg.deleteRows(IcebergWarehouse(root).pathOf("t"), ParquetFilter.col("k") === k) shouldBe 1L

  private def keysOf(root: String): Seq[Any] = contentOf(root).map(_.head)

  // Rows 1 to 4 in one file, and the row that changes key 1
  private def rewrittenTable(): String =
    val root = newRoot()
    val w    = IcebergWarehouse(root)
    w.replace("t", schema, batches(1L -> 10L, 2L -> 20L, 3L -> 30L, 4L -> 40L))
    w.replace("src", schema, batches(1L -> 11L))
    root

  for
    (command, run) <- rewrites
    deletedBefore  <- Seq(false, true)
  do
    val table =
      if deletedBefore then
        "a table with delete files"
      else
        "a table"
    test(
      s"should not bring back rows of ${table} that another engine deletes during a ${command}"
    ) {
      val root = rewrittenTable()
      if deletedBefore then
        deleteByFile(root, 2)
      var after = Seq.empty[Seq[Any]]
      val w     = BeforeReplace(
        root,
        None,
        { () =>
          deleteByFile(root, 3)
          after = contentOf(root)
        }
      )
      val e = intercept[WvletLangException](run(writerOf(w)))
      e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
      contentOf(root) shouldBe after
      // Run again, the command keeps the delete
      run(writerOf(IcebergWarehouse(root)))
      keysOf(root).contains(3L) shouldBe false
      keysOf(root).contains(4L) shouldBe true
    }

    test(s"should commit a ${command} of ${table} beside an append") {
      val root = rewrittenTable()
      if deletedBefore then
        deleteByFile(root, 2)
      val w = BeforeReplace(
        root,
        None,
        () => IcebergWarehouse(root).append("t", schema, batches(9L -> 90L))
      )
      run(writerOf(w))
      keysOf(root).contains(9L) shouldBe true
      keysOf(root).contains(2L) shouldBe !deletedBefore
    }

  end for

  // Partitioned, so that a write can't commit files that are already written
  private def partitionedTable(): String =
    val root = rewrittenTable()
    IcebergWriter.create(
      IcebergWarehouse(root).pathOf("t"),
      schema,
      batches(1L         -> 10L, 2L -> 10L, 3L -> 10L, 4L -> 10L),
      Map("partition_by" -> "v")
    )
    IcebergWarehouse(root).replace("src", schema, batches(1L -> 10L))
    root

  // A replace that keeps the columns, of the rows of `t` without that of key 1
  private def replaceOnWorkers(w: IcebergWarehouse): Unit =
    val reads  = w.table("t").read.toSeq
    val rows   = w.table("t").scan(ScanSpec()).toSeq
    val id     = "01TESTREADS"
    val target = w.writeTarget("t", id, false, Map.empty, false, () => reads)
    target.prepare()
    try
      val files = target.sink(schema, IndexedSeq(0, 1)).write(s"${id}-0-0-", schema, rows.iterator)
      target.publish(target.version(), files) match
        case PublishResult.Refused(e) =>
          throw e
        case PublishResult.Committed =>
        case r                       =>
          fail(s"Unexpected ${r}")
    finally
      target.close()

  private val replacesOfItself: Seq[(String, IcebergWarehouse => Any)] = Seq(
    "save to of the same table" -> (w => writerOf(w).saveTo("t", scan("t"))),
    "save to by workers"        -> (replaceOnWorkers(_))
  )

  // The commits between two checks, and between the last one and the commit
  for
    (command, run) <-
      rewrites.map((name, f) => name -> ((w: IcebergWarehouse) => f(writerOf(w)))) ++
        replacesOfItself
    partitioned <- Seq(false, true)
    // Workers don't write partitioned tables
    if !partitioned || !command.contains("workers")
    check <- 1 to 3
  do
    val at =
      s"after check ${check} of a ${command}${
          if partitioned then
            " of a partitioned table"
          else
            ""
        }"
    def table() =
      if partitioned then
        partitionedTable()
      else
        rewrittenTable()

    test(s"should keep a delete that another engine commits ${at}") {
      val root  = table()
      var after = Option.empty[Seq[Seq[Any]]]
      val w     = AfterEachCheck(
        root,
        n =>
          if n == check then
            deleteByFile(root, 3)
            after = Some(contentOf(root))
      )
      try
        run(w)
        // It had committed before the delete, or has one check less
        after.foreach(_ => fail("The write should conflict"))
      catch
        case e: WvletLangException =>
          e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
          contentOf(root) shouldBe after.get
          run(IcebergWarehouse(root))
          keysOf(root).contains(3L) shouldBe false
      keysOf(root).contains(4L) shouldBe true
    }

    // The new version of the row would be beside the old one, which the write brings back
    test(s"should not repeat a key that another engine updates ${at}") {
      val root = table()
      var hit  = false
      val w    = AfterEachCheck(
        root,
        n =>
          if n == check then
            hit = true
            Iceberg.updateRows(IcebergWarehouse(root).pathOf("t"), ParquetFilter.col("k") === 3L)(
              (r: Map[String, Any]) => r.updated("v", 33L)
            ) shouldBe 1L
      )
      try
        run(w)
        hit shouldBe false
      catch
        case e: WvletLangException =>
          e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
      contentOf(root).filter(_.head == 3L).size shouldBe 1
    }
  end for

  // One append per check, the last one of which lands before the commit is tried
  for
    (command, run) <- rewrites.map((name, f) => name -> ((w: IcebergWarehouse) => f(writerOf(w))))
    partitioned    <- Seq(false, true)
  do
    test(
      s"should commit a ${command} beside an append after each of its first checks${
          if partitioned then
            ", on a partitioned table"
          else
            ""
        }"
    ) {
      val root =
        if partitioned then
          partitionedTable()
        else
          rewrittenTable()
      val w = AfterEachCheck(
        root,
        n =>
          if n <= 3 then
            IcebergWarehouse(root).append("t", schema, batches((100L + n) -> 10L))
      )
      run(w)
      w.checks > 3 shouldBe true
      val ks = keysOf(root)
      Seq(2L, 3L, 4L, 101L, 102L, 103L).foreach(k => ks.count(_ == k) shouldBe 1)
    }

  test("should give up on a delete after appends before each try, and leave no files") {
    val root          = rewrittenTable()
    def files(): Long =
      Files
        .list(Path.of(IcebergWarehouse(root).pathOf("t"), "data"))
        .iterator
        .asScala
        .count(_.toString.endsWith(".parquet"))
        .toLong
    val before = files()
    val w      = AfterEachCheck(
      root,
      n => IcebergWarehouse(root).append("t", schema, batches((100L + n) -> 10L))
    )
    val e = intercept[WvletLangException](rewrites.head._2(writerOf(w)))
    e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    // The appends', and none of the delete
    files() shouldBe before + w.checks
    keysOf(root).contains(1L) shouldBe true
    w.checks <= IcebergCheckedCommit.MaxCommits + 2 shouldBe true
  }

  test("should try only a commit again that a newer snapshot stopped") {
    val root                                     = rewrittenTable()
    val w                                        = IcebergWarehouse(root)
    def replace()                                = w.checkedCommitOf("t", Nil, Nil)
    def tries(e: Option[Long] => Throwable): Int =
      var n = 0
      intercept[ParquetException] {
        replace().commit(3) { s =>
          n += 1
          throw e(s)
        }
      }
      n
    tries(s => new IcebergSnapshotConflict("t", s, Some(1L))) shouldBe 3
    // It may have landed
    tries(s => IcebergCommitUncertain("t", new IcebergSnapshotConflict("t", s, Some(1L)))) shouldBe
      1
    tries(_ => ParquetException("a file is gone")) shouldBe 1
    // Of the whole table, at the snapshot that was read
    tries(_ => new IcebergSnapshotConflict("t", Some(-5L), Some(1L))) shouldBe 1
  }

  // Compresses the newest metadata file, as some engines write them
  private def compressMetadata(root: String, nameOf: String => String): Unit =
    val folder = Path.of(IcebergWarehouse(root).pathOf("t"), "metadata")
    val names  = Files.list(folder).iterator.asScala.map(_.getFileName.toString).toSeq
    val newest =
      names
        .collect {
          case s"v${v}.metadata.json" if v.forall(_.isDigit) =>
            v.toInt
        }
        .max
    val plain = folder.resolve(s"v${newest}.metadata.json")
    val out   = GZIPOutputStream(Files.newOutputStream(folder.resolve(nameOf(s"v${newest}"))))
    try out.write(Files.readAllBytes(plain))
    finally out.close()
    Files.delete(plain)

  for
    nameOf  <- Seq[String => String](v => s"${v}.gz.metadata.json", v => s"${v}.metadata.json.gz")
    deletes <- Seq(true, false)
  do
    val change =
      if deletes then
        "deletes"
      else
        "appends"
    test(s"should see the ${change} of another engine in metadata files like ${nameOf("v3")}") {
      val root = rewrittenTable()
      deleteByFile(root, 2)
      compressMetadata(root, nameOf)
      val w = BeforeReplace(
        root,
        None,
        { () =>
          if deletes then
            deleteByFile(root, 3)
          else
            IcebergWarehouse(root).append("t", schema, batches(9L -> 90L))
          compressMetadata(root, nameOf)
        }
      )
      def run() = rewrites.head._2(writerOf(w))
      if deletes then
        intercept[WvletLangException](run()).statusCode shouldBe StatusCode.COMMIT_CONFLICT
        keysOf(root) shouldBe Seq(1L, 4L)
      else
        run()
        keysOf(root) shouldBe Seq(3L, 4L, 9L)
    }

  end for

  test("should commit a delete beside appends that expired the snapshot it read") {
    val root = rewrittenTable()
    val w    = BeforeReplace(
      root,
      Some(1),
      { () =>
        val other = IcebergWarehouse(root, keepSnapshots = Some(1))
        other.append("t", schema, batches(8L -> 80L))
        other.append("t", schema, batches(9L -> 90L))
      }
    )
    rewrites.head._2(writerOf(w))
    keysOf(root) shouldBe Seq(2L, 3L, 4L, 8L, 9L)
  }

  /** Runs `query` with `other` committing once a scan of `src`, which it joins, starts */
  private def saveDuring(root: String, other: IcebergWarehouse => Any)(
      save: TableWriter => Any
  ): Unit =
    var pending = true
    val engine  = WvletEngine()
    engine
      .catalog
      .register(
        new MemTable("src", schema, batches(9L -> 90L)):
          override def scan(spec: ScanSpec): Iterator[Batch] =
            if pending then
              pending = false
              other(IcebergWarehouse(root))
            super.scan(spec)
      )
    val w = IcebergWarehouse(root)
    w.tables.foreach(engine.catalog.register)
    save(TableWriter(engine, _ => Some(w)))

  // The rows of `left`, then those of `src`, whose scan starts after that of `left`
  private def withSrc(left: Relation): Relation = Concat(left, scan("src"), NoSpan)

  private def folder(path: String): Relation = FileRef(SingleQuoteString(path, NoSpan), NoSpan)

  for
    (change, other)      <- others
    (names, query, save) <-
      Seq[(String, String => Relation, (TableWriter, String, Relation) => Any)](
        (
          "a folder path to itself",
          folder(_),
          (tw, path, q) => tw.saveToFile(path, q, Map("format" -> "iceberg"))
        ),
        (
          "a folder path to itself, named in two ways",
          path => folder(s"${path}/../t/"),
          (tw, path, q) => tw.saveToFile(path, q, Map("format" -> "iceberg"))
        ),
        (
          "a table to its folder path",
          _ => scan("t"),
          (tw, path, q) => tw.saveToFile(path, q, Map("format" -> "iceberg"))
        ),
        ("a folder path to its table", folder(_), (tw, _, q) => tw.saveTo("t", q))
      )
  do
    test(s"should keep the rows of ${change} during a save of ${names}") {
      val root = newRoot()
      IcebergWarehouse(root).replace("t", schema, batches(1L -> 10L))
      var after = Seq.empty[Seq[Any]]
      val e     = intercept[WvletLangException] {
        saveDuring(
          root,
          { o =>
            other(o)
            after = contentOf(root)
          }
        )(tw =>
          save(
            tw,
            IcebergWarehouse(root).pathOf("t"),
            withSrc(query(IcebergWarehouse(root).pathOf("t")))
          )
        )
      }
      e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
      contentOf(root) shouldBe after
    }

  end for

  test("should not add a key by path that another command added after the check") {
    val root = newRoot()
    val w    = IcebergWarehouse(root)
    val spec = TableWriter.TableSpec(
      Seq(ColumnSpec("k", PType.Int64), ColumnSpec("v", PType.Int64)),
      Seq(Seq("k"))
    )
    writerOf(w).createTable("t", spec)
    val path  = w.pathOf("t")
    val reads = w.table("t").read.toSeq
    w.append("t", schema, batches(1L -> 10L))
    val e = intercept[WvletLangException] {
      IcebergWriter.append(path, schema, batches(1L -> 11L), reads)
    }
    e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    contentOf(root) shouldBe Seq(Seq(1L, 10L))
    IcebergWriter.append(path, schema, batches(2L -> 20L), w.table("t").read.toSeq)
    contentOf(root) shouldBe Seq(Seq(1L, 10L), Seq(2L, 20L))
  }

  test("should save a folder registered under another name with the rows and columns it has now") {
    val root = newRoot()
    val w    = IcebergWarehouse(root)
    w.replace("t", schema, batches(1L -> 10L))
    val engine = WvletEngine()
    w.tables.foreach(engine.catalog.register)
    engine.catalog.registerParquet("alias", w.pathOf("t"))
    engine.execute(scan("alias")).numRows shouldBe 1
    IcebergWarehouse(root).append("t", schema, batches(2L -> 20L))
    addColumn(IcebergWarehouse(root))
    TableWriter(engine, _ => Some(w)).saveTo("t", scan("alias"))
    w.table("t").schema.names shouldBe Seq("k", "v", "c")
    contentOf(root) shouldBe Seq(Seq(1L, 10L, null), Seq(2L, 20L, null))
  }

  test("should replace a folder that the query didn't read, whatever it holds") {
    val root = newRoot()
    IcebergWarehouse(root).replace("t", schema, batches(1L -> 10L))
    val path = IcebergWarehouse(root).pathOf("t")
    saveDuring(root, _.append("t", schema, batches(2L -> 20L)))(
      _.saveToFile(path, scan("src"), Map("format" -> "iceberg"))
    )
    contentOf(root) shouldBe Seq(Seq(9L, 90L))
  }

  test("should not save rows from a listing of the table that is older than the last append") {
    val root = newRoot()
    val w    = IcebergWarehouse(root)
    w.replace("t", schema, batches(1L -> 10L))
    val engine = WvletEngine()
    w.tables.foreach(engine.catalog.register)
    // The registered table keeps the listing of this scan for a while
    engine.execute(scan("t")).numRows shouldBe 1
    IcebergWarehouse(root).append("t", schema, batches(2L -> 20L))
    TableWriter(engine, _ => Some(w)).saveTo("t", scan("t"))
    contentOf(root) shouldBe Seq(Seq(1L, 10L), Seq(2L, 20L))
  }

  test("should tell whether a table keeps its columns, for every type that the engine writes") {
    val types = Seq(
      PType.Bool,
      PType.Int32,
      PType.Int64,
      PType.Float64,
      PType.Str,
      PType.BinaryT,
      PType.Date,
      PType.Timestamp,
      PType.TimestampTz,
      PType.TimeT,
      PType.Decimal(12, 2),
      PType.Decimal(38, 10),
      PType.ListT(PType.Int32),
      PType.MapT(PType.Str, PType.Int64),
      PType.StructT(List("a" -> PType.Str, "b" -> PType.ListT(PType.Float64)))
    )
    val w = IcebergWarehouse(newRoot())
    types.foreach { t =>
      val s = Schema(IndexedSeq(Field("c", t), Field("d", PType.Int64)))
      w.replace("t", s, Nil)
      (t, w.replacedFiles("t", s)) shouldBe (t, Some(Nil))
      Seq(s.fields.reverse, s.fields.take(1), s.fields :+ Field("e", PType.Int64)).foreach(fs =>
        w.replacedFiles("t", Schema(fs)) shouldBe None
      )
    }
  }

  test("should tell a commit that may have landed from one that didn't") {
    val plain   = ParquetException("a file is gone")
    val unclear = IcebergCommitUncertain("t", java.io.IOException("lost"))
    IcebergWriter.mayHaveLanded(IcebergWriter.failed("t", plain)) shouldBe false
    IcebergWriter.mayHaveLanded(IcebergWriter.failed("t", unclear)) shouldBe true
  }

  test("should save a table to itself when uni can't write its partition spec") {
    val root = newRoot()
    val w    = IcebergWarehouse(root)
    w.replace("t", schema, batches(1L -> 10L))
    val newest = Files
      .list(Path.of(w.pathOf("t"), "metadata"))
      .toList
      .asScala
      .filter(_.toString.endsWith(".metadata.json"))
      .maxBy(_.getFileName.toString)
    val json = Files.readString(newest)
    val spec = """"fields":[{"name":"p","transform":"void","source-id":1,"field-id":1000}]"""
    val at   = json.indexOf("\"partition-specs\"")
    Files.writeString(
      newest,
      json.take(at) + json.drop(at).replaceFirst(""""fields":\s*\[\]""", spec)
    )
    Files.readString(newest) shouldContain "void"
    w.replace("t", schema, batches(3L -> 30L), Map.empty, w.table("t").read.toSeq)
    contentOf(root) shouldBe Seq(Seq(3L, 30L))
  }

  test("should replace a table that the query didn't read, whatever it holds") {
    val root = newRoot()
    IcebergWarehouse(root).replace("t", schema, batches(1L -> 10L))
    IcebergWarehouse(root).replace("u", schema, batches(5L -> 50L))
    val w = AfterQuery(root, _.append("t", schema, batches(2L -> 20L)))
    writerOf(w).saveTo("t", scan("u"))
    contentOf(root) shouldBe Seq(Seq(5L, 50L))
  }

  test("should save a table to itself again and again, also with other columns or no rows") {
    val root = newRoot()
    val w    = IcebergWarehouse(root)
    w.replace("t", schema, Nil)
    val writer = writerOf(w)
    writer.saveTo("t", scan("t"))
    contentOf(root) shouldBe Nil
    w.append("t", schema, batches(1L -> 10L, 2L -> 20L))
    (1 to 2).foreach { _ =>
      writer.saveTo("t", scan("t"))
      contentOf(root) shouldBe Seq(Seq(1L, 10L), Seq(2L, 20L))
    }
    writer.saveTo("t", onlyKeys)
    contentOf(root) shouldBe Seq(Seq(1L), Seq(2L))
    w.table("t").schema.names shouldBe Seq("k")
  }

  override protected def afterAll: Unit = FileSystem.deleteRecursively(IOPath.parse(base.toString))

end IcebergConcurrentCommandsTest
