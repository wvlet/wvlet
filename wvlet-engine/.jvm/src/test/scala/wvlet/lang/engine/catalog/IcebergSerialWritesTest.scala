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
import wvlet.lang.engine.distributed.TableTarget
import wvlet.lang.engine.vector.*
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.uni.cloud.iceberg.Iceberg
import wvlet.uni.cloud.parquet.ParquetException
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

/**
  * Every kind of write to an Iceberg table against every kind of commit of another writer, which
  * lands at each step of the write in turn: before it reads the table, between two steps, and
  * between its last check and its commit. The table then has the rows that one of the two serial
  * orders gives, or the write failed with COMMIT_CONFLICT and changed nothing
  */
class IcebergSerialWritesTest extends UniTest:
  private val base = Files.createDirectories(
    Path.of(s"target/iceberg-serial-test/${System.nanoTime()}")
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

  private def nullKey(v: Long): Seq[Batch] = Seq(
    Batch(Array(Vec.fromValues(PType.Int64, Seq(null)), Vec.fromValues(PType.Int64, Seq(v))), 1)
  )

  // The columns and rows
  private type Content = (Seq[String], Seq[String])

  private def contentOf(root: String): Content =
    val w = IcebergWarehouse(root)
    if w.exists("t") then
      val t = w.table("t")
      t.schema.names.toSeq ->
        t.scan(ScanSpec()).flatMap(b => (0 until b.size).map(b.row(_).mkString(","))).toSeq.sorted
    else
      Seq("no table") -> Nil

  /** Runs `other` at step `at` of a write */
  private class Steps(root: String, at: Int, other: () => Unit) extends IcebergWarehouse(root):
    var steps        = 0
    def step(): Unit =
      steps += 1
      if steps == at then
        other()

    override def exists(key: String): Boolean =
      step()
      val e = super.exists(key)
      step()
      e

    override def writeTo(key: String): Option[ManagedTable] =
      step()
      val t = super.writeTo(key)
      step()
      t

    override def readNow(key: String): Option[TableRead] =
      val r = super.readNow(key)
      step()
      r

    override def parts(
        key: String,
        schema: Schema,
        filter: Option[ParquetFilter],
        reads: Seq[TableRead]
    ): (Seq[DataFilePart], () => Unit) =
      val p = super.parts(key, schema, filter, reads)
      step()
      p

    // These write without having read the table's rows
    override def append(key: String, schema: Schema, batches: Seq[Batch]): ManagedTable =
      step()
      super.append(key, schema, batches)

    override def removeRows(key: String, schema: Schema): ManagedTable =
      step()
      super.removeRows(key, schema)

    // Of each check, the last one before the commit too
    override private[catalog] def metadataOf(key: String): Option[IcebergRead.Metadata] =
      val m = super.metadataOf(key)
      step()
      m

  end Steps

  private def writerOf(w: IcebergWarehouse, step: () => Unit = () => ()): TableWriter =
    val engine = WvletEngine()
    w.tables.foreach(engine.catalog.register)
    for (name, rows) <- Seq(
        "both"  -> batches(1L -> 11L, 5L -> 50L),
        "added" -> batches(5L -> 50L),
        "fed"   -> batches(5L -> 50L, 9L -> 99L),
        "nulls" -> nullKey(2L)
      )
    do
      engine
        .catalog
        .register(
          new MemTable(name, schema, rows):
            override def scan(spec: ScanSpec): Iterator[Batch] =
              step()
              super.scan(spec)
        )
    TableWriter(engine, _ => Some(w))

  private def scan(name: String): Relation =
    val types = schema.fields.map(f => NamedType(Name.termName(f.name), f.ptype.toDataType)).toList
    TableScan(TableName(name), SchemaType(None, Name.typeName(name), types), types, NoSpan)

  private def keyIs(k: Long): Expression = Eq(
    UnquotedIdentifier("k", NoSpan),
    LongLiteral(k, k.toString, NoSpan),
    NoSpan
  )

  // The rows of the table with keys that it doesn't have
  private def shifted: Relation = Project(
    scan("t"),
    List(
      SingleColumn(
        UnquotedIdentifier("k", NoSpan),
        ArithmeticBinaryExpr(
          BinaryExprType.Add,
          UnquotedIdentifier("k", NoSpan),
          LongLiteral(100, "100", NoSpan),
          NoSpan
        ),
        NoSpan
      ),
      SingleColumn(NameExpr.EmptyName, UnquotedIdentifier("v", NoSpan), NoSpan)
    ),
    NoSpan
  )

  private def folder(path: String): Relation = FileRef(SingleQuoteString(path, NoSpan), NoSpan)

  // A column of the incoming row in a clause of a merge
  private def incoming(column: String): Expression = DotRef(
    UnquotedIdentifier("new", NoSpan),
    UnquotedIdentifier(column, NoSpan),
    DataType.UnknownType,
    NoSpan
  )

  private def merge(kinds: (MergeKind, MergeAction)*): TableWriter => Any =
    _.mergeInto(
      "t",
      "t",
      scan("both"),
      Seq("k"),
      kinds.map((k, a) => MergeClause(k, None, a, NoSpan))
    )

  private def replaceOnWorkers(w: IcebergWarehouse): Unit =
    val t     = w.writeTo("t").getOrElse(throw noTable)
    val reads = t.read.toSeq
    val rows  = t.scan(ScanSpec()).toSeq
    val id    = "01TESTREADS"
    publish(w.writeTarget("t", id, false, Map.empty, false, () => reads), id, rows)

  private def publish(target: TableTarget, id: String, rows: Seq[Batch]): Unit =
    target.prepare()
    try
      val files = target.sink(schema, IndexedSeq(0, 1)).write(s"${id}-0-0-", schema, rows.iterator)
      target.publish(target.version(), files) match
        case PublishResult.Refused(e) =>
          throw e
        case r =>
          r shouldBe PublishResult.Committed
    finally
      target.close()

  private type Write = (IcebergWarehouse, TableWriter) => Any

  private def pathOf(w: IcebergWarehouse): String = w.pathOf("t")

  private val writes: Seq[(String, Write)] = Seq(
    "append to"                        -> ((_, tw) => tw.appendTo("t", scan("added"))),
    "truncate"                         -> ((_, tw) => tw.truncate("t")),
    "append to its folder"             -> ((w, tw) => tw.appendToFile(pathOf(w), scan("added"))),
    "append of new keys to its folder" -> { (w, _) =>
      val path  = pathOf(w)
      val state = IcebergRead.metadataOf(path).getOrElse(throw noTable).state
      IcebergWriter.appendNew(path, path, schema, batches(5L -> 50L), Nil, state)(w.metadataOf("t"))
    },
    "keyed append"          -> ((_, tw) => tw.appendTo("t", scan("both"), keys = Seq("k"))),
    "keyed append of a key" -> ((_, tw) => tw.appendTo("t", scan("added"), keys = Seq("k"))),
    "keyed append of new keys made from its rows" ->
      ((_, tw) => tw.appendTo("t", shifted, keys = Seq("k"))),
    "merge that only updates" ->
      ((_, tw) => merge(MergeKind.Matched -> MergeAction.Update(Nil))(tw)),
    "merge that inserts" -> (
      (_, tw) =>
        merge(
          MergeKind.Matched   -> MergeAction.Update(Nil),
          MergeKind.Unmatched -> MergeAction.Insert(Nil)
        )(tw)
    ),
    "merge that inserts by assignment" -> { (_, tw) =>
      val sets = schema
        .names
        .map(c => UpdateAssignment(UnquotedIdentifier(c, NoSpan), incoming(c), NoSpan))
      merge(MergeKind.Unmatched -> MergeAction.Insert(sets.toList))(tw)
    },
    "incremental change" ->
      ((_, tw) => tw.applyChanges("t", schema, batches(5L -> 50L), Seq(IndexedSeq(1L, 10L) -> 1L))),
    "keyed incremental change" -> (
      (_, tw) =>
        tw.applyChanges(
          "t",
          schema,
          batches(1L              -> 11L, 5L -> 50L),
          Seq(IndexedSeq(1L, 10L) -> 1L),
          keys = Seq("k")
        )
    ),
    "keyed incremental change that only inserts" ->
      ((_, tw) => tw.applyChanges("t", schema, batches(5L -> 50L), Nil, keys = Seq("k"))),
    "delete"            -> ((_, tw) => tw.delete("t", Filter(scan("t"), keyIs(1), NoSpan))),
    "save to of itself" -> ((_, tw) => tw.saveTo("t", Filter(scan("t"), keyIs(1), NoSpan))),
    "save to of itself with other columns" -> (
      (_, tw) =>
        tw.saveTo(
          "t",
          Project(
            scan("t"),
            List(SingleColumn(NameExpr.EmptyName, UnquotedIdentifier("k", NoSpan), NoSpan)),
            NoSpan
          )
        )
    ),
    "save to of its folder"           -> ((w, tw) => tw.saveTo("t", folder(pathOf(w)))),
    "save to by workers"              -> ((w, _) => replaceOnWorkers(w)),
    "save to of other rows"           -> ((_, tw) => tw.saveTo("t", scan("added"))),
    "alter that adds a filled column" -> (
      (_, tw) => tw.alterTable("t", Seq(AlterOp.AddColumn(ColumnSpec("x", PType.Int64, 7L), false)))
    ),
    "alter that adds a column" ->
      ((_, tw) => tw.alterTable("t", Seq(AlterOp.AddColumn(ColumnSpec("x", PType.Int64), false))))
  )

  private def deleteByFile(w: IcebergWarehouse, k: Long): Unit = Iceberg.deleteRows(
    pathOf(w),
    ParquetFilter.col("k") === k
  )

  private def updateByFile(w: IcebergWarehouse, k: Long): Unit =
    Iceberg.updateRows(pathOf(w), ParquetFilter.col("k") === k)((r: Map[String, Any]) =>
      r.updated("v", 99L)
    )

  private val others: Seq[(String, IcebergWarehouse => Any)] = Seq(
    "an append"                 -> (_.append("t", schema, batches(9L -> 90L))),
    "an insert of the same key" -> { w =>
      w.replace("same", schema, batches(5L -> 51L))
      writerOf(w).appendTo("t", scan("same"), keys = Seq("k"))
    },
    "a delete file of the same row" -> (deleteByFile(_, 1)),
    "a delete file of another row"  -> (deleteByFile(_, 2)),
    "an update of the same row"     -> (updateByFile(_, 1)),
    "an update of another row"      -> (updateByFile(_, 2)),
    "a copy-on-write delete" -> (w => writerOf(w).delete("t", Filter(scan("t"), keyIs(2), NoSpan))),
    "a replace"              -> (_.replace("t", schema, batches(1L -> 12L, 7L -> 70L))),
    "a replace with another column" -> { w =>
      val s = Schema(schema.fields :+ Field("c", PType.Int64))
      val c = Vec.fromValues(PType.Int64, Seq(0L))
      val b = batches(1L -> 12L).head
      w.replace("t", s, Seq(Batch(b.columns :+ c, 1)))
    },
    "a new column" -> (
      _.alter("t", Seq(TableAlteration.AddColumn(Field("c", PType.Int64))), () => Nil, false, Nil)
    ),
    "a drop"                 -> (_.drop("t")),
    "a drop and a new table" -> { w =>
      w.drop("t")
      w.createWith("t", schema, batches(8L -> 80L))
    }
  )

  // Files with keys 1 and 2, and with key 3. Partitioned by v, each row has its own file
  private def newTable(declared: Boolean, partitioned: Boolean): String =
    val root    = Files.createTempDirectory(base, "t").toString
    val w       = IcebergWarehouse(root)
    val columns = Seq(ColumnSpec("k", PType.Int64), ColumnSpec("v", PType.Int64))
    val spec    = TableWriter.TableSpec(columns, Seq(Seq("k")))
    if partitioned then
      val rows = batches(1L -> 10L, 2L -> 20L)
      IcebergWriter.create(w.pathOf("t"), schema, rows, Map("partition_by" -> "v"))
      if declared then
        val json = TableWriter.specToJson(spec)
        val set  = TableAlteration.SetProperty(TableWriter.SpecProperty, json)
        w.alter("t", Seq(set), () => Nil, false, Nil)
    else if declared then
      writerOf(w).createTable("t", spec)
      w.append("t", schema, batches(1L -> 10L, 2L -> 20L))
    else
      w.replace("t", schema, batches(1L -> 10L, 2L -> 20L))
    w.append("t", schema, batches(3L -> 30L))
    root

  private def noTable = StatusCode.TABLE_NOT_FOUND.newException("Table not found: t")

  // The error of `body`, when it fails
  private def failureOf(body: => Any): Option[StatusCode] =
    try
      body
      None
    catch
      case e: WvletLangException =>
        Some(e.statusCode)
      case _: ParquetException =>
        Some(StatusCode.QUERY_EXECUTION_FAILURE)

  // A drop deletes the files that the other writes are reading, which may fail in any way. These
  // read only the columns
  private val readsNoRows = Set("append to", "append to its folder", "truncate")

  for
    (declared, partitioned) <- Seq(false -> false, true -> false, true -> true)
    (write, run)            <- writes
    (change, other)         <- others
    // Partitioned tables differ only in the commit, which writes the files again for each try
    if !partitioned ||
      write != "save to by workers" &&
      Set("an append", "an insert of the same key", "a delete file of the same row")(change)
  do
    test(
      s"${write} beside ${change}${
          if declared then
            ", with a declared key"
          else
            ""
        }${
          if partitioned then
            " on a partitioned table"
          else
            ""
        }"
    ) {
      def writeTo(root: String): Unit =
        val w = IcebergWarehouse(root)
        run(w, writerOf(w))
      def serial(first: String => Any, second: String => Any): Content =
        val root = newTable(declared, partitioned)
        failureOf(first(root))
        failureOf(second(root))
        contentOf(root)
      def changeOf(root: String) = other(IcebergWarehouse(root))
      val orders                 = Set(serial(writeTo, changeOf), serial(changeOf, writeTo))
      val failsAfter             =
        val root = newTable(declared, partitioned)
        changeOf(root)
        failureOf(writeTo(root))

      var at   = 1
      var more = true
      val bad  = List.newBuilder[String]
      while more do
        val root  = newTable(declared, partitioned)
        var after = Option.empty[Content]
        val w     = Steps(
          root,
          at,
          { () =>
            changeOf(root)
            after = Some(contentOf(root))
          }
        )
        val failure = failureOf(run(w, writerOf(w, () => w.step())))
        more = after.isDefined
        val content = contentOf(root)
        val isRight =
          failure match
            case None =>
              orders.contains(content)
            case Some(StatusCode.COMMIT_CONFLICT) =>
              after.contains(content)
            case e =>
              after.contains(content) && (
                e == failsAfter ||
                  change.startsWith("a drop") &&
                  (!readsNoRows(write) || e.contains(StatusCode.FILE_NOT_FOUND))
              )
        // The first step is before the write looks for the table. A write after it, except one that
        // creates tables, must not make the table again
        val isBack =
          change == "a drop" && at > 1 && !write.startsWith("save to") &&
            IcebergWarehouse(root).exists("t")
        if more && (isBack || !isRight) then
          bad +=
            s"step ${at}: ${failure.getOrElse("committed")} ${content}, not ${orders.mkString(
                " or "
              )}"
        at += 1
      end while
      bad.result() shouldBe Nil
    }
  end for

  test("an open session makes a table again that another command dropped before the append") {
    val root   = newTable(declared = false, partitioned = false)
    val writer = writerOf(IcebergWarehouse(root))
    IcebergWarehouse(root).drop("t")
    writer.appendTo("t", scan("added"))
    contentOf(root) shouldBe (Seq("k", "v") -> Seq("5,50"))
  }

  test("an append by workers fails when the table is dropped right before its commit") {
    val root = newTable(declared = false, partitioned = false)
    val w    = IcebergWarehouse(root)
    val id   = "01TESTDROP"
    // The reads are asked for after the target looked for the table
    val target = IcebergTableTarget(
      w,
      "t",
      id,
      append = true,
      reads =
        () =>
          w.drop("t")
          Nil
    )
    failureOf(publish(target, id, batches(5L -> 50L))) shouldBe Some(StatusCode.COMMIT_CONFLICT)
    w.exists("t") shouldBe false
  }

  test("a save by workers of a table to itself fails when the table is dropped after its read") {
    val root = newTable(declared = false, partitioned = false)
    val w    = IcebergWarehouse(root)
    val read = IcebergRead("t", IcebergRead.stateOf(pathOf(w)))
    w.drop("t")
    val target = IcebergTableTarget(w, "t", "01TESTSELF", append = false, reads = () => Seq(read))
    failureOf(publish(target, "01TESTSELF", batches(5L -> 50L))) shouldBe
      Some(StatusCode.COMMIT_CONFLICT)
    w.exists("t") shouldBe false
  }

  test("a save by workers of a table to itself isn't offered to another process") {
    val w    = IcebergWarehouse(newTable(declared = false, partitioned = false))
    val read = IcebergRead("t", IcebergRead.stateOf(pathOf(w)))
    def isResumable(reads: IcebergRead*) =
      IcebergTableTarget(w, "t", "01TESTSELF", append = false, reads = () => reads).isResumable
    isResumable() shouldBe true
    isResumable(read) shouldBe false
  }

  // Runs `write` once for each of its steps, with `other` committing at that step
  private def atEachStep(
      write: (IcebergWarehouse, TableWriter) => Any,
      other: IcebergWarehouse => Any
  )(check: (Option[StatusCode], Seq[String]) => Unit): Unit =
    var at   = 1
    var more = true
    while more do
      val root = newTable(declared = false, partitioned = false)
      var ran  = false
      val w    = Steps(
        root,
        at,
        { () =>
          ran = true
          other(IcebergWarehouse(root))
        }
      )
      val failure = failureOf(write(w, writerOf(w, () => w.step())))
      if ran then
        check(failure, contentOf(root)._2)
      more = ran
      at += 1

  for
    write <- Seq("keyed append", "merge that inserts", "keyed incremental change")
    // Key 2 is in the file that the write puts in place of the one of key 1
    key <- Seq(2L, 9L)
  do
    test(s"${write} never conflicts with an append of key ${key}, which it doesn't write") {
      atEachStep(writes.toMap.apply(write), _.append("t", schema, batches(key -> 90L))) {
        (failure, rows) =>
          failure shouldBe None
          rows.contains(s"${key},90") shouldBe true
          rows.contains("5,50") shouldBe true
      }
    }

  test("a merge never conflicts with an append of an incoming key that it doesn't insert") {
    atEachStep(
      (_, tw) =>
        tw.mergeInto(
          "t",
          "t",
          scan("fed"),
          Seq("k"),
          Seq(
            MergeClause(
              MergeKind.Unmatched,
              Some(LessThan(incoming("v"), LongLiteral(60, "60", NoSpan), NoSpan)),
              MergeAction.Insert(Nil),
              NoSpan
            )
          )
        ),
      _.append("t", schema, batches(9L -> 90L))
    ) { (failure, rows) =>
      failure shouldBe None
      rows.filter(r => r.startsWith("5,") || r.startsWith("9,")) shouldBe Seq("5,50", "9,90")
    }
  }

  test("inserts of a NULL key conflict only in an incremental change, which matches NULLs") {
    def add(w: IcebergWarehouse) = w.append("t", schema, nullKey(1L))
    var conflicts                = 0
    atEachStep((_, tw) => tw.applyChanges("t", schema, nullKey(2L), Nil, keys = Seq("k")), add) {
      (failure, rows) =>
        rows.count(_.startsWith("null,")) shouldBe 1
        if failure.contains(StatusCode.COMMIT_CONFLICT) then
          conflicts += 1
    }
    conflicts > 0 shouldBe true
    atEachStep((_, tw) => tw.appendTo("t", scan("nulls"), keys = Seq("k")), add)((failure, _) =>
      failure shouldBe None
    )
  }

  test("delete beside an append after another engine renamed the column of a declared key") {
    val root = newTable(declared = true, partitioned = false)
    IcebergWarehouse(root).alter(
      "t",
      Seq(TableAlteration.RenameColumn("k", "id")),
      () => Nil,
      false,
      Nil
    )
    val renamed = Schema(IndexedSeq(Field("id", PType.Int64), Field("v", PType.Int64)))
    val w = Steps(root, 5, () => IcebergWarehouse(root).append("t", renamed, batches(9L -> 90L)))
    val types = renamed.fields.map(f => NamedType(Name.termName(f.name), f.ptype.toDataType)).toList
    val t = TableScan(TableName("t"), SchemaType(None, Name.typeName("t"), types), types, NoSpan)
    val isOne = Eq(UnquotedIdentifier("id", NoSpan), LongLiteral(1, "1", NoSpan), NoSpan)
    writerOf(w).delete("t", Filter(t, isOne, NoSpan))
    w.steps >= 5 shouldBe true
    contentOf(root)._2 shouldBe Seq("2,20", "3,30", "9,90")
  }

  override protected def afterAll: Unit = FileSystem.deleteRecursively(IOPath.parse(base.toString))

end IcebergSerialWritesTest
