/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Name
import wvlet.lang.engine.TableWriter.AlterOp
import wvlet.lang.engine.TableWriter.ColumnSpec
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.catalog.ObjectDatabases
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.StoreAccess
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.ViewSource
import wvlet.lang.engine.catalog.WarehouseTable
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
  * A command of one process while another process's command commits between two of its storage
  * calls, wherever that is: both take effect, or the first one fails and changes nothing
  */
class LogConcurrentCommandsTest extends UniTest:
  import LogConcurrentCommandsTest.*

  private given Context = Context.NoContext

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

  private def contentOf(t: TableSource): Seq[(Long, Long)] =
    t.scan(ScanSpec())
      .flatMap(b =>
        (0 until b.size).map(i =>
          (b.column(0).get(i).asInstanceOf[Long], b.column(1).get(i).asInstanceOf[Long])
        )
      )
      .toSeq
      .sorted

  /** A database, and two processes that have it open */
  private class Database(setup: LogWarehouse => Unit):
    private val bucket = s"s3://lstore-concurrent-${ids.incrementAndGet()}"
    private val root   = s"${bucket}/db"
    LogDatabases.setStore(bucket, MemoryObjectStore())
    LogWarehouse.create(root)
    setup(new LogWarehouse(root, LogCatalog.open(LogDatabases.storage(root))))

    val storage = InterruptedStorage(LogDatabases.storage(root))
    val first   = new LogWarehouse(root, LogCatalog.open(storage))
    val second  = new LogWarehouse(root, LogCatalog.open(LogDatabases.storage(root)))

    def reopened(): LogWarehouse =
      new LogWarehouse(root, LogCatalog.open(LogDatabases.storage(root)))

  /**
    * Runs `command` in the first process with `other` in the second one before each of the first
    * one's storage calls in turn, on a new database each time. `check` takes the failure of
    * `command`, if it failed
    */
  private def interrupted(setup: LogWarehouse => Unit)(command: LogWarehouse => Unit)(
      other: LogWarehouse => Unit
  )(check: (LogWarehouse, Option[Throwable]) => Unit): Unit =
    var at    = 1
    var stops = true
    while stops do
      val db = Database(setup)
      db.storage
        .arm(at) {
          // After the first command's commit, it may have nothing left to do
          try
            other(db.second)
          catch
            case _: WvletLangException =>
        }
      val failure =
        try
          command(db.first)
          None
        catch
          case e: WvletLangException =>
            Some(e)
      stops = !db.storage.isArmed
      db.storage.disarm()
      if stops then
        check(db.reopened(), failure)
      at += 1
    // Several storage calls to stop at
    at > 4 shouldBe true

  private def upsert(w: LogWarehouse, k: Long, v: Long): Unit = appendRow(w, Some(k), v, Seq("k"))

  private def appendRow(w: LogWarehouse, k: Option[Long], v: Long, on: Seq[String] = Nil): Unit =
    val engine = WvletEngine()
    w.tables.foreach(engine.catalog.register)
    val row = Batch(
      Array(Vec.fromValues(PType.Int64, Seq(k.orNull)), Vec.fromValues(PType.Int64, Seq(v))),
      1
    )
    engine.catalog.register(MemTable("src", schema, Seq(row)))
    val types = schema.fields.map(f => NamedType(Name.termName(f.name), f.ptype.toDataType)).toList
    val src   = TableScan(
      TableName("src"),
      SchemaType(None, Name.typeName("src"), types),
      types,
      NoSpan
    )
    TableWriter(engine, n => Option.when(n != "src")(w)).appendTo("t", src, keys = on)
    ()

  // Table t with the rows (1, 10) and (5, 50) in a file each, and with declared unique keys
  private def declared(keys: Seq[String]*)(w: LogWarehouse): Unit =
    val columns = schema.fields.map(f => ColumnSpec(f.name, f.ptype))
    val spec    = TableWriter.TableSpec(columns, keys)
    w.replace(
      "t",
      schema,
      batches(1L                   -> 10L),
      Map(TableWriter.SpecProperty -> TableWriter.specToJson(spec))
    )
    w.append("t", schema, batches(5L -> 50L))
    ()

  private def checkConflict(failure: Option[Throwable]): Unit = failure.foreach(
    _.asInstanceOf[WvletLangException].statusCode match
      case StatusCode.COMMIT_CONFLICT | StatusCode.INVALID_ARGUMENT =>
      case other                                                    =>
        fail(s"Unexpected ${other}")
  )

  for on <- Seq(Nil, Seq("v")) do
    test(s"should not append a declared key twice, on (${on.mkString(", ")})") {
      interrupted(declared(Seq("k")))(appendRow(_, Some(2), 20, on))(
        appendRow(_, Some(2), 21, on)
      ) { (w, failure) =>
        contentOf(w.table("t")).map(_._1) shouldBe Seq(1L, 2L, 5L)
        checkConflict(failure)
      }
    }

  test("should check each of two declared keys") {
    val keys = declared(Seq("k"), Seq("v"))
    interrupted(keys)(appendRow(_, Some(2), 20))(appendRow(_, Some(9), 20)) { (w, failure) =>
      contentOf(w.table("t")).count(_._2 == 20L) shouldBe 1
      checkConflict(failure)
    }
  }

  test("should keep appends of declared keys apart from each other from conflicting") {
    val keys = declared(Seq("k"), Seq("v"))
    interrupted(keys)(appendRow(_, Some(2), 20))(appendRow(_, Some(9), 90)) { (w, failure) =>
      failure shouldBe None
      contentOf(w.table("t")) shouldBe Seq(1L -> 10L, 2L -> 20L, 5L -> 50L, 9L -> 90L)
    }
  }

  test("should tell declared keys apart by their range, for every ordered type") {
    // 100 keys of `t`, from `from`
    def keys(t: PType, from: Int): Seq[Any] = (from until from + 100).map { i =>
      t match
        case PType.Str =>
          f"k${i}%05d"
        case PType.Float64 =>
          i + 0.5
        case _: PType.Decimal =>
          java.math.BigDecimal.valueOf(i * 100L + 25, 2)
        case PType.Int32 | PType.Date =>
          i
        case _ =>
          i.toLong
    }
    val types = Seq(
      PType.Str,
      PType.Float64,
      PType.Decimal(12, 2),
      PType.Int32,
      PType.Int64,
      PType.Date,
      PType.Timestamp
    )
    for
      t                <- types
      (other, commits) <- Seq(1000 -> true, 99 -> false)
    do
      val one                                      = Schema(IndexedSeq(Field("k", t)))
      def append(w: LogWarehouse, from: Int): Unit =
        val engine = WvletEngine()
        w.tables.foreach(engine.catalog.register)
        val rows = Batch(Array(Vec.fromValues(t, keys(t, from))), 100)
        engine.catalog.register(MemTable("src", one, Seq(rows)))
        val types = List(NamedType(Name.termName("k"), t.toDataType))
        val src   = TableScan(
          TableName("src"),
          SchemaType(None, Name.typeName("src"), types),
          types,
          NoSpan
        )
        TableWriter(engine, n => Option.when(n != "src")(w)).appendTo("t", src)
        ()
      interrupted { w =>
        val spec = TableWriter.TableSpec(Seq(ColumnSpec("k", t)), Seq(Seq("k")))
        w.replace("t", one, Nil, Map(TableWriter.SpecProperty -> TableWriter.specToJson(spec)))
        ()
      }(append(_, 0))(append(_, other)) { (w, failure) =>
        val rows = w.table("t").scan(ScanSpec()).map(_.size).sum
        if commits then
          (t, failure) shouldBe (t, None)
          (t, rows) shouldBe (t, 200)
        else
          checkConflict(failure)
          (t, rows) shouldBe (t, 100)
      }
    end for
  }

  test("should keep appends of NULL as a declared key from conflicting") {
    interrupted(declared(Seq("k")))(appendRow(_, None, 20))(appendRow(_, None, 21)) {
      (w, failure) =>
        failure shouldBe None
        w.table("t").scan(ScanSpec()).map(_.size).sum shouldBe 4
    }
  }

  test("should find a declared key in files that can't hold the keys of a keyed append or merge") {
    def mergeRow(w: LogWarehouse, k: Long, v: Long, set: MergeAction): Unit =
      val engine = WvletEngine()
      w.tables.foreach(engine.catalog.register)
      engine.catalog.register(MemTable("src", schema, batches(k -> v)))
      given Context = Context.testGlobalContext(".").getContextOf(CompilationUnit.empty)
      val kind      =
        set match
          case _: MergeAction.Insert =>
            MergeKind.Unmatched
          case _ =>
            MergeKind.Matched
      TableWriter(engine, n => Option.when(n != "src")(w)).mergeInto(
        "t",
        "t",
        scan("src"),
        Seq("k"),
        Seq(MergeClause(kind, None, set, NoSpan))
      )
      ()
    def set(column: String, value: Long) = List(
      UpdateAssignment(
        UnquotedIdentifier(column, NoSpan),
        LongLiteral(value, value.toString, NoSpan),
        NoSpan
      )
    )
    val commands = Seq[(Seq[String], LogWarehouse => Unit)](
      // The key 1 is in the file of v = 10
      Seq("k") -> (appendRow(_, Some(1), 50, Seq("v"))),
      Seq("v") -> (appendRow(_, Some(5), 10, Seq("k"))),
      Seq("v") -> (mergeRow(_, 5, 10, MergeAction.Update(set("v", 10)))),
      Seq("k") -> (mergeRow(_, 5, 50, MergeAction.Update(set("k", 1)))),
      Seq("k") -> (mergeRow(_, 7, 70, MergeAction.Insert(set("k", 1))))
    )
    commands
      .zipWithIndex
      .foreach { case ((key, command), i) =>
        val db = Database(declared(key))
        val e  = intercept[WvletLangException](command(db.first))
        (i, e.statusCode) shouldBe (i, StatusCode.INVALID_ARGUMENT)
        contentOf(db.reopened().table("t")) shouldBe Seq(1L -> 10L, 5L -> 50L)
      }
  }

  test("should not insert a key twice when two keyed appends find no row of it") {
    interrupted(_.replace("t", schema, batches(1L -> 10L)))(upsert(_, 2, 20))(upsert(_, 2, 21)) {
      (w, failure) =>
        val rows = contentOf(w.table("t"))
        rows.map(_._1) shouldBe Seq(1L, 2L)
        failure.foreach { e =>
          e.asInstanceOf[WvletLangException].statusCode shouldBe StatusCode.COMMIT_CONFLICT
          rows.last shouldBe (2L -> 21L)
        }
    }
  }

  test("should keep keyed appends of keys apart from each other from conflicting") {
    interrupted(_.replace("t", schema, batches(1L -> 10L)))(upsert(_, 2, 20))(upsert(_, 9, 90)) {
      (w, failure) =>
        failure shouldBe None
        contentOf(w.table("t")) shouldBe Seq(1L -> 10L, 2L -> 20L, 9L -> 90L)
    }
  }

  private def scan(name: String): Relation =
    val types = schema.fields.map(f => NamedType(Name.termName(f.name), f.ptype.toDataType)).toList
    TableScan(TableName(name), SchemaType(None, Name.typeName(name), types), types, NoSpan)

  // In one block, deletes the rows of `t` with key 2, and appends a row to `u`
  private def deleteInBlock(w: LogWarehouse, merge: Boolean): Unit =
    w.beginTransaction()
    var done = false
    try
      val engine = WvletEngine()
      w.tables.foreach(engine.catalog.register)
      engine.catalog.register(MemTable("src", schema, batches(2L -> 0L)))
      val writer = TableWriter(engine, n => Option.when(n != "src")(w))
      if merge then
        val clause    = MergeClause(MergeKind.Matched, None, MergeAction.Delete, NoSpan)
        given Context = Context.testGlobalContext(".").getContextOf(CompilationUnit.empty)
        writer.mergeInto("t", "t", scan("src"), Seq("k"), Seq(clause))
      else
        val cond = Eq(UnquotedIdentifier("k", NoSpan), LongLiteral(2, "2", NoSpan), NoSpan)
        writer.delete("t", Filter(scan("t"), cond, NoSpan))
      w.append("u", schema, batches(0L -> 0L))
      done = true
    finally
      w.endTransaction(publish = done)

  private def twoTables(w: LogWarehouse): Unit =
    w.replace("t", schema, batches(1L -> 10L))
    w.replace("u", schema, Nil)
    ()

  for merge <- Seq(false, true) do
    val statement =
      if merge then
        "merge"
      else
        "delete"

    test(
      s"should conflict when a block's ${statement} matched no row and another command added one"
    ) {
      var conflicts = 0
      interrupted(twoTables)(deleteInBlock(_, merge)) { w =>
        w.append("t", schema, batches(2L -> 20L))
        ()
      } { (w, failure) =>
        failure match
          case Some(e) =>
            conflicts += 1
            e.asInstanceOf[WvletLangException].statusCode shouldBe StatusCode.COMMIT_CONFLICT
            contentOf(w.table("u")) shouldBe Nil
          case None =>
            // The version the block committed at has no row that the statement deletes
            val at = (3L to w.catalog.head)
              .find(v => contentOf(w.tableAtVersion("u", v, "u")).nonEmpty)
              .get
            contentOf(w.tableAtVersion("t", at, "t")) shouldBe Seq(1L -> 10L)
      }
      conflicts > 0 shouldBe true
    }

    test(
      s"should not conflict when another command added rows a block's ${statement} can't match"
    ) {
      interrupted(twoTables)(deleteInBlock(_, merge)) { w =>
        w.append("t", schema, batches(9L -> 90L))
        ()
      } { (w, failure) =>
        failure shouldBe None
        contentOf(w.table("t")) shouldBe Seq(1L -> 10L, 9L -> 90L)
        contentOf(w.table("u")) shouldBe Seq(0L -> 0L)
      }
    }

  end for

  // Adds a column to `t`, whose files a default makes it rewrite, as a block when `inBlock`
  private def addColumn(w: LogWarehouse, default: Any, inBlock: Boolean): Unit =
    val engine = WvletEngine()
    w.tables.foreach(engine.catalog.register)
    val writer = TableWriter(engine, _ => Some(w))
    val op     = AlterOp.AddColumn(ColumnSpec("x", PType.Int64, default), ifNotExists = false)
    if inBlock then
      w.beginTransaction()
      var done = false
      try
        writer.alterTable("t", Seq(op))
        done = true
      finally
        w.endTransaction(publish = done)
    else
      writer.alterTable("t", Seq(op))
      ()

  for
    inBlock <- Seq(false, true)
    default <- Seq(null, 7L)
  do
    val command =
      s"an alter table${
          if default == null then
            ""
          else
            " with a default"
        }${
          if inBlock then
            " in a block"
          else
            ""
        }"

    test(s"should not bring back rows that another command deleted during ${command}") {
      interrupted(_.replace("t", schema, batches(1L -> 10L)))(addColumn(_, default, inBlock)) { w =>
        w.removeRows("t", schema)
        ()
      } { (w, failure) =>
        failure.foreach(
          _.asInstanceOf[WvletLangException].statusCode shouldBe StatusCode.COMMIT_CONFLICT
        )
        contentOf(w.table("t")) shouldBe Nil
      }
    }

    test(s"should not write rows into another table that took the name during ${command}") {
      interrupted { w =>
        w.replace("t", schema, batches(1L -> 10L))
        w.replace("u", schema, batches(5L -> 50L))
        ()
      }(addColumn(_, default, inBlock)) { w =>
        w.rename("t", "old")
        w.rename("u", "t")
        ()
      } { (w, failure) =>
        failure.foreach(
          _.asInstanceOf[WvletLangException].statusCode shouldBe StatusCode.COMMIT_CONFLICT
        )
        contentOf(w.table("t")) shouldBe Seq(5L -> 50L)
        contentOf(w.table("old")) shouldBe Seq(1L -> 10L)
      }
    }

    test(s"should keep the column and rows that another command added during ${command}") {
      interrupted(_.replace("t", schema, batches(1L -> 10L)))(addColumn(_, default, inBlock)) { w =>
        val engine = WvletEngine()
        w.refresh()
        w.tables.foreach(engine.catalog.register)
        TableWriter(engine, _ => Some(w)).alterTable(
          "t",
          Seq(AlterOp.AddColumn(ColumnSpec("y", PType.Int64), ifNotExists = false))
        )
        w.refresh()
        w.append("t", w.table("t").schema, w.table("t").scan(ScanSpec()).toSeq)
        ()
      } { (w, failure) =>
        failure.foreach(
          _.asInstanceOf[WvletLangException].statusCode shouldBe StatusCode.COMMIT_CONFLICT
        )
        w.table("t").schema.names.contains("y") shouldBe true
        contentOf(w.table("t")) shouldBe Seq(1L -> 10L, 1L -> 10L)
      }
    }

  end for

  for
    (what, op) <- Seq(
      "sets another column not null" -> AlterOp.SetNotNull("k"),
      // Rewrites the files
      "adds a column with a default" ->
        AlterOp.AddColumn(ColumnSpec("x", PType.Int64, 7L), ifNotExists = false)
    )
    inBlock <- Seq(false, true)
  do
    val command =
      if inBlock then
        s"a block ${what}"
      else
        s"a statement ${what}"
    test(s"should keep the default that another command sets while ${command}") {
      var set       = false
      var conflicts = 0
      interrupted { w =>
        set = false
        w.replace("t", schema, batches(1L -> 10L))
        ()
      } { w =>
        val engine = WvletEngine()
        w.tables.foreach(engine.catalog.register)
        val writer = TableWriter(engine, _ => Some(w))
        if inBlock then
          w.beginTransaction()
          var done = false
          try
            // Two statements on one table don't conflict with each other
            writer.alterTable("t", Seq(op))
            writer.alterTable("t", Seq(AlterOp.DropNotNull("v")))
            done = true
          finally
            w.endTransaction(publish = done)
        else
          writer.alterTable("t", Seq(op))
          ()
      } { w =>
        val engine = WvletEngine()
        w.refresh()
        w.tables.foreach(engine.catalog.register)
        TableWriter(engine, _ => Some(w)).alterTable(
          "t",
          Seq(AlterOp.SetDefault("v", 5L, PType.Int64))
        )
        set = true
      } { (w, failure) =>
        failure.foreach { e =>
          conflicts += 1
          e.asInstanceOf[WvletLangException].statusCode shouldBe StatusCode.COMMIT_CONFLICT
        }
        val t    = w.table("t").asInstanceOf[WarehouseTable]
        val spec = t
          .properties
          .get(TableWriter.SpecProperty)
          .filter(_.nonEmpty)
          .map(TableWriter.specFromJson(_, t.schema))
        def column(name: String) = spec.flatMap(_.columns.find(_.name == name))
        column("v").map(_.default) shouldBe
          Some(
            if set then
              5L
            else
              null
          )
        failure.isEmpty shouldBe
          column("k").exists(_.notNull) || column("x").exists(_.default == 7L)
      }
      conflicts > 0 shouldBe true
    }
  end for

  test("should restore the version it names while the table changes") {
    var restored = Seq.empty[(Long, Long)]
    // Version 2 has no rows, as the table when the restore starts
    interrupted { w =>
      w.replace("t", schema, batches(1L -> 10L))
      w.removeRows("t", schema)
      ()
    } { w =>
      restored = contentOf(w.restoreTable("t", Some(2), None)._1)
    } { w =>
      w.append("t", schema, batches(2L -> 20L))
      ()
    } { (w, failure) =>
      if failure.isEmpty then
        restored shouldBe Nil
      else
        contentOf(w.table("t")) shouldBe Seq(2L -> 20L)
    }
  }

  test("should restore the version of a dropped table it names while another restore runs") {
    var restored = Seq.empty[(Long, Long)]
    interrupted { w =>
      w.replace("t", schema, batches(1L -> 10L))
      w.drop("t")
      ()
    } { w =>
      restored = contentOf(w.restoreTable("t", Some(1), None)._1)
    } { w =>
      w.restoreTable("t", None, None)
      w.append("t", schema, batches(2L -> 20L))
      ()
    } { (_, failure) =>
      failure shouldBe None
      restored shouldBe Seq(1L -> 10L)
    }
  }

  test("should keep rows appended to a dropped table right after its restore") {
    var appended = false
    interrupted { w =>
      w.replace("t", schema, batches(1L -> 10L))
      w.drop("t")
      appended = false
    } { w =>
      w.restoreTable("t", Some(1), None)
      ()
    } { w =>
      // Fails until the restore has committed
      w.append("t", schema, batches(2L -> 20L))
      appended = true
    } { (w, failure) =>
      failure shouldBe None
      contentOf(w.table("t")) shouldBe Seq(1L -> 10L) ++ Option.when(appended)(2L -> 20L)
    }
  }

  test("should not report a committed write as failed when its table got another name") {
    interrupted(_.replace("t", schema, batches(1L -> 10L))) { w =>
      w.append("t", schema, batches(2L -> 20L))
      ()
    } { w =>
      w.rename("t", "u")
      ()
    } { (w, failure) =>
      contentOf(w.table("u")).size shouldBe (
        if failure.isDefined then
          1
        else
          2
      )
    }
  }

  // Every row of `t`, whose files must all have the table's three columns
  private def wide(w: LogWarehouse): Seq[Seq[Any]] = w
    .table("t")
    .scan(ScanSpec())
    .flatMap(b => (0 until b.size).map(i => (0 until 3).map(b.column(_).get(i))))
    .toSeq
    .sortBy(_.head.asInstanceOf[Long])

  private def addColumn(w: LogWarehouse): Unit =
    w.alter(
      "t",
      Seq(TableAlteration.AddColumn(Field("w", PType.Int64))),
      () => Nil,
      rewriteFiles = false
    )
    ()

  test("should not write rows without a column that another command added") {
    Seq[LogWarehouse => Unit](
      _.append("t", schema, batches(2L -> 20L)),
      upsert(_, 2, 20),
      upsert(_, 1, 11)
    ).foreach { write =>
      var refused = 0
      interrupted(_.replace("t", schema, batches(1L -> 10L)))(write)(addColumn) { (w, failure) =>
        failure.foreach { e =>
          refused += 1
          e.asInstanceOf[WvletLangException].statusCode shouldBe StatusCode.COMMIT_CONFLICT
          wide(w) shouldBe Seq(Seq(1L, 10L, null))
        }
        // The column is there unless the write had committed before its first stop
        if w.table("t").schema.size == 3 then
          wide(w).map(_.last).distinct shouldBe Seq(null)
      }
      refused > 0 shouldBe true
    }
  }

  test("should not keep a deleted name by deleting every row of a table renamed meanwhile") {
    interrupted(_.replace("t", schema, batches(1L -> 10L))) { w =>
      w.removeRows("t", schema)
      ()
    } { w =>
      w.rename("t", "u")
      ()
    } { (w, failure) =>
      w.tables.map(_.name) shouldBe Seq("u")
      contentOf(w.table("u")).isEmpty shouldBe failure.isEmpty
    }
  }

  test("should not report a committed write as failed when its version has expired since") {
    interrupted(_.replace("t", schema, batches(1L -> 10L))) { w =>
      w.replace("t", schema, batches(2L -> 20L))
      ()
    } { w =>
      w.append("t", schema, batches(3L -> 30L))
      w.append("t", schema, batches(4L -> 40L))
      w.catalog
        .expire(Some(RetentionPolicy(0, 1, 0)), System.currentTimeMillis() + 4 * 24 * 3600 * 1000L)
      ()
    } { (w, failure) =>
      failure.foreach { e =>
        // A pass so late also discards changes that were staged before it
        e.getMessage.contains("were discarded") ||
        e.asInstanceOf[WvletLangException].statusCode == StatusCode.COMMIT_CONFLICT shouldBe true
        contentOf(w.table("t")).map(_._1) shouldBe Seq(1L, 3L, 4L)
      }
    }
  }

  test("should forget a table it made that another command dropped before the next refresh") {
    val db = Database(_ => ())
    db.second.replace("other", schema, batches(9L -> 90L))
    db.first.replace("t", schema, batches(1L -> 10L))
    db.first.replace("v", schema, batches(1L -> 10L))
    db.first.rename("v", "u")
    db.second.drop("t")
    db.second.drop("u")
    db.first.refresh()._2.sorted shouldBe Seq("t", "u", "v")
  }

  test("should forget the new name of a table renamed while it wrote, once that is dropped") {
    val underNewName = (1 to 8).count { at =>
      val db = Database(_.replace("t", schema, batches(1L -> 10L)))
      db.storage
        .arm(at) {
          db.second.rename("t", "u")
          ()
        }
      val name =
        try
          db.first.append("t", schema, batches(2L -> 20L)).name
        catch
          case _: WvletLangException =>
            ""
      db.storage.disarm()
      if name == "u" then
        db.second.drop("u")
        db.first.refresh()._2 shouldContain "u"
      name == "u"
    }
    underNewName > 0 shouldBe true
  }

  test("should say that a dropped table's version expired when only a snapshot retains it") {
    val db = Database(_ => ())
    val w  = db.first
    w.replace("t", schema, batches(1L -> 10L))
    w.createSnapshot("s")
    w.append("t", schema, batches(2L -> 20L))
    w.drop("t")
    (1 to 3).foreach(i => w.replace("o", schema, batches(i.toLong -> 0L)))
    w.catalog
      .expire(Some(RetentionPolicy(0, 1, 0)), System.currentTimeMillis() + 4 * 24 * 3600 * 1000L)
    val e = intercept[WvletLangException](w.restoreTable("t", Some(1), None))
    e.statusCode shouldBe StatusCode.VERSION_EXPIRED
    e.getMessage shouldContain "whose log has expired"
  }

  // The queries of the tests below read `t` in the version registered when they start
  private def writing(w: LogWarehouse)(run: TableWriter => TableSource): Unit =
    val engine = WvletEngine()
    w.tables.foreach(engine.catalog.register)
    engine.catalog.register(MemTable("src", schema, batches(5L -> 50L)))
    engine.catalog.register(ViewSource("seen", schema, scan("t")))
    run(TableWriter(engine, n => Option.when(n != "src")(w)))
    ()

  private val key                   = UnquotedIdentifier("k", NoSpan)
  private def longLit(n: Long)      = LongLiteral(n, n.toString, NoSpan)
  private def inTable(name: String) = InRelation(key, keysOf(scan(name)), NoSpan)
  private def keysOf(r: Relation)   = Project(r, List(SingleColumn(key, key, NoSpan)), NoSpan)

  private def isConflict(e: Throwable): Unit =
    e.asInstanceOf[WvletLangException].statusCode shouldBe StatusCode.COMMIT_CONFLICT

  for (how, query) <- Seq[(String, () => Relation)](
      "its table"        -> (() => scan("t")),
      "a view of it"     -> (() => scan("seen")),
      "it in a subquery" -> (() => Filter(scan("t"), inTable("t"), NoSpan))
    )
  do
    test(s"should not lose a concurrent append in a save that reads ${how}") {
      var conflicts = 0
      interrupted(_.replace("t", schema, batches(1L -> 10L)))(w =>
        writing(w)(_.saveTo("t", query()))
      )(_.append("t", schema, batches(2L -> 20L))) { (w, failure) =>
        contentOf(w.table("t")) shouldBe Seq(1L -> 10L, 2L -> 20L)
        failure.foreach { e =>
          conflicts += 1
          isConflict(e)
        }
      }
      conflicts > 0 shouldBe true
    }

  // Table t whose spec, as `create table` stores it, has the default `v` of column v
  private def createTable(w: LogWarehouse, v: Any): Unit =
    val spec = TableWriter.TableSpec(
      Seq(ColumnSpec("k", PType.Int64), ColumnSpec("v", PType.Int64, v))
    )
    w.replace(
      "t",
      schema,
      batches(1L                   -> 10L),
      Map(TableWriter.SpecProperty -> TableWriter.specToJson(spec))
    )
    ()

  private def alter(w: LogWarehouse, op: AlterOp): Unit =
    w.refresh()
    writing(w)(_.alterTable("t", Seq(op)))

  test("should run a save of a table's own rows while another command sets a default") {
    interrupted(createTable(_, 1L))(w => writing(w)(_.saveTo("t", scan("t"))))(
      alter(_, AlterOp.SetDefault("v", 5L, PType.Int64))
    ) { (w, failure) =>
      failure shouldBe None
      contentOf(w.table("t")) shouldBe Seq(1L -> 10L)
    }
  }

  test("should run two alters at once that leave a table without constraints") {
    interrupted(createTable(_, null))(alter(_, AlterOp.DropNotNull("v")))(
      alter(_, AlterOp.DropNotNull("k"))
    )((_, failure) => failure shouldBe None)
  }

  test("should not lose a default while another command renames its column") {
    interrupted(createTable(_, null))(alter(_, AlterOp.SetDefault("v", 5L, PType.Int64)))(
      alter(_, AlterOp.RenameColumn("v", "u"))
    ) { (w, failure) =>
      val t = w.table("t").asInstanceOf[WarehouseTable]
      if failure.isEmpty then
        TableWriter
          .specFromJson(t.properties(TableWriter.SpecProperty), t.schema)
          .columns
          .last
          .default shouldBe 5L
    }
  }

  test("should notice a target that only a subquery's filter reads") {
    interrupted(_.replace("t", schema, batches(1L -> 10L)))(w =>
      writing(w)(_.saveTo("t", Filter(scan("src"), Not(inTable("t"), NoSpan), NoSpan)))
    )(_.append("t", schema, batches(5L -> 51L))) { (w, failure) =>
      val rows = contentOf(w.table("t"))
      failure match
        case Some(e) =>
          isConflict(e)
          rows shouldBe Seq(1L -> 10L, 5L -> 51L)
        case None =>
          // The append came after the save
          rows shouldBe Seq(5L -> 50L, 5L -> 51L)
    }
  }

  test("should fail a save whose table another command replaced by one of the same name") {
    interrupted(_.replace("t", schema, batches(1L -> 10L)))(w =>
      writing(w)(_.saveTo("t", scan("t")))
    ) { w =>
      w.drop("t")
      w.replace("t", schema, batches(7L -> 70L))
      ()
    } { (w, failure) =>
      failure.foreach(isConflict)
      contentOf(w.table("t")) shouldBe Seq(7L -> 70L)
    }
  }

  test("should replace whatever is there in a save that doesn't read its table") {
    // The other command commits while the save's query runs, before the save opens its transaction
    val db = Database(_.replace("t", schema, batches(1L -> 10L)))
    writing(db.first) { writer =>
      db.second.append("t", schema, batches(2L -> 20L))
      writer.saveTo("t", scan("src"))
    }
    contentOf(db.reopened().table("t")) shouldBe Seq(5L -> 50L)
  }

  test("should check a write from the version it listed, whatever another statement listed") {
    val db         = Database(_.replace("t", schema, batches(1L -> 10L)))
    val w          = db.first
    val read       = w.readNow("t").toSeq
    val (parts, _) = w.parts("t", schema, None, read)
    db.second.append("t", schema, batches(2L -> 20L))
    // Another statement of the same session
    w.parts("t", schema, None, w.readNow("t").toSeq)
    isConflict(
      intercept[WvletLangException](
        w.replaceFiles("t", schema, parts.map(_.filePath), batches(1L -> 11L), None, read)
      )
    )
    isConflict(
      intercept[WvletLangException](w.insertUnmatched("t", schema, batches(2L -> 21L), None, read))
    )
    contentOf(db.reopened().table("t")) shouldBe Seq(1L -> 10L, 2L -> 20L)
  }

  test("should not take a change of a table's properties for one of its rows in a block") {
    val db = Database(_.replace("t", schema, batches(1L -> 10L)))
    writing(db.first) { writer =>
      db.second.setRetention(Some("t"), Some(1.0), Some(5))
      db.first.beginTransaction()
      val t = writer.appendTo("t", scan("t"), keys = Seq("k"))
      db.first.endTransaction(publish = true)
      t
    }
    contentOf(db.reopened().table("t")) shouldBe Seq(1L -> 10L)
  }

  test("should not overwrite a concurrent update in a keyed append that reads its table") {
    // Adds 1 to the value of every row
    val next = Project(
      scan("t"),
      List(
        SingleColumn(key, key, NoSpan),
        SingleColumn(
          UnquotedIdentifier("v", NoSpan),
          ArithmeticBinaryExpr(
            BinaryExprType.Add,
            UnquotedIdentifier("v", NoSpan),
            longLit(1),
            NoSpan
          ),
          NoSpan
        )
      ),
      NoSpan
    )
    interrupted(_.replace("t", schema, batches(1L -> 10L)))(w =>
      writing(w)(_.appendTo("t", next, keys = Seq("k")))
    )(upsert(_, 1, 100)) { (w, failure) =>
      val rows = contentOf(w.table("t"))
      failure match
        case Some(e) =>
          isConflict(e)
          rows shouldBe Seq(1L -> 100L)
        case None =>
          Seq(Seq(1L -> 100L), Seq(1L -> 101L)) shouldContain rows
    }
  }

  // Runs `command`, which makes table `n`, while the other process makes it. `check` also takes
  // whether the other one did
  private def racingToMake(command: TableWriter => TableSource)(
      check: (Seq[(Long, Long)], Option[Throwable], Boolean) => Unit
  ): Unit =
    var made = false
    interrupted(_ => ())(w => writing(w)(command)) { w =>
      w.createWith("n", schema, batches(2L -> 20L))
      made = true
    } { (w, failure) =>
      check(contentOf(w.table("n")), failure, made)
      made = false
    }

  test("should not take over a table made meanwhile in an append to a new name") {
    racingToMake(_.appendTo("n", scan("src"))) { (rows, failure, made) =>
      failure.foreach(isConflict)
      failure.isDefined shouldBe made
      rows shouldBe
        Seq(
          if made then
            2L -> 20L
          else
            5L -> 50L
        )
    }
  }

  test("should keep a table made meanwhile in a save if not exists") {
    racingToMake(_.saveTo("n", scan("src"), ifNotExists = true)) { (rows, failure, made) =>
      failure shouldBe None
      rows shouldBe
        Seq(
          if made then
            2L -> 20L
          else
            5L -> 50L
        )
    }
  }

  test("should delete by a subquery over every file of the table itself") {
    val db = Database { w =>
      w.replace("t", schema, batches(1L -> 2L))
      w.append("t", schema, batches(2L -> 9L))
      ()
    }
    // Rows whose key is a value of another row, which is in another file
    val values = Project(
      scan("t"),
      List(SingleColumn(key, UnquotedIdentifier("v", NoSpan), NoSpan)),
      NoSpan
    )
    writing(db.first)(_.delete("t", Filter(scan("t"), InRelation(key, values, NoSpan), NoSpan)))
    contentOf(db.reopened().table("t")) shouldBe Seq(1L -> 2L)
  }

  test("should not delete a row that the subquery of the delete didn't see") {
    // Deletes the row of key 1, and the rows that aren't in the table itself, so no other one
    val gone = Or(Eq(key, longLit(1), NoSpan), Not(inTable("t"), NoSpan), NoSpan)
    interrupted { w =>
      w.replace("t", schema, batches(1L -> 10L))
      w.append("t", schema, batches(2L -> 20L))
      ()
    }(w => writing(w)(_.delete("t", Filter(scan("t"), gone, NoSpan))))(
      _.append("t", schema, batches(3L -> 30L))
    ) { (w, failure) =>
      failure.foreach(isConflict)
      val kept = Seq(2L -> 20L, 3L -> 30L)
      contentOf(w.table("t")) shouldBe (
        if failure.isEmpty then
          kept
        else
          (1L -> 10L) +: kept
      )
    }
  }

  test("should not drop a table created in a schema while the schema is dropped") {
    var created = false
    interrupted { w =>
      w.createSchema("s")
      created = false
    }(_.dropSchema("s")) { w =>
      // Fails once the schema is dropped
      w.replace("s.t", schema, batches(1L -> 10L))
      created = true
    } { (w, failure) =>
      failure.isDefined shouldBe created
      if created then
        contentOf(w.table("s.t")) shouldBe Seq(1L -> 10L)
      else
        w.hasSchema("s") shouldBe false
    }
  }

  test("should name the workspaces that keep a schema from being dropped") {
    val w =
      Database { w =>
        w.createSchema("s")
        w.createWorkspace("s.docs", Map.empty, ifNotExists = false)
        w.replace("s.t", schema, batches(1L -> 10L))
        ()
      }.first
    intercept[WvletLangException](w.dropSchema("s", cascade = true)).getMessage shouldContain
      "still has workspaces (s.docs)"
    contentOf(w.table("s.t")) shouldBe Seq(1L -> 10L)
    w.dropWorkspace("s.docs", ifExists = false)
    w.dropSchema("s", cascade = true) shouldBe Seq("s.t")
    w.hasSchema("s") shouldBe false
  }

  test("should add the rows of a file once when two processes add it") {
    val folder = s"s3://lstore-concurrent-files/${System.nanoTime()}"
    val store  = MemoryObjectStore()
    ObjectDatabases.register(folder, store, StoreAccess())
    val file = s"${folder}/a.mpc1"
    store.put(
      ObjectUri.parse(file),
      Mpc1TestFiles.bytes(schema.names, Seq(Seq(3L, 30L))),
      "application/octet-stream"
    )
    var refused = 0
    interrupted(_.replace("t", schema, batches(1L -> 10L)))(_.addFiles("t", file))(
      _.addFiles("t", file)
    ) { (w, failure) =>
      contentOf(w.table("t")) shouldBe Seq(1L -> 10L, 3L -> 30L)
      failure.foreach { e =>
        // The other command commits before this one reads the table, or after
        Seq(StatusCode.COMMIT_CONFLICT, StatusCode.INVALID_ARGUMENT) shouldContain
          e.asInstanceOf[WvletLangException].statusCode
        refused += 1
      }
    }
    refused > 0 shouldBe true
  }

  test("should check each attempt of a request by its own condition") {
    val c       = LogWarehouse(TableIndexHistory.newWarehouse().root).catalog
    val request = ULID.newULIDString
    val started = CountDownLatch(1)
    val release = CountDownLatch(1)
    def commit(id: String)(guard: => Option[String]): Future[CommitResult] = CompletableFuture
      .supplyAsync(
        () => c.commitGuarded(c.transaction(Nil, txId = id))(_ => guard),
        r => Thread.ofVirtual().start(r)
      )
    // Holds the committer, so that both attempts wait for it at the same time
    val first =
      commit(ULID.newULIDString) {
        started.countDown()
        release.await()
        None
      }
    started.await(30, TimeUnit.SECONDS) shouldBe true
    val stale = commit(request)(Some("stale"))
    Thread.sleep(100)
    val fresh = commit(request)(None)
    Thread.sleep(100)
    release.countDown()
    first.get(30, TimeUnit.SECONDS).isInstanceOf[CommitResult.Committed] shouldBe true
    stale.get(30, TimeUnit.SECONDS) shouldBe CommitResult.Conflict("stale")
    fresh.get(30, TimeUnit.SECONDS).isInstanceOf[CommitResult.Committed] shouldBe true
  }

end LogConcurrentCommandsTest

object LogConcurrentCommandsTest:
  private val ids = AtomicInteger()
