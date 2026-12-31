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

import wvlet.lang.api.search.PostingsCursor
import wvlet.lang.api.search.TextAnalyzer
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ObjectDatabases
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.StoreAccess
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.expr.Encoding
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.index.IndexFiles
import wvlet.lang.lstore.index.TextSegment
import wvlet.lang.lstore.index.VectorMetric
import wvlet.lang.lstore.index.VectorQuery
import wvlet.lang.lstore.index.VectorSegment
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LocalLogStorage
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions
import wvlet.uni.util.ULID

import java.math.BigDecimal as JBigDecimal
import java.nio.charset.StandardCharsets
import scala.collection.immutable.ListMap

/**
  * The golden L-Store databases under `spec/lstore/` (`design/lstore-format.md`): how the current
  * one is written, and the description of a database that `expected.txt` of each holds. A database
  * written by an older release must describe the same in every later build.
  */
object LogGoldenDatabases:
  /** The golden databases, oldest first; each is a folder of `spec/lstore/` */
  val releases: Seq[String] = Seq(
    "1.0",
    "1.0-truncated",
    "1.0-picks",
    "1.0-forever-truncated",
    "1.0-git",
    "1.0-chunks",
    "1.0-binary",
    "1.0-columnar",
    "1.0-columnar-truncated",
    "1.0-metadata",
    "1.0-nested",
    "1.0-nested-truncated",
    "1.0-text-index",
    "1.0-vector-index",
    "1.0-footer-index",
    "1.0-mpc1",
    "1.0-mirror-marks",
    "1.0-vector-indexes"
  )

  /** The folder of `spec/lstore/<release>` from the test's working folder */
  def folder(release: String): IOPath = Seq(s"spec/lstore/${release}", s"../spec/lstore/${release}")
    .map(IOPath.parse)
    .find(FileSystem.isDirectory)
    .getOrElse(throw IllegalStateException(s"spec/lstore/${release} is missing"))

  /**
    * Copies every file of the database at `from` to the empty folder `to`, except the Iceberg
    * metadata of exports, which names files by absolute paths of `from`
    */
  def copy(from: String, to: String): Unit =
    val src = LocalLogStorage(from)
    val dst = LocalLogStorage(to)
    src
      .list("", limit = Int.MaxValue)
      .filterNot(p => p.contains(IcebergExport.Folder) && p.contains("/metadata/"))
      .foreach(p => dst.put(p, src.read(p).get))

  // The files outside the databases, on a store of this process, as an absolute local path would
  // differ between machines. `spec/lstore/<release>/external/` holds the ones of a release
  private val ExternalRoot                     = "s3://lstore-golden-external"
  private lazy val external: MemoryObjectStore =
    val store = MemoryObjectStore()
    ObjectDatabases.register(ExternalRoot, store, StoreAccess())
    store

  private def putExternal(name: String, bytes: Array[Byte]): String =
    val path = s"${ExternalRoot}/${name}"
    external.put(ObjectUri.parse(path), bytes, "application/octet-stream")
    path

  /** Makes the files that database `release` reads outside itself readable */
  def loadExternal(release: String): Unit =
    val dir = folder(release) / "external"
    if FileSystem.isDirectory(dir) then
      FileSystem
        .list(dir, ListOptions())
        .foreach(f => putExternal(f.fileName, FileSystem.readBytes(f)))

  /** Writes the files that the current golden database reads outside itself into `dir` */
  def saveExternal(dir: IOPath): Unit =
    FileSystem.createDirectoryIfNotExists(dir)
    mpc1Files.foreach((name, bytes) => FileSystem.writeBytes(dir / name, bytes))

  // Uncompressed, so that every platform writes the same bytes
  private def mpc1Files: Seq[(String, Array[Byte])] = Seq(
    "a.mpc1" ->
      Mpc1TestFiles.bytes(
        Seq("id", "name", "score", "flag", "n"),
        Seq(Seq(3L, "three", 3.5, true, 30L), Seq(4L, null, 4L, false, null)),
        gzip = false
      ),
    // Without some of the columns
    "b.mpc1" ->
      Mpc1TestFiles.bytes(Seq("name", "id"), Seq(Seq("five", 5L), Seq("東京", 6L)), gzip = false),
    "c.mpc1" -> Mpc1TestFiles.bytes(Seq("id", "label"), Seq(Seq(7L, "seven")), gzip = false)
  )

  private def batch(schema: Schema, rows: Seq[Seq[Any]]): Seq[Batch] = Seq(
    Batch(
      schema
        .fields
        .indices
        .map(i => Vec.fromValues(schema.fields(i).ptype, rows.map(_(i))))
        .toArray,
      rows.size
    )
  )

  private def date(days: Int): Int        = days
  private def micros(sec: Long): Long     = sec * 1000000L + 123456L
  private def dec(s: String): JBigDecimal = JBigDecimal(s)

  /**
    * Writes the current golden database into the empty folder `root`: tables of every column type,
    * save, append, delete, alter (add, rename, widen, property), rename and drop, a snapshot,
    * partition sets, a root with a state hash, a write after the root, a branch, `restore table` of
    * a dropped table and of a live one rolled back, and metadata-only column changes (rename, add,
    * widen, drop) with appends after them, and a rewrite of events' files sorted by id with an
    * append after it. Data files carry each column as Parquet `field_id` column id + 1. Then
    * schemas: a table moved into a schema and its name reused in `main`, a restore of a dropped
    * schema table into `main`, a schema renamed and an empty one dropped, a clone into a schema,
    * and a schema of branch dev's own. Then delete files: keyed upserts that write a delete file
    * and a data file each, a compaction by delete coverage that applies them and retires a fully
    * applied one, and upserts before and after a root that holds the live delete files. Then
    * workspaces: puts, a replace, deletes by path and folder, packed entries, a copy that reuses an
    * object, a commit under `NoPathChangeSince` with a message, a snapshot, a rename, a drop and a
    * restore, a workspace in a schema, puts on branch dev, a workspace kept forever, and a root
    * after them, whose workspace chunks hold 2 paths each, so a later root reuses some. Then an
    * upload no commit names, which a garbage collection pass marks (`gc_marks/<n>.json`). Then
    * subscriptions (`subscriptions/<branch id>/<name>/<n>.json`): one advanced, one of every table,
    * a stale one, a dropped one, and one of branch dev. Then merges of branch dev, and staged
    * merges (`merges/<branch id>/<merge id>/<n>.json`), with staged picks among them. Then git
    * sync: a source workspace's sync table (`repo$git`) on main and on branch github_main, an
    * import there, and its merge into main, which leaves the table out. Then a table with a binary
    * column. Then a table of one-file commits under roots whose partition sets hold 4 files each,
    * with files retired after each root, a clone, a drop of every file, and a write after the last
    * root. Then an append under a request id with metadata, which adds a reader feature, and one
    * more append. Then a table with list, struct, and map columns, which adds a reader feature: a
    * save, a rename, an added list of structs, and an append. Then a table with a text index
    * (`indexes/<table>/`), whose last file has no segment. Then a table with several vector
    * indexes: two metrics of one column, and a second column that the older files lack, after which
    * one of them is dropped. Then a table whose transactions keep footer indexes, one of them with
    * several files, a delete file among them. Then a table with MPC1 files outside the database,
    * which adds a reader feature: one next to a Parquet file, one listed by a partition set, a
    * rename and a widened column, one added after them, an upsert whose delete file applies to
    * them, a clone, a file taken out, a root, and a rewrite of the clone to Parquet
    */
  def write(root: String): Unit =
    FileSystem.createDirectoryIfNotExists(IOPath.parse(root))
    val w = LogWarehouse(root)
    // Every write of this one lists its files in a partition set
    val sets = new LogWarehouse(root, w.catalog, maxInlineFileBytes = 1)

    val events = Schema(
      IndexedSeq(
        Field("id", PType.Int64),
        Field("name", PType.Str),
        Field("score", PType.Float64),
        Field("flag", PType.Bool)
      )
    )
    w.replace(
      "events",
      events,
      batch(
        events,
        Seq(
          Seq(1L, "alpha", 1.5, true),
          Seq(2L, "beta", -2.25, false),
          Seq(3L, "g" * 70, 0.125, true)
        )
      ),
      Map("owner" -> "golden")
    )
    w.refresh()
    w.append(
      "events",
      events,
      batch(events, Seq(Seq(4L, null, null, null), Seq(5L, "", 3.5, false)))
    )
    w.refresh()

    // delete where id = 2: rewrite the first file without it
    val (parts, _) = w.parts("events", events, None)
    w.replaceFiles(
      "events",
      events,
      Seq(parts.head.asInstanceOf[LogPart].filePath),
      batch(events, Seq(Seq(1L, "alpha", 1.5, true), Seq(3L, "g" * 70, 0.125, true))),
      None
    )
    w.refresh()

    val typed = Schema(
      IndexedSeq(
        Field("n", PType.Int32),
        Field("d", PType.Date),
        Field("ts", PType.Timestamp),
        Field("tz", PType.TimestampTz),
        Field("amount", PType.Decimal(10, 2)),
        Field("big", PType.Decimal(30, 4))
      )
    )
    w.replace(
      "typed",
      typed,
      batch(
        typed,
        Seq(
          Seq(
            1,
            date(20000),
            micros(1700000000L),
            micros(1700000000L),
            dec("12.50"),
            dec("1.0000")
          ),
          Seq(-7, date(-1), micros(-1L), null, dec("-0.01"), null)
        )
      ),
      Map.empty
    )
    w.refresh()

    // alter: add and rename a column of events, widen int to long in typed, set a property
    val altered = Schema(
      IndexedSeq(
        Field("id", PType.Int64),
        Field("name", PType.Str),
        Field("points", PType.Float64),
        Field("flag", PType.Bool),
        Field("note", PType.Str)
      )
    )
    w.alter(
      "events",
      Seq(
        TableAlteration.AddColumn(Field("note", PType.Str)),
        TableAlteration.RenameColumn("score", "points")
      ),
      () =>
        batch(
          altered,
          Seq(
            Seq(1L, "alpha", 1.5, true, null),
            Seq(3L, "g" * 70, 0.125, true, null),
            Seq(4L, null, null, null, null),
            Seq(5L, "", 3.5, false, null)
          )
        )
    )
    w.refresh()
    val widened = Schema(typed.fields.updated(0, Field("n", PType.Int64)))
    w.alter(
      "typed",
      Seq(
        TableAlteration.WidenColumn("n", PType.Int64),
        TableAlteration.SetProperty("note", "widened")
      ),
      () =>
        batch(
          widened,
          Seq(
            Seq(
              1L,
              date(20000),
              micros(1700000000L),
              micros(1700000000L),
              dec("12.50"),
              dec("1.0000")
            ),
            Seq(-7L, date(-1), micros(-1L), null, dec("-0.01"), null)
          )
        )
    )
    w.refresh()

    // Partition sets: a save and an append of logs, each a pointer
    val logs = Schema(IndexedSeq(Field("seq", PType.Int64), Field("msg", PType.Str)))
    sets.replace("logs", logs, batch(logs, (1 to 5).map(i => Seq(i.toLong, s"m${i}"))), Map.empty)
    sets.refresh()
    sets.append("logs", logs, batch(logs, (6 to 8).map(i => Seq(i.toLong, s"m${i}"))))
    sets.refresh()
    w.refresh()

    w.createSnapshot("before_cleanup")
    w.refresh()

    // A table created, renamed, and dropped, which only older versions see
    val one = Schema(IndexedSeq(Field("id", PType.Int64)))
    w.replace("tmp", one, batch(one, Seq(Seq(7L))), Map.empty)
    w.refresh()
    w.rename("tmp", "tmp2")
    w.refresh()
    w.drop("tmp2")
    w.refresh()

    // A save over an existing table, then a root, then a write the root doesn't cover
    w.replace(
      "typed",
      widened,
      batch(widened, Seq(Seq(9L, date(1), micros(0L), null, dec("0.00"), dec("2.5000")))),
      Map.empty
    )
    w.refresh()
    w.compactNow()
    val beforeTail = w.catalog.head
    w.append("events", altered, batch(altered, Seq(Seq(6L, "after_root", 6.5, true, "tail"))))
    w.refresh()

    // A branch with its own writes
    w.catalog.createBranch("dev")
    w.useBranch("dev")
    w.append("events", altered, batch(altered, Seq(Seq(100L, "dev", 0.5, false, "branch"))))
    w.refresh()
    w.replace("only_dev", one, batch(one, Seq(Seq(42L))), Map.empty)
    w.refresh()
    w.useBranch(LogBranches.Main)

    // The dropped tmp2 under another name, then events rolled back past its last append
    w.restoreTable("tmp2", None, Some("tmp_restored"))
    w.refresh()
    w.restoreTable("events", Some(beforeTail), None)
    w.refresh()

    // Metadata-only column changes: events keeps its files and reads them by column id
    w.alter(
      "events",
      Seq(
        TableAlteration.RenameColumn("note", "memo"),
        TableAlteration.AddColumn(Field("rank", PType.Int32))
      ),
      () => Nil,
      rewriteFiles = false
    )
    w.refresh()
    val ranked = Schema(
      altered.fields.updated(4, Field("memo", PType.Str)) :+ Field("rank", PType.Int32)
    )
    w.append("events", ranked, batch(ranked, Seq(Seq(7L, "ranked", 7.5, false, "m", 3))))
    w.refresh()
    w.alter(
      "events",
      Seq(TableAlteration.WidenColumn("rank", PType.Int64), TableAlteration.DropColumn("flag")),
      () => Nil,
      rewriteFiles = false
    )
    w.refresh()
    val dropped = Schema(
      ranked.fields.filterNot(_.name == "flag").updated(4, Field("rank", PType.Int64))
    )
    w.append("events", dropped, batch(dropped, Seq(Seq(8L, "widened", 8.5, "last", 4L))))
    w.refresh()

    // A data compaction: events' files of every schema version
    // merge into one at the current schema, sorted by id; a root keeps its rows' date, and an
    // append comes after it
    w.rewriteFiles("events", RewriteOptions().withSortBy(Seq("id")))
    w.refresh()
    w.compactNow()
    w.append("events", dropped, batch(dropped, Seq(Seq(9L, "rewritten", 9.5, "after", 5L))))
    w.refresh()

    // Iceberg exports: events on main, following the latest version, and only_dev on branch dev
    // under the branch's folder, each listed in its scope's index exports/<table id>/
    w.exportIceberg("events")
    w.useBranch("dev")
    w.exportIceberg("only_dev")
    // Each index change claims the next revision: dev's index is at revision 3
    w.dropIcebergExport("only_dev")
    w.exportIceberg("only_dev")
    w.useBranch(LogBranches.Main)

    // A table mirrored from OLTP source `golden`: each batch is one
    // commit that records the source's version in `reads` and sets it on the table
    val items = Schema(IndexedSeq(Field("k", PType.Int64), Field("v", PType.Int64)))
    def mirrorBatch(version: Long, rows: Seq[Seq[Any]]): Unit =
      w.beginTransaction()
      w.replace(
        "oltp_items",
        items,
        batch(items, rows),
        Map(OltpMirror.sourceProperty -> "golden", OltpMirror.versionProperty -> version.toString)
      )
      w.recordReads(Map(OltpMirror.readsKey("golden") -> version))
      w.endTransaction(publish = true)
      w.refresh()
    mirrorBatch(3, Seq(Seq(1L, 10L), Seq(2L, 20L)))
    mirrorBatch(5, Seq(Seq(1L, 11L), Seq(3L, 30L)))

    // Schemas
    val c = w.catalog
    committed(c, Seq(CatalogOp.CreateSchema("sales"), CatalogOp.CreateSchema("tmp")))
    val sales = schemaId(c, "sales")
    val tmp   = schemaId(c, "tmp")
    w.refresh()
    w.replace("orders", events, batch(events, Seq(Seq(10L, "order", 10.5, true))))
    w.refresh()
    val orders = c.latest.tableId("orders").get
    committed(c, Seq(CatalogOp.RenameTable(orders, "orders", Some(sales))))
    w.refresh()
    // The name is free in main again
    w.replace("orders", events, batch(events, Seq(Seq(11L, "main order", 11.5, false))))
    w.refresh()
    val beforeDrop = c.head
    committed(c, Seq(CatalogOp.DropTable(orders)))
    committed(c, Seq(CatalogOp.RestoreTable(orders, "orders_restored", beforeDrop)))
    committed(c, Seq(CatalogOp.RenameSchema(sales, "crm"), CatalogOp.DropSchema(tmp)))
    committed(
      c,
      Seq(CatalogOp.CloneTable("events_copy", c.latest.tableId("events").get, c.head, Some(sales)))
    )
    committed(c.onBranch("dev"), Seq(CatalogOp.CreateSchema("dev_only")))
    w.refresh()

    // Delete files
    val kv     = Schema(IndexedSeq(Field("k", PType.Int64), Field("v", PType.Int64)))
    val kvKeys = Schema(IndexedSeq(Field("k", PType.Int64)))
    def upsert(deleted: Seq[Long], rows: Seq[Seq[Any]]): Unit =
      w.upsertByKey("kv", kv, Seq("k"), batch(kvKeys, deleted.map(Seq(_))), batch(kv, rows))
      w.refresh()
    w.replace("kv", kv, batch(kv, Seq(Seq(1L, 10L), Seq(2L, 20L), Seq(3L, 30L))))
    w.refresh()
    upsert(Seq(1L, 3L), Seq(Seq(1L, 11L)))
    upsert(Seq(2L), Seq(Seq(2L, 21L), Seq(4L, 40L)))
    // Rewrites only the first file: the first delete file is then fully applied and retires, and
    // the second stays, since the first upsert's file is dated before it
    w.rewriteFiles("kv", RewriteOptions().withDeleteCoverage(0.1))
    w.refresh()
    upsert(Seq(4L), Nil)
    c.compact(stateHash = true)
    upsert(Seq(1L), Seq(Seq(1L, 12L)))

    // Workspaces, whose roots hold chunks of 2 paths, so the later root reuses some
    c.rootChunkPaths = 2
    def wsCommit(
        cat: LogCatalog,
        txId: String,
        ops: Seq[CatalogOp],
        conditions: Seq[CatalogCondition] = Nil
    ): Long =
      cat.commitAll(Seq(cat.transaction(ops, conditions, txId = txId))).head match
        case CommitResult.Committed(seq) =>
          seq
        case other =>
          throw IllegalStateException(s"${ops} didn't commit: ${other}")
    def entryOf(path: String, b: Array[Byte], contentType: String): WorkspaceEntry = WorkspaceEntry(
      path,
      b.length,
      PartitionSets.checksum(b),
      Encoding.sha256(b),
      Some(contentType)
    )
    // Uploads `text` as object `k` of transaction `txId`, durably before the commit names it
    def upload(txId: String, k: String, text: String): WorkspaceEntry =
      val bytes = text.getBytes(StandardCharsets.UTF_8)
      val path  = s"workspaces/docs/${txId}-${k}"
      c.database.put(path, bytes)
      entryOf(path, bytes, "text/markdown")
    wsCommit(c, "ws1", Seq(CatalogOp.CreateWorkspace("docs", Map("owner" -> "golden"))))
    val docs = c.latest.tableId("docs").get
    wsCommit(
      c,
      "ws2",
      Seq(
        CatalogOp.PutFiles(
          docs,
          Seq(
            "README.md"  -> upload("ws2", "0.md", "# Docs\n"),
            "notes/a.md" -> upload("ws2", "1.md", "a\n"),
            "notes/b.md" -> upload("ws2", "2.md", "b\n"),
            "bin/run.sh" ->
              upload("ws2", "3.sh", "echo run\n").copy(
                contentType = Some("text/x-shellscript"),
                mode = WorkspaceEntry.ExecutableMode,
                metadata = Seq("author" -> "golden")
              )
          )
        ),
        CatalogOp.CommitMessage("Add docs")
      )
    )
    // A workspace that keeps every version (`retention.days = inf`), so expiry and truncation
    // keep its first version and every later one
    wsCommit(
      c,
      "ws2h",
      Seq(CatalogOp.CreateWorkspace("history", Map(RetentionPolicy.DaysProperty -> "inf")))
    )
    val history = c.latest.tableId("history").get
    Seq("ws2i" -> "v1\n", "ws2j" -> "v2\n").foreach { (txId, text) =>
      val bytes = text.getBytes(StandardCharsets.UTF_8)
      val path  = s"workspaces/history/${txId}-0.md"
      c.database.put(path, bytes)
      wsCommit(
        c,
        txId,
        Seq(CatalogOp.PutFiles(history, Seq("log.md" -> entryOf(path, bytes, "text/markdown"))))
      )
    }
    // Two small files packed into one object, read by offset
    c.database.put("workspaces/docs/ws3-pack-0", "x\ny\n".getBytes(StandardCharsets.UTF_8))
    def packed(off: Long, text: String): WorkspaceEntry = entryOf(
      "workspaces/docs/ws3-pack-0",
      text.getBytes(StandardCharsets.UTF_8),
      "text/plain"
    ).copy(offset = Some(off))
    val base = wsCommit(
      c,
      "ws3",
      Seq(
        CatalogOp.PutFiles(
          docs,
          Seq("data/x.txt" -> packed(0, "x\n"), "data/y.txt" -> packed(2, "y\n"))
        )
      )
    )
    wsCommit(
      c,
      "ws4",
      Seq(
        CatalogOp.PutFiles(docs, Seq("README.md" -> upload("ws4", "0.md", "# Docs v2\n"))),
        CatalogOp.CommitMessage("Update the readme")
      ),
      Seq(CatalogCondition.NoPathChangeSince(docs, base, Seq("README.md")))
    )
    committed(c, Seq(CatalogOp.CreateSnapshot("docs_v4", Some(docs), c.head)))
    // A copy names the same object, by reference
    val copied = c.latest.entry(docs, "notes/a.md").get
    wsCommit(
      c,
      "ws5",
      Seq(
        CatalogOp.PutFiles(docs, Seq("archive/a.md" -> copied)),
        CatalogOp.DeleteFiles(docs, Seq("notes/"))
      ),
      Seq(
        CatalogCondition.ReusesObjects(
          LogBranches.Main,
          c.head,
          System.currentTimeMillis(),
          Seq(copied.objectPath)
        )
      )
    )
    wsCommit(c, "ws6", Seq(CatalogOp.DeleteFiles(docs, Seq("data/y.txt"))))
    committed(c, Seq(CatalogOp.RenameTable(docs, "documents")))
    val beforeDocsDrop = c.head
    committed(c, Seq(CatalogOp.DropTable(docs)))
    committed(c, Seq(CatalogOp.RestoreTable(docs, "docs", beforeDocsDrop)))
    wsCommit(
      c,
      "ws7",
      Seq(CatalogOp.CreateWorkspace("reports", Map.empty, Some(schemaId(c, "crm"))))
    )
    val dev = c.onBranch("dev")
    wsCommit(dev, "ws8", Seq(CatalogOp.CreateWorkspace("scratch", Map.empty)))
    wsCommit(
      dev,
      "ws9",
      Seq(
        CatalogOp.PutFiles(
          dev.latest.tableId("scratch").get,
          Seq("todo.md" -> upload("ws9", "0.md", "- [ ] review\n"))
        )
      )
    )
    c.compact(stateHash = true)
    c.database.put("workspaces/docs/crashed-0.md", "lost\n".getBytes(StandardCharsets.UTF_8))
    c.removeOrphans()
    // Subscriptions: an advanced one on a table, one of every table with its own max_lag, a stale
    // one, a dropped one, and one of branch dev
    val events_ = c.latest.tableId("events").get
    LogSubscriptions.create(c, "etl", Seq(events_))
    LogSubscriptions.advance(c, "etl", c.head)
    LogSubscriptions.create(c, "all_tables", Nil, maxLagMillis = 3L * 24 * 3600 * 1000)
    LogSubscriptions.create(c, "stalled", Seq(events_))
    val (n, stalled) = LogSubscriptions.live(c, "stalled")
    LogSubscriptions.markStale(c.database, LogSubscriptions.folderOf(c.branchId), n, stalled, 0L)
    LogSubscriptions.create(c, "old", Nil)
    LogSubscriptions.drop(c, "old")
    LogSubscriptions.create(dev, "dev_feed", Nil)

    // Merges: branch dev's workspace created in main with its file by
    // reference, then one of a later version of it, and a workspace main takes only merges of
    def merge(
        txId: String,
        base: (String, Long),
        ops: (WorkspaceEntry, LogId) => Seq[CatalogOp],
        relations: Seq[MergedRelation]
    ): Unit =
      val scratch = dev.latest.tableId("scratch").get
      val todo    = dev.latest.entry(scratch, "todo.md").get
      val target  = c.latest.tableId("scratch").getOrElse(LogId(0, 0, 0))
      wsCommit(
        c,
        txId,
        ops(todo, target) ++
          Seq(
            LogMerges.mergeFrom(dev -> dev.head, c -> c.head, Some(base), relations),
            CatalogOp.CommitMessage("Merge dev")
          ),
        Seq(
          CatalogCondition.ReusesObjects(
            "dev",
            dev.head,
            System.currentTimeMillis(),
            Seq(todo.objectPath)
          )
        )
      )
    val scratchId = dev.latest.tableId("scratch").get
    val fork      = dev.branchInfo.get.forkSeq
    merge(
      "ws10",
      LogBranches.Main -> fork,
      (todo, w) =>
        Seq(
          CatalogOp.CreateWorkspace("scratch", Map("workspace.main_commits" -> "merges")),
          CatalogOp.PutFiles(w, Seq("todo.md" -> todo))
        ),
      Seq(MergedRelation(dev.branchId, scratchId, LogId(0, 0, 0)))
    )
    val firstMerged = dev.head
    wsCommit(
      dev,
      "ws11",
      Seq(CatalogOp.PutFiles(scratchId, Seq("todo.md" -> upload("ws11", "0.md", "- [x] review\n"))))
    )
    c.compact(stateHash = true)
    merge(
      "ws12",
      dev.branchId -> firstMerged,
      (todo, w) => Seq(CatalogOp.PutFiles(w, Seq("todo.md" -> todo))),
      Nil
    )

    // A staged merge (`merges/<branch id>/<merge id>/<n>.json`) with a resolution of each kind, and
    // an aborted one. Its records don't depend on the log, so they are put as a merge would
    def record(id: String, n: Long, r: StagedMerges.Record): Unit = c
      .database
      .put(StagedMerges.path(c.branchId, id, n), StagedMerges.encode(r))
    val merged  = c.latest.tableId("scratch").get
    val todo    = c.latest.entry(merged, "todo.md")
    val reasons = WorkspaceMerge.ConflictReason.values.toSeq
    val run     =
      new StagedMerges.Record.Run(
        "dev",
        dev.branchId,
        dev.head,
        Some(dev.branchId -> firstMerged),
        c.head,
        reasons.map(r =>
          WorkspaceMerge.Conflict(
            merged,
            "scratch",
            s"${StagedMerges.nameOf(r)}.md",
            r,
            None,
            todo,
            todo.filter(_ => r != WorkspaceMerge.ConflictReason.Deleted)
          )
        ),
        "Merge dev",
        "wvlet",
        System.currentTimeMillis()
      )
    record("golden-1", 1, run)
    import WorkspaceMerge.Resolution
    val file = upload("golden-1", "0.md", "- [x] resolved\n").copy(
      mode = WorkspaceEntry.ExecutableMode,
      metadata = Seq("k" -> "v"),
      offset = Some(0)
    )
    run
      .conflicts
      .zip(Seq(Resolution.Ours, Resolution.Theirs, Resolution.Base, Resolution.File(file)))
      .zipWithIndex
      .foreach { case ((x, r), i) =>
        record(
          "golden-1",
          i + 2,
          StagedMerges.Record.Resolve(merged, x.path, x.sides, r, "wvlet", run.time)
        )
      }
    record("golden-2", 1, run.copy(base = None, conflicts = run.conflicts.take(1)))
    record("golden-2", 2, StagedMerges.Record.End(committed = false, run.time))

    // Staged picks (`pick` records): a revert of main's last changeset with a resolution, and an
    // aborted cherry-pick of one transaction of dev's
    import WorkspaceMerge.PickOp
    val revert = run.copy(
      source = LogBranches.Main,
      sourceId = c.branchId,
      seq = c.head,
      base = Some(c.branchId -> (c.head - 1)),
      conflicts = run.conflicts.take(2),
      message = "Revert changeset",
      pick = Some((PickOp.Revert, None))
    )
    record("golden-3", 1, revert)
    val first = revert.conflicts.head
    record(
      "golden-3",
      2,
      StagedMerges
        .Record
        .Resolve(merged, first.path, first.sides, Resolution.Theirs, "wvlet", run.time)
    )
    record(
      "golden-4",
      1,
      run.copy(
        base = Some(dev.branchId -> (run.seq - 1)),
        conflicts = run.conflicts.take(1),
        message = "Cherry-pick",
        pick = Some((PickOp.CherryPick, Some(0)))
      )
    )
    record("golden-4", 2, StagedMerges.Record.End(committed = false, run.time))

    // Git sync: a source workspace with its sync table, an import on branch github_main (a file
    // and a sync row in one transaction), and its merge into main, which leaves the table out
    import git.GitSync
    val repoKey = "repo"
    val syncKey = s"${repoKey}${LogWarehouse.SyncTableSuffix}"
    w.createWorkspace(repoKey, Map("workspace.main_commits" -> "merges"), ifNotExists = false)
    w.createSyncTable(syncKey, GitSync.schema)
    c.createBranch("github_main")
    val gh = new LogWarehouse(root, LogWarehouse.open(root))
    gh.useBranch("github_main")
    val sha = "0123456789abcdef0123456789abcdef01234567"
    gh.importChangeset(
      repoKey,
      syncKey,
      Seq(LogWorkspaces.Upload("README.md", "# Repo\n".getBytes(StandardCharsets.UTF_8))),
      Nil,
      s"Start\n\nGit-Commit: ${sha}\n",
      "Ann <ann@example.com>",
      GitSync.schema,
      Seq(
        sha,
        GitSync.Import,
        "https://example.com/repo.git",
        "main",
        null,
        null,
        null,
        null,
        "Ann <ann@example.com> 1700000000 +0000",
        "Ann <ann@example.com> 1700000000 +0000",
        "link.md: a symlink"
      ),
      gh.catalog.head
    )
    val m = new LogWarehouse(root, LogWarehouse.open(root))
    m.mergeBranch("github_main") match
      case StagedMerges.Outcome.Merged(v, _) =>
        m.append(
          syncKey,
          GitSync.schema,
          Seq(
            batch(
              GitSync.schema,
              Seq(
                Seq(
                  sha,
                  GitSync.Merge,
                  "https://example.com/repo.git",
                  "main",
                  v,
                  0L,
                  v,
                  0L,
                  "",
                  "",
                  ""
                )
              )
            ).head
          )
        )
      case other =>
        throw IllegalStateException(s"The merge of github_main didn't commit: ${other}")

    val blobs = Schema(IndexedSeq(Field("id", PType.Int64), Field("b", PType.BinaryT)))
    m.replace(
      "blobs",
      blobs,
      batch(
        blobs,
        Seq(
          Seq(1L, Blob.wrap(Array[Byte](0, -1, 97))),
          Seq(2L, null),
          Seq(3L, Blob.wrap(Array.emptyByteArray))
        )
      )
    )

    m.refresh()
    val last = m.catalog
    last.rootSetFiles = 4
    val ticks                      = Schema(IndexedSeq(Field("n", PType.Int64)))
    def tick(name: String, n: Int) =
      m.append(name, ticks, batch(ticks, Seq(Seq(n.toLong))))
      m.refresh()
    def retire(name: String, k: Int) =
      val v = last.latest
      val t = v.tableId(name).get
      committed(last, Seq(CatalogOp.RetireFiles(t, Seq(v.files(t)(k)._1))))
    m.replace("ticks", ticks, batch(ticks, Seq(Seq(0L))))
    m.refresh()
    (1 to 10).foreach(tick("ticks", _))
    last.compact(stateHash = true)
    retire("ticks", 5)
    val source = last.latest.tableId("ticks").get
    committed(last, Seq(CatalogOp.CloneTable("ticks_copy", source, last.head)))
    retire("ticks_copy", 0)
    retire("ticks", 1)
    last.compact(stateHash = true)
    tick("ticks", 11)
    committed(last, Seq(CatalogOp.RetireAll(last.latest.tableId("ticks_copy").get)))
    m.refresh()
    tick("ticks_copy", 12)
    last.compact(stateHash = true)
    retire("ticks", 2)
    tick("ticks", 13)

    m.beginRequest(ULID.newULIDString, Map("task" -> "load ticks", "attempt" -> "2"))
    m.append("ticks", ticks, batch(ticks, Seq(Seq(14L))))
    m.endTransaction(publish = true)
    m.refresh()
    tick("ticks", 15)

    val point = PType.StructT(List("x" -> PType.Int32, "Y \"z\"" -> PType.ListT(PType.Str)))
    val dates = PType.MapT(PType.Str, PType.Date)
    val s1    = Schema(
      IndexedSeq(
        Field("id", PType.Int64),
        Field("l", PType.ListT(PType.Decimal(9, 2))),
        Field("p", point),
        Field("m", dates)
      )
    )
    def pointOf(x: Any, texts: Any*) = ListMap[String, Any]("x" -> x, "Y \"z\"" -> texts)
    m.replace(
      "nested",
      s1,
      batch(
        s1,
        Seq(
          Seq(1L, Seq(dec("1.25"), null), pointOf(1, "a", null), ListMap("d" -> date(19000))),
          Seq(2L, Nil, pointOf(null), ListMap.empty[String, Any]),
          Seq(3L, null, null, null)
        )
      )
    )
    m.refresh()
    val points = Field("ps", PType.ListT(point))
    m.alter("nested", Seq(TableAlteration.RenameColumn("p", "q")), () => Nil, rewriteFiles = false)
    m.refresh()
    m.alter("nested", Seq(TableAlteration.AddColumn(points)), () => Nil, rewriteFiles = false)
    m.refresh()
    val s2 = Schema(IndexedSeq(s1(0), s1(1), Field("q", point), s1(3), points))
    m.append(
      "nested",
      s2,
      batch(s2, Seq(Seq(4L, Seq(dec("-3.00")), null, null, Seq(pointOf(5, "b"), null))))
    )
    m.refresh()

    val texts = Schema(
      IndexedSeq(Field("id", PType.Int64), Field("title", PType.Str), Field("body", PType.Str))
    )
    m.replace(
      "texts",
      texts,
      batch(texts, Seq(Seq(1L, "Full-text search", "Café 東京都"), Seq(2L, null, "running runs")))
    )
    m.refresh()
    m.createTextIndex("texts", Seq("title", "body"), TextAnalyzer.of("words+porter"))
    m.refresh()
    m.upsertByKey(
      "texts",
      texts,
      Seq("id"),
      batch(Schema(IndexedSeq(texts(0))), Seq(Seq(2L))),
      batch(texts, Seq(Seq(2L, "again", ""), Seq(3L, "many", "w " * 200)))
    )
    m.refresh()
    m.buildNewIndex(TextIndexes, "texts")
    m.alter(
      "texts",
      Seq(TableAlteration.RenameColumn("title", "name")),
      () => Nil,
      rewriteFiles = false
    )
    m.refresh()
    // A file without a segment
    val renamed = Schema(IndexedSeq(texts(0), Field("name", PType.Str), texts(2)))
    m.append("texts", renamed, batch(renamed, Seq(Seq(4L, "late", null))))
    m.refresh()

    val vectors = Schema(
      IndexedSeq(Field("id", PType.Int64), Field("v", PType.ListT(PType.Float64)))
    )
    // Around three centers, with rows that no cluster holds: NULL, another length, and zeros
    def vector(i: Int): Seq[Any] =
      i match
        case 5 =>
          null
        case 6 =>
          Seq(1.0)
        case 7 =>
          Seq.fill(5)(0.0)
        case _ =>
          Seq.tabulate(5)(j =>
            (
              if j == i % 3 then
                4.0
              else
                0.5
            ) + (i * (j + 3)) % 7 / 8.0
          )
    def vectorRows(from: Int, until: Int) = batch(
      vectors,
      (from until until).map(i => Seq(i.toLong, vector(i)))
    )
    m.replace("vectors", vectors, vectorRows(0, 20))
    m.refresh()
    m.createVectorIndex("vectors", "v", VectorMetric.Cosine)
    m.refresh()
    m.upsertByKey(
      "vectors",
      vectors,
      Seq("id"),
      batch(Schema(IndexedSeq(vectors(0))), Seq(Seq(2L))),
      vectorRows(19, 24)
    )
    m.refresh()
    m.createVectorIndex("vectors", "v", VectorMetric.Euclidean)
    m.refresh()
    // A third index, on a column that the older files lack, and one that is dropped again
    m.alter(
      "vectors",
      Seq(TableAlteration.AddColumn(Field("w", PType.ListT(PType.Float64)))),
      () => Nil,
      rewriteFiles = false
    )
    m.refresh()
    m.createVectorIndex("vectors", "w", VectorMetric.InnerProduct)
    val wider = Schema(vectors.fields :+ Field("w", PType.ListT(PType.Float64)))
    m.append(
      "vectors",
      wider,
      batch(wider, (24 until 28).map(i => Seq(i.toLong, vector(i), Seq(i / 4.0, 1.0))))
    )
    m.refresh()
    m.buildIndex(VectorIndexes, "vectors")
    m.dropVectorIndex("vectors", Some("v"), Some(VectorMetric.Cosine))
    m.refresh()

    val f       = new LogWarehouse(root, LogWarehouse.open(root), footerBytes = Some(0L))
    val footers = Schema(
      IndexedSeq(
        Field("id", PType.Int64),
        Field("name", PType.Str),
        Field("tags", PType.ListT(PType.Str))
      )
    )
    def footerRows(ids: Seq[Long]) = batch(
      footers,
      ids.map(i =>
        Seq(
          i,
          if i % 3 == 0 then
            null
          else
            s"n${i}"
          ,
          Seq("a", s"${i % 2}")
        )
      )
    )
    f.replace("footers", footers, footerRows(1L to 5L))
    f.refresh()
    f.beginTransaction()
    f.upsertByKey(
      "footers",
      footers,
      Seq("id"),
      batch(Schema(IndexedSeq(footers(0))), Seq(Seq(2L))),
      footerRows(Seq(2L, 8L))
    )
    f.append("footers", footers, footerRows(6L to 7L))
    f.endTransaction(publish = true)
    f.refresh()

    val outside = mpc1Files.map((name, bytes) => putExternal(name, bytes))
    val mixed   = Schema(
      IndexedSeq(
        Field("id", PType.Int64),
        Field("name", PType.Str),
        Field("score", PType.Float64),
        Field("flag", PType.Bool),
        Field("n", PType.Int32)
      )
    )
    m.replace(
      "mixed",
      mixed,
      batch(mixed, Seq(Seq(1L, "one", 1.5, true, 10), Seq(2L, "two", null, null, null)))
    )
    m.refresh()
    m.addFiles("mixed", outside(0))
    m.refresh()
    val inSets = new LogWarehouse(root, m.catalog, maxInlineFileBytes = 1)
    inSets.addFiles("mixed", outside(1))
    m.refresh()
    m.alter(
      "mixed",
      Seq(
        TableAlteration.RenameColumn("name", "label"),
        TableAlteration.WidenColumn("n", PType.Int64)
      ),
      () => Nil,
      rewriteFiles = false
    )
    m.refresh()
    m.addFiles("mixed", outside(2))
    m.refresh()
    val relabeled = Schema(
      mixed.fields.updated(1, Field("label", PType.Str)).updated(4, Field("n", PType.Int64))
    )
    m.upsertByKey(
      "mixed",
      relabeled,
      Seq("id"),
      batch(Schema(IndexedSeq(relabeled(0))), Seq(Seq(4L), Seq(5L))),
      batch(relabeled, Seq(Seq(5L, "again", 0.5, true, 1L << 40)))
    )
    m.refresh()
    m.cloneTable("mixed_copy", "mixed", None)
    m.refresh()
    m.removeFiles("mixed", outside(2))
    m.refresh()
    m.compactNow()
    m.rewriteFiles("mixed_copy")
    m.refresh()

    // A mirror whose first version has no history mark, then marked cuts, a compaction, and a
    // rebuild at a lower version of another history
    def markedCut(version: Long, mark: Option[Long], rebuild: Boolean = false)(
        write: Map[String, String] => Unit
    ): Unit =
      val held = m.catalog.latest.tableNamed("oltp_marked")
      m.beginTransaction()
      if rebuild then
        m.drop("oltp_marked")
      write(
        Map(
          OltpMirror.sourceProperty  -> "marked",
          OltpMirror.versionProperty -> version.toString
        ) ++ mark.map(x => OltpMirror.markProperty -> x.toString)
      )
      val base =
        held
          .filterNot(_ => rebuild)
          .fold(Map.empty[String, Long]) { (id, row) =>
            OltpMirror.baseReads(
              id,
              row.properties(OltpMirror.versionProperty).toLong,
              OltpMirror.markOf(row.properties)
            )
          }
      m.recordReads(Map(OltpMirror.readsKey("marked") -> version) ++ base)
      m.endTransaction(publish = true)
      m.refresh()
    def upserted(deleted: Seq[Long], rows: Seq[Seq[Any]])(properties: Map[String, String]): Unit =
      m.upsertByKey(
        "oltp_marked",
        items,
        Seq("k"),
        batch(Schema(IndexedSeq(items(0))), deleted.map(Seq(_))),
        batch(items, rows)
      )
      m.setProperties("oltp_marked", properties)
    markedCut(2, None)(
      m.replace("oltp_marked", items, batch(items, Seq(Seq(1L, 10L), Seq(2L, 20L))), _)
    )
    markedCut(4, Some(4611686018427387904L))(upserted(Seq(1L), Seq(Seq(1L, 11L))))
    m.rewriteFiles("oltp_marked", RewriteOptions().withDeleteCoverage(0.0))
    m.refresh()
    markedCut(7, Some(9223372036854775807L))(upserted(Seq(2L, 3L), Seq(Seq(3L, 30L))))
    markedCut(5, Some(42L), rebuild = true)(
      m.replace("oltp_marked", items, batch(items, Seq(Seq(1L, 91L), Seq(4L, 94L))), _)
    )
    markedCut(6, Some(42L))(upserted(Seq(4L), Nil))

  end write

  private def committed(c: LogCatalog, ops: Seq[CatalogOp]): Unit =
    c.commit(ops) match
      case CommitResult.Committed(_) =>
        ()
      case other =>
        throw IllegalStateException(s"${ops} didn't commit: ${other}")

  private def schemaId(c: LogCatalog, name: String): LogId =
    c.latest.schemaRows.find(_._2 == name).map(_._1).get

  /**
    * Expires the database at `root` written by [[write]]: the database keeps its last 3 versions
    * and table `typed` its last one, the snapshot pins its version, and files no retained version
    * reads are deleted
    */
  def expire(root: String): Unit =
    val w = new LogWarehouse(root, LogWarehouse.open(root))
    w.setRetention(None, Some(0.0), Some(3))
    w.setRetention(Some("typed"), Some(0.0), Some(1))
    w.refresh()
    w.expireNow()

  /**
    * Expires the database at `root` written by [[write]] as [[expire]] does, at a time past the
    * grace period, so the log is truncated too: a horizon is committed, a root pruned under it is
    * written, and the batches below it are deleted
    */
  def truncate(root: String): Unit =
    val w = new LogWarehouse(root, LogWarehouse.open(root))
    w.setRetention(None, Some(0.0), Some(3))
    w.setRetention(Some("typed"), Some(0.0), Some(1))
    w.refresh()
    w.catalog.expire(None, System.currentTimeMillis() + 4L * 24 * 3600 * 1000)
    // A root pruned under the horizon
    w.catalog.compact(stateHash = true)

  private def rows(t: TableSource): Seq[String] =
    val types = t.schema.fields.map(_.ptype)
    t.scan(ScanSpec())
      .flatMap(b =>
        (0 until b.size).map(r =>
          types
            .indices
            .map { c =>
              val v = b.column(c).get(r)
              if v == null then
                "null"
              else
                ValueOps.toStr(v, types(c))
            }
            .mkString("[", ", ", "]")
        )
      )
      .toSeq
      .sorted

  /**
    * The description of the database at `root` that a golden database must keep: per branch, the
    * latest version, the [[CatalogStateHash]] at every version, and the rows of every table, at
    * every version of `main` and at the head of the other branches; then the result of `check`
    */
  def describe(root: String): String =
    val w              = new LogWarehouse(root, LogWarehouse.open(root))
    val out            = StringBuilder()
    val (_, retention) = RetentionRecord.latest(w.catalog.database)
    val branches       = LogBranches.Main +: w.catalog.branches.map(_.name).sorted
    branches.foreach { b =>
      val c = w.catalog.onBranch(b)
      out ++= s"branch ${b} head ${c.head}\n"
      val latest = c.latest
      (1L to c.head).foreach { seq =>
        val view = c.at(seq)
        if !latest.readable(seq) then
          out ++= s"  version ${seq} truncated\n"
        else
          out ++= s"  version ${seq} hash ${CatalogStateHash.of(view)}\n"
          // A table outside `main` is described as <schema>.<table>
          val inSchemas =
            view
              .tables
              .flatMap((id, row) =>
                row
                  .schema
                  .map(s => s"${view.schemaName(s).getOrElse(s.toString)}.${row.name}" -> id)
              )
              .toMap
          (view.tables.filter(_._2.schema.isEmpty).map(_._2.name).toSeq ++ inSchemas.keys)
            .sorted
            .foreach { name =>
              val t =
                if b == LogBranches.Main then
                  try
                    inSchemas.get(name) match
                      case Some(id) =>
                        CatalogExpiry.checkRetained(c, Some(id), seq, name)
                        w.tableOf(view, id, name).orNull
                      case None =>
                        w.tableAtVersion(name, seq, name)
                  catch
                    case e: WvletLangException if e.statusCode == StatusCode.VERSION_EXPIRED =>
                      out ++= s"    ${name} expired\n"
                      null
                else if seq == c.head then
                  inSchemas
                    .get(name)
                    .fold(w.tableOnBranch(name, b, name))(w.tableOf(view, _, name).orNull)
                else
                  null
              if t != null then
                out ++=
                  s"    ${name} ${t
                      .schema
                      .fields
                      .map(f => s"${f.name}:${f.ptype.name}")
                      .mkString(", ")}\n"
                rows(t).foreach(r => out ++= s"      ${r}\n")
            }
          view
            .workspaces
            .toSeq
            .sortBy(_._2.name)
            .foreach { (id, ws) =>
              val name =
                ws.schema
                  .fold(ws.name)(s => s"${view.schemaName(s).getOrElse(s.toString)}.${ws.name}")
              out ++= s"    workspace ${name} ${id}\n"
              view
                .entries(id)
                .foreach { (p, e) =>
                  val text = w
                    .catalog
                    .database
                    .read(e.objectPath)
                    .map { all =>
                      val off = e.offset.getOrElse(0L).toInt
                      String(all.slice(off, off + e.bytes.toInt), StandardCharsets.UTF_8).trim
                    }
                    .getOrElse("missing")
                  val at = e.offset.fold("")(o => s"@${o}")
                  out ++=
                    s"      ${p} ${e.objectPath}${at} ${e.bytes} ${e.crc32} ${e.sha256} ${e
                        .mode} ${text}\n"
                }
            }
        end if
      }
    }
    branches.foreach { b =>
      val c = w.catalog.onBranch(b)
      LogChangesets
        .read(c, LogChangesets.firstKept(c, c.latest) - 1, c.head)
        .foreach(x =>
          x.metadata
            .foreach(m =>
              out ++=
                s"metadata ${b} ${x.seq}.${x.ordinal} ${m.map(_.mkString("=")).mkString(", ")}\n"
            )
        )
    }
    out ++= s"retention ${retention.policy}\n"
    retention
      .branches
      .toSeq
      .sortBy(_._1)
      .foreach { (k, f) =>
        val tables = f.tables.toSeq.sortBy(_._1).map((t, n) => s" ${t}=${n}").mkString
        out ++= s"  floor ${k} ${f.floor}${tables} retired_bytes=${f.retiredBytes} " +
          s"retired_files=${f.retiredFiles}\n"
      }
    w.catalog
      .root
      .foreach(r =>
        out ++= s"root ${r.seq} hash ${r.stateHash.getOrElse("none")} " +
          s"retired_files=${r.state.retiredFiles}\n"
      )
    val storage = w.catalog.database
    branches.foreach { b =>
      val scope = IcebergExport.scopeOf(w.catalog.onBranch(b))
      IcebergExport
        .all(storage, Seq(scope))
        .sortBy(_.name)
        .foreach { e =>
          val missing = e.files.count(f => storage.read(f).isEmpty)
          val indexed = IcebergExport.ofTable(storage, scope, e.table).exists(_.name == e.name)
          out ++=
            s"export ${b} ${e.name} table ${e.table} version ${e.version} follow ${e.follow} " +
              s"files ${e.files.size} missing ${missing} indexed ${indexed}\n"
        }
    }
    branches.foreach { b =>
      val c = w.catalog.onBranch(b)
      LogSubscriptions
        .all(storage, LogSubscriptions.folderOf(c.branchId))
        .foreach { (n, s) =>
          val names = s.tables.map(id => c.latest.table(id).fold(id.toString)(_.name)).mkString(",")
          out ++=
            s"subscription ${b} ${s.name} record ${n} ${s.state} version ${s.version} tables " +
              s"[${names}] max_lag_millis ${s.maxLagMillis}\n"
        }
    }
    storage
      .list(WorkspaceGc.MarkFolder, limit = Int.MaxValue)
      .foreach { p =>
        storage
          .read(p)
          .map(WorkspaceMark.decode)
          .foreach(m => out ++= s"mark ${p} paths ${m.paths.mkString(", ")}\n")
      }
    storage
      .list(StagedMerges.folder, limit = Int.MaxValue)
      .foreach { p =>
        import StagedMerges.Record
        val text =
          StagedMerges.decode(storage.read(p).get) match
            case r: Record.Run =>
              def sha(e: Option[WorkspaceEntry]) = e.map(_.sha256.take(8)).getOrElse("-")
              val cs                             = r
                .conflicts
                .map(x =>
                  s"${x.name}/${x.path} ${StagedMerges.nameOf(x.reason)} ${sha(x.base)} " +
                    s"${sha(x.ours)} ${sha(x.theirs)} ${x.sides.take(8)}"
                )
              val kind =
                r.pick
                  .fold("run")((op, ordinal) =>
                    s"pick ${op.label} ordinal ${ordinal.getOrElse("-")}"
                  )
              s"${kind} ${r.source}@${r.seq} base ${r.base.map(_._2)} target ${r.targetSeq} " +
                s"message ${r.message} conflicts [${cs.mkString("; ")}]"
            case r: Record.Resolve =>
              s"resolve ${r.path} ${r.sides.take(8)} ${r.resolution}"
            case e: Record.End =>
              s"end committed ${e.committed}"
        out ++= s"merge ${p.stripPrefix(StagedMerges.folder)} ${text}\n"
      }
    storage
      .list(IndexFiles.Folder, limit = Int.MaxValue)
      .filter(p => IndexFiles.parse(p).exists((_, suffix) => IndexFiles.isCurrentText(suffix)))
      .foreach { p =>
        val segment = TextSegment.read(storage, p).get
        out ++=
          s"index ${p} ${segment.settings.analyzer.name} columns ${segment
              .settings
              .columnIds
              .mkString(",")} rows ${segment.rowCount}\n"
        val words = Seq("search", "caf", "東京", "run", "again", "w")
        segment
          .chunks
          .foreach { c =>
            for
              field <- segment.settings.columnIds.indices
              word  <- words
            do
              val cursor = c.source(IndexedSeq(field)).postings(0, word, true)
              val rows   = Iterator
                .iterate(cursor.advance(0))(r => cursor.advance(r + 1))
                .takeWhile(_ != PostingsCursor.End)
                .map(r => s"${r}x${cursor.frequency}")
                .mkString(" ")
              if rows.nonEmpty then
                out ++= s"  ${field} ${word}* ${rows}\n"
          }
      }
    storage
      .list(IndexFiles.Folder, limit = Int.MaxValue)
      .filter(p => IndexFiles.parse(p).exists((_, suffix) => IndexFiles.isCurrentVector(suffix)))
      .foreach { p =>
        val segment = VectorSegment.read(storage, p).get
        val metric  = segment.settings.metric
        out ++=
          s"index ${p} ${metric.name} column ${segment.settings.columnId} rows ${segment
              .rowCount}\n"
        segment
          .chunks
          .foreach { c =>
            out ++=
              s"  dimension ${c.dimension} exact ${c.exactRows.mkString(",")} last ${c
                  .lastRows
                  .mkString(",")}\n"
            // A file without the column has no clusters, and no query fits its dimension of 0
            def query = VectorQuery.of(Array.tabulate(c.dimension)(_ + 1.0), metric).get
            (0 until c.clusterCount).foreach { i =>
              val cluster          = c.cluster(i)
              def round(x: Double) = math.round(x * 1000)
              val estimates        = Seq.newBuilder[String]
              cluster.estimate(query, _ => true)((r, s) =>
                estimates += s"${cluster.rows(r)}:${round(s)}/${round(cluster.score(query, r))}"
              )
              out ++=
                s"  cluster ${round(c.centroidScore(i, query))} ${estimates
                    .result()
                    .mkString(" ")}\n"
            }
          }
      }
    storage
      .list(IndexFiles.Folder, limit = Int.MaxValue)
      .filter(p => FooterIndex.attemptOfIndex(p).isDefined)
      .foreach { p =>
        val index = FooterIndex.read(storage, p).get
        out ++= s"index ${p} footers\n"
        index
          .files
          .foreach { (file, size) =>
            val m = index.footer(file, size).get
            out ++= s"  ${file} bytes ${size} rows ${m.numRows} by ${m.createdBy.mkString}\n"
            m.rowGroups
              .foreach { g =>
                out ++= s"    row group ${g.ordinal} rows ${g.numRows} bytes ${g.totalByteSize}\n"
                g.columns
                  .foreach { c =>
                    def hex(b: Option[Array[Byte]]) = b.map(_.map(x => f"${x}%02x").mkString)
                    val stats                       = c.statistics
                    out ++=
                      s"      ${c.path.mkString(".")} ${c.physicalType} ${c.codec} ${c
                          .encodings
                          .mkString(",")} values ${c.numValues} bytes ${c.totalCompressedSize}/${c
                          .totalUncompressedSize} at ${c.dictionaryPageOffset} ${c
                          .dataPageOffset} nulls ${stats.flatMap(_.nullCount)} min ${hex(
                          stats.flatMap(_.min)
                        )} max ${hex(stats.flatMap(_.max))}\n"
                  }
              }
          }
      }
    val check = w.checkNow()
    out ++=
      s"check records ${check.logRecords} data_files ${check.dataFiles} partition_sets ${check
          .partitionSets} issues ${check.issues.size}\n"
    out.result()

  end describe

end LogGoldenDatabases
