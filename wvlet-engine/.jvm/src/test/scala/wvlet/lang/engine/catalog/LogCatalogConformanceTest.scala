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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.BranchFloor
import wvlet.lang.engine.catalog.lstore.CatalogExpiry
import wvlet.lang.engine.catalog.lstore.CatalogCondition
import wvlet.lang.engine.catalog.lstore.CatalogOp
import wvlet.lang.engine.catalog.lstore.CatalogOrphans
import wvlet.lang.engine.catalog.lstore.CatalogRoots
import wvlet.lang.engine.catalog.lstore.CatalogSemantics
import wvlet.lang.engine.catalog.lstore.ColumnRange
import wvlet.lang.engine.catalog.lstore.ColumnStats
import wvlet.lang.engine.catalog.lstore.ColumnDef
import wvlet.lang.engine.catalog.lstore.DataFile
import wvlet.lang.engine.catalog.lstore.PartitionSets
import wvlet.lang.engine.catalog.lstore.RetentionPolicy
import wvlet.lang.engine.catalog.lstore.RetentionRecord
import wvlet.lang.engine.catalog.lstore.SubscriptionRecord
import wvlet.lang.engine.catalog.lstore.SubscriptionState
import wvlet.lang.engine.catalog.lstore.FileId
import wvlet.lang.engine.catalog.lstore.LogCatalog
import wvlet.lang.engine.catalog.lstore.LogId
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.LogChangesets
import wvlet.lang.engine.catalog.lstore.LogMerges
import wvlet.lang.engine.catalog.lstore.LogWorkspaces
import wvlet.lang.engine.catalog.lstore.MergeBase
import wvlet.lang.engine.catalog.lstore.StagedMerges
import wvlet.lang.engine.catalog.lstore.WorkspaceEntry
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.TableWriter.AlterOp
import wvlet.lang.engine.TableWriter.ColumnSpec
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.engine.vector.Vec
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import scala.io.Source
import scala.util.Using

/** A catalog operation of the Lean model */
enum LogOp:
  case Create(schema: Option[LogId], name: String)
  case Drop(table: LogId)
  case Rename(table: LogId, schema: Option[LogId], name: String)
  case Append(table: LogId)
  case CreateSchema(name: String)
  case DropSchema(schema: LogId)
  case RenameSchema(schema: LogId, name: String)

/** The tables (with their schema), files, and schemas a read at one seq sees, as the model lists */
case class CatalogRead(
    tables: Seq[(LogId, Option[LogId], String)],
    files: Seq[(LogId, LogId)],
    schemas: Seq[(LogId, String)]
)

/**
  * Replays the traces of the Lean model of the L-Store catalog (formal/, exported by `lake exe
  * log-catalog-traces`). The model proves that a read at N of the versioned rows equals replaying
  * batches 1..N, and that the group committer's record, replayed without validation, equals
  * committing its transactions one by one. For each traced case this test commits the batches,
  * compares which transactions are accepted and what a read at every seq sees, and checks that a
  * follower replaying the records reads the same.
  *
  * The model's operations map to [[LogCatalog]]'s: an append adds one file, whose id `(seq, tx, op,
  * 0)` is the model's `(seq, tx, op)`, and a table's schema `null` is the implicit `main`. The
  * model gives a batch whose transactions all fail a seq with an empty record; the catalog writes
  * no batch then, so each batch here ends with an empty transaction, which is always accepted and
  * comes after the others.
  *
  * The `pruning` cases replay the model's file pruning (`Pruning.mayMatch`, proved never to drop a
  * file holding a matching row) against [[CatalogSemantics.mayMatch]].
  *
  * The `partitionSets` cases run the partition-set model's operations on one table, one per seq
  * from 2, each as a staged changeset: an attach writes a partition set and commits
  * `AttachPartitionSet`, and the same case runs again with every attach as `AddFiles`. Both must
  * accept the operations the model accepts and list the files it lists after each step, in its
  * order, and so must a follower. The `partitionSetPruning` cases check a pointer's merged
  * statistics ([[PartitionSets.merge]]) against the model's `pointerFile`.
  *
  * The `schemaRuns` replay the schema model's writes and changes through [[LogWarehouse]] and
  * [[TableWriter.alterTable]], with `log_metadata_schema_changes` on (files read by column id) and
  * off (every change rewrites the files), and compare the columns and rows after every step.
  *
  * The `rewriteRuns` commit the rewrite model's appends (`AddFiles`), rewrites (`AddFiles` plus
  * `RewriteFiles` naming it), and deletes (`RetireFiles` plus `AddFiles` of the kept rows, under
  * `NoMatchingFileSince` with the delete's base and range), one per seq from 2, and compare which
  * are accepted and the live files after each, on the committer and on a follower.
  */
class LogCatalogConformanceTest extends UniTest:

  private lazy val fixture: Map[String, JSONValue] =
    val text =
      Using.resource(
        Source.fromInputStream(
          getClass.getResourceAsStream("/wvlet/lang/engine/catalog/log-catalog-traces.json")
        )
      )(_.mkString)
    obj(JSON.parse(text))

  private def section(name: String): List[Map[String, JSONValue]] = arr(fixture(name)).map(obj)

  private val cases: List[Map[String, JSONValue]]   = section("cases")
  private val pruning: List[Map[String, JSONValue]] = section("pruning")

  private def obj(v: JSONValue): Map[String, JSONValue] =
    v match
      case JSONObject(entries) =>
        entries.toMap
      case other =>
        fail(s"Expected a JSON object: ${other.toJSON}")

  private def arr(v: JSONValue): List[JSONValue] =
    v match
      case JSONArray(elems) =>
        elems.toList
      case other =>
        fail(s"Expected a JSON array: ${other.toJSON}")

  private def str(v: JSONValue): String =
    v match
      case JSONString(s) =>
        s
      case other =>
        fail(s"Expected a JSON string: ${other.toJSON}")

  private def num(v: JSONValue): Long =
    v match
      case JSONLong(n) =>
        n
      case other =>
        fail(s"Expected a JSON number: ${other.toJSON}")

  private def bool(v: JSONValue): Boolean =
    v match
      case JSONBoolean(b) =>
        b
      case other =>
        fail(s"Expected a JSON boolean: ${other.toJSON}")

  private def id(v: JSONValue): LogId =
    arr(v).map(num) match
      case List(seq, tx, ord) =>
        LogId(seq, tx.toInt, ord.toInt)
      case other =>
        fail(s"Expected [seq, tx, ord]: ${other}")

  private def op(v: JSONValue): LogOp =
    val m = obj(v)
    str(m("op")) match
      case "create" =>
        LogOp.Create(schema(m("schema")), str(m("name")))
      case "drop" =>
        LogOp.Drop(id(m("table")))
      case "rename" =>
        LogOp.Rename(id(m("table")), schema(m("schema")), str(m("name")))
      case "append" =>
        LogOp.Append(id(m("table")))
      case "createSchema" =>
        LogOp.CreateSchema(str(m("name")))
      case "dropSchema" =>
        LogOp.DropSchema(id(m("schema")))
      case "renameSchema" =>
        LogOp.RenameSchema(id(m("schema")), str(m("name")))
      case other =>
        fail(s"Unknown operation: ${other}")

  private def schema(v: JSONValue): Option[LogId] =
    v match
      case JSONNull() =>
        None
      case other =>
        Some(id(other))

  private def expectedRead(v: JSONValue): (Long, CatalogRead) =
    val m      = obj(v)
    val tables = arr(m("tables")).map { t =>
      arr(t) match
        case List(i, s, n) =>
          (id(i), schema(s), str(n))
        case other =>
          fail(s"Expected [id, schema, name]: ${other}")
    }
    val schemas = arr(m("schemas")).map { t =>
      arr(t) match
        case List(i, n) =>
          (id(i), str(n))
        case other =>
          fail(s"Expected [id, name]: ${other}")
    }
    val files = arr(m("files")).map { f =>
      arr(f) match
        case List(i, t) =>
          (id(i), id(t))
        case other =>
          fail(s"Expected [id, table]: ${other}")
    }
    (num(m("seq")), CatalogRead(tables, files, schemas))

  // The model lists rows in the order they were added; a catalog may list them in any order
  private def sorted(r: CatalogRead): CatalogRead = CatalogRead(
    r.tables.sortBy(_._1),
    r.files.sortBy(_._1),
    r.schemas.sortBy(_._1)
  )

  test("the fixture covers the scenarios") {
    (cases.size > 200) shouldBe true
    cases.map(c => str(c("name"))) shouldContain "recreate a dropped name"
    cases.map(c => str(c("name"))) shouldContain "a schema with a table can't be dropped"
  }

  private def toCatalogOp(op: LogOp): CatalogOp =
    op match
      case LogOp.Create(s, name) =>
        CatalogOp.CreateTable(name, Seq(ColumnDef("id", "long")), s)
      case LogOp.Drop(t) =>
        CatalogOp.DropTable(t)
      case LogOp.Rename(t, s, name) =>
        CatalogOp.RenameTable(t, name, s)
      case LogOp.Append(t) =>
        CatalogOp.AddFiles(t, 1, Seq(DataFile("data/f.parquet", 1, 1)))
      case LogOp.CreateSchema(name) =>
        CatalogOp.CreateSchema(name)
      case LogOp.DropSchema(s) =>
        CatalogOp.DropSchema(s)
      case LogOp.RenameSchema(s, name) =>
        CatalogOp.RenameSchema(s, name)

  private def read(catalog: LogCatalog, seq: Long): CatalogRead =
    val view = catalog.at(seq)
    CatalogRead(
      view.tables.map((id, row) => (id, row.schema, row.name)).toSeq,
      view
        .partitions
        .map { case ((t, f), _) =>
          LogId(f.seq, f.tx, f.op) -> t
        }
        .toSeq,
      view.schemaRows
    )

  test("should commit and read every traced case as the model does") {
    for (c, index) <- cases.zipWithIndex do
      val label    = s"case ${index} (${str(c("name"))})"
      val batches  = arr(c("batches")).map(b => arr(b).map(tx => arr(tx).map(op)))
      val storage  = MemoryLogStorage()
      val catalog  = LogCatalog.create(storage)
      val accepted = batches.map { b =>
        val txs     = b.map(ops => catalog.transaction(ops.map(toCatalogOp)))
        val results = catalog.commitAll(txs :+ catalog.transaction(Seq.empty))
        results
          .init
          .map {
            case CommitResult.Committed(_) =>
              true
            case CommitResult.Conflict(_) =>
              false
            case other =>
              fail(s"${label}: unexpected ${other}")
          }
      }
      val expected = arr(c("accepted")).map(b => arr(b).map(bool))
      if accepted != expected then
        fail(s"${label}: accepted ${accepted}, but the model accepts ${expected}")

      val follower = LogCatalog.open(storage)
      follower.head shouldBe catalog.head

      for r <- arr(c("reads")) do
        val (seq, want) = expectedRead(r)
        val got         = sorted(read(catalog, seq))
        if got != sorted(want) then
          fail(s"${label}: the read at ${seq} is ${got}, but the model reads ${sorted(want)}")
        sorted(read(follower, seq)) shouldBe got
  }

  // A bound of the model: null is unknown or open
  private def bound(v: JSONValue): LogValue =
    v match
      case JSONNull() =>
        LogValue.NullValue
      case other =>
        LogValue.LongValue(num(other))

  test("should prune files by statistics as the model does") {
    (pruning.size > 200) shouldBe true
    for (c, index) <- pruning.zipWithIndex do
      val stats = arr(c("stats")).map { s =>
        arr(s) match
          case List(col, min, max, nulls) =>
            ColumnStats(num(col).toInt, bound(min), bound(max), num(nulls))
          case other =>
            fail(s"Expected [col, min, max, nulls]: ${other}")
      }
      val predicate = arr(c("predicate")).map { r =>
        arr(r) match
          case List(col, lo, hi) =>
            ColumnRange(num(col).toInt, bound(lo), bound(hi))
          case other =>
            fail(s"Expected [col, lo, hi]: ${other}")
      }
      val file = DataFile("data/f.parquet", num(c("rows")), 1, stats)
      val got  = CatalogSemantics.mayMatch(file, predicate)
      if got != bool(c("mayMatch")) then
        fail(s"pruning case ${index}: mayMatch is ${got}, but the model gives ${!got}")
  }

  private def statsOf(v: JSONValue): Seq[ColumnStats] = arr(v).map { s =>
    arr(s) match
      case List(col, min, max, nulls) =>
        ColumnStats(num(col).toInt, bound(min), bound(max), num(nulls))
      case other =>
        fail(s"Expected [col, min, max, nulls]: ${other}")
  }

  // Runs the model's operations on a new catalog: attach as a partition set, or as inline files
  private def runPartitionSets(
      ops: List[Map[String, JSONValue]],
      pointers: Boolean,
      compactEach: Boolean = false,
      dropSourceOnClone: Boolean = false
  ) =
    val storage = MemoryLogStorage()
    val catalog = LogCatalog.create(storage)
    catalog.commit(Seq(CatalogOp.CreateTable("t", Seq(ColumnDef("id", "long"))))) shouldBe
      CommitResult.Committed(1)
    var table = LogId(1, 0, 0)
    val steps = ops.map { op =>
      val seq   = catalog.head + 1
      val files =
        (n: Long) =>
          (0L until n).map(i =>
            DataFile(
              s"data/${seq}-${i}.parquet",
              1,
              1,
              Seq(
                ColumnStats(
                  0,
                  LogValue.LongValue(seq * 10 + i),
                  LogValue.LongValue(seq * 10 + i),
                  0
                )
              )
            )
          )
      val tx = catalog.begin()
      val ok =
        try
          str(op("op")) match
            case "add" =>
              tx.stage(Seq(CatalogOp.AddFiles(table, 1, files(num(op("files"))))))
            case "attach" if pointers =>
              val fs    = files(num(op("files")))
              val path  = s"partition_sets/${table}/${seq}.parquet"
              val bytes = PartitionSets.encode(table.toString, 1, Seq(0 -> PType.Int64), fs)
              storage.put(path, bytes)
              tx.stage(
                Seq(
                  CatalogOp.AttachPartitionSet(
                    table,
                    1,
                    PartitionSets.pointer(path, bytes, Seq(0), fs)
                  )
                )
              )
            case "attach" =>
              tx.stage(Seq(CatalogOp.AddFiles(table, 1, files(num(op("files"))))))
            case "retire" =>
              val List(o, n) = arr(op("file")).map(num): @unchecked
              tx.stage(Seq(CatalogOp.RetireFiles(table, Seq(FileId(o, 0, 0, n.toInt)))))
            case "retire_all" =>
              tx.stage(Seq(CatalogOp.RetireAll(table)))
            case "clone" if dropSourceOnClone =>
              // The model follows the clone only; the source's files then follow the drop
              tx.stage(
                Seq(CatalogOp.CloneTable(s"c${seq}", table, seq - 1), CatalogOp.DropTable(table))
              )
            case "clone" =>
              tx.stage(Seq(CatalogOp.CloneTable(s"c${seq}", table, seq - 1)))
          end match
          true
        catch
          case e: wvlet.lang.api.WvletLangException
              if e.statusCode == wvlet.lang.api.StatusCode.INVALID_ARGUMENT =>
            false
      if ok then
        tx.commit() shouldBe CommitResult.Committed(seq)
        if str(op("op")) == "clone" then
          table = LogId(seq, 0, 0)
      else
        tx.discard()
        // The model gives a rejected operation its seq too
        catalog.commit(Seq.empty) shouldBe CommitResult.Committed(seq)
      if compactEach then
        catalog.compact()
      (ok, table, seq)
    }
    rootRuns = steps.map(_._3)
    lastCatalog = catalog
    val follower = LogCatalog.open(storage)
    steps.map { (ok, t, seq) =>
      val got = catalog.at(seq).files(t).map((f, _) => (f.seq, f.n.toLong))
      follower.at(seq).files(t).map((f, _) => (f.seq, f.n.toLong)) shouldBe got
      (ok, got)
    }

  end runPartitionSets

  // The seqs and catalog of the last run, for checking its roots
  private var rootRuns: List[Long]    = Nil
  private var lastCatalog: LogCatalog = null

  // The model's file ids, as `[op, n]` pairs
  private def fileIds(v: JSONValue): Set[(Long, Long)] =
    arr(v)
      .map(f =>
        arr(f).map(num) match
          case List(o, n) =>
            (o, n)
          case other =>
            fail(s"Expected [op, n]: ${other}")
      )
      .toSet

  // The ids of the data files among `paths`, named `data/<op>-<n>.parquet` by the run
  private def dataIds(paths: Set[String]): Set[(Long, Long)] = paths
    .filter(_.startsWith("data/"))
    .map { p =>
      val List(o, n) = p.stripPrefix("data/").stripSuffix(".parquet").split('-').toList: @unchecked
      (o.toLong, n.toLong)
    }

  // Every file id a root holds, over all tables
  private def rootIds(c: LogCatalog, seq: Long): Set[(Long, Long)] =
    val r = CatalogRoots.read(c.storage, c.database, seq).filter(_.seq == seq).get
    r.sets
      .flatMap(s => lstore.StoredPartitionSets(c.database).scanRoot(s.set))
      .map(f => (f.id.seq, f.id.n.toLong))
      .toSet

  test(
    "should read every traced case from a root and its tail, with the batches before it deleted"
  ) {
    // FullRoots.read_root_tail and read_truncated: the model's reads at every version are what a
    // catalog reads from a root at any seq plus the batches after it alone
    for (c, index) <- cases.zipWithIndex do
      val label   = s"case ${index} (${str(c("name"))})"
      val batches = arr(c("batches")).map(b => arr(b).map(tx => arr(tx).map(op)))
      val storage = MemoryLogStorage()
      val catalog = LogCatalog.create(storage)
      val roots   = batches.flatMap { b =>
        catalog.commitAll(
          b.map(ops => catalog.transaction(ops.map(toCatalogOp))) :+ catalog.transaction(Seq.empty)
        )
        catalog.compact().map(_.seq)
      }
      for root <- roots.distinct do
        val copy = MemoryLogStorage()
        storage
          .list("", limit = Int.MaxValue)
          .filterNot(p => LogStorage.isLogPath(p) && LogStorage.seqOf(p) <= root)
          .foreach(p => copy.putIfAbsent(p, storage.read(p).get))
        val reader = LogCatalog.open(copy, maxRootSeq = root)
        reader.root.map(_.seq) shouldBe Some(root)
        for r <- arr(c("reads")) do
          val (seq, want) = expectedRead(r)
          val got         = sorted(read(reader, seq))
          if got != sorted(want) then
            fail(
              s"${label}: from root ${root}, the read at ${seq} is ${got}, but the model reads ${sorted(
                  want
                )}"
            )
  }

  // A copy of `storage` without its log batches below `seq`
  private def withoutBatchesBelow(storage: MemoryLogStorage, seq: Long): MemoryLogStorage =
    val copy = MemoryLogStorage()
    storage
      .list("", limit = Int.MaxValue)
      .filterNot(p => LogStorage.isLogPath(p) && LogStorage.seqOf(p) < seq)
      .foreach(p => copy.putIfAbsent(p, storage.read(p).get))
    copy

  test("should read every traced case at or above a horizon from a pruned root as the model does") {
    // Horizon.past_read_root: a root pruned under the horizon, with the batches below it deleted,
    // reads at every version at or above it what the model reads
    for (c, index) <- cases.zipWithIndex do
      val label   = s"case ${index} (${str(c("name"))})"
      val batches = arr(c("batches")).map(b => arr(b).map(tx => arr(tx).map(op)))
      val storage = MemoryLogStorage()
      val catalog = LogCatalog.create(storage)
      batches.foreach { b =>
        catalog.commitAll(
          b.map(ops => catalog.transaction(ops.map(toCatalogOp))) :+ catalog.transaction(Seq.empty)
        )
      }
      val last = catalog.head
      for h <- 1L to last do
        val copy   = withoutBatchesBelow(storage, 0L)
        val writer = LogCatalog.open(copy)
        writer.commit(Seq(CatalogOp.SetHorizon(h))) shouldBe CommitResult.Committed(last + 1)
        writer.compact()
        val reader = LogCatalog.open(withoutBatchesBelow(copy, h))
        reader.root.map(_.seq) shouldBe Some(last + 1)
        for r <- arr(c("reads")) do
          val (seq, want) = expectedRead(r)
          if seq >= h then
            val got = sorted(read(reader, seq))
            if got != sorted(want) then
              fail(
                s"${label}: under horizon ${h}, the read at ${seq} is ${got}, but the model " +
                  s"reads ${sorted(want)}"
              )
  }

  test("should accept a read of the past under a horizon as the model's commit rule does") {
    // Horizon.pastOk: CreateSnapshot, CloneTable, and RestoreTable at a version commit only at or
    // above the horizon or at a snapshot's version, and a node that opens from the root pruned
    // under it replays them all
    for c <- section("horizon") do
      val (h, pins, at, ok) =
        (num(c("horizon")), arr(c("pins")).map(num), num(c("seq")), bool(c("ok")))
      val label   = s"horizon ${h}, pins ${pins}, read at ${at}"
      val storage = MemoryLogStorage()
      val catalog = LogCatalog.create(storage)
      catalog.commit(Seq(CatalogOp.CreateTable("a", Seq(ColumnDef("id", "long")))))
      val a           = catalog.latest.tableId("a").get
      def add(n: Int) = CatalogOp.AddFiles(a, 1, Seq(DataFile(s"data/f${n}.parquet", 1, 1)))
      Seq(add(2), add(3), CatalogOp.RetireAll(a), add(5)).foreach(op => catalog.commit(Seq(op)))
      if pins.nonEmpty then
        catalog.commit(pins.map(p => CatalogOp.CreateSnapshot(s"p${p}", None, p)))
      catalog.commit(Seq(CatalogOp.SetHorizon(h))).isInstanceOf[CommitResult.Committed] shouldBe
        true
      for op <- Seq(
          CatalogOp.CloneTable(s"c", a, at),
          CatalogOp.RestoreTable(a, "a", at),
          CatalogOp.CreateSnapshot("x", Some(a), at)
        )
      do
        val accepted = catalog.commit(Seq(op)).isInstanceOf[CommitResult.Committed]
        if accepted != ok then
          fail(s"${label}: ${op.opName} is accepted: ${accepted}, but the model says ${ok}")
      catalog.compact()
      val reader = LogCatalog.open(withoutBatchesBelow(storage, h))
      reader.head shouldBe catalog.head
      for
        s <- (h to catalog.head) ++ pins
        if s >= 1
      do
        sorted(read(reader, s)) shouldBe sorted(read(catalog, s))
  }

  test("should commit the attempts of a request once, as the model does") {
    // Requests.run_once: at most one commit of a request is at or above the horizon, on the node
    // that commits and on one that opens from a root after every step
    val ids = IndexedSeq.fill(3)(ULID.newULIDString)
    for (run, index) <- section("requestRuns").zipWithIndex do
      val storage = MemoryLogStorage()
      val catalog = LogCatalog.create(storage)
      catalog.commit(Seq(CatalogOp.CreateTable("a", Seq(ColumnDef("id", "long")))))
      val a     = catalog.latest.tableId("a").get
      val steps = arr(run("steps")).map(obj)
      for (step, i) <- steps.zipWithIndex do
        val label = s"request run ${index}, step ${i} (${step.keys.mkString(",")})"
        step.get("ids") match
          case Some(ks) =>
            val attempts = arr(ks).map { k =>
              val tx = catalog.begin(requestId = Some(ids(num(k).toInt)))
              tx.append(
                CatalogOp.AddFiles(a, 1, Seq(DataFile(s"data/${tx.attemptId}-0.parquet", 1, 1)))
              )
              tx
            }
            catalog.commitAll(attempts.map(_.toTransaction))
          case None =>
            catalog.commit(Seq(CatalogOp.SetHorizon(num(step("horizon")))))
        if i % 2 == 1 then
          catalog.compact()
        val want = arr(step("committed")).map {
          case v: JSONLong =>
            Some(num(v))
          case _ =>
            None
        }
        for c <- Seq(catalog, LogCatalog.open(storage)) do
          val got = (c.head, c.latest.files(a).size.toLong, ids.map(c.committedRequest).toList)
          if got != (num(step("head")), num(step("commits")), want) then
            fail(s"${label}: got ${got}, but the model says ${step}")
    end for
  }

  test("should compact into roots that hold every added file, and read the same, as the model") {
    val sets = section("partitionSets")
    for (c, index) <- sets.zipWithIndex do
      val label = s"partition set case ${index} (${str(c("name"))})"
      val ops   = arr(c("ops")).map(obj)
      val plain = runPartitionSets(ops, pointers = true)
      val got   = runPartitionSets(ops, pointers = true, compactEach = true)
      if got != plain then
        fail(s"${label}: reads with roots ${got}, without ${plain}")
      val catalog = lastCatalog
      val noRoots = LogCatalog.open(catalog.database, maxRootSeq = 0)
      // Root k covers the operations before step k; the model numbers the steps from seq 2
      for
        (root, k) <- arr(c("roots")).map(obj).zipWithIndex
        if k > 0
      do
        val seq  = rootRuns(k - 1)
        val want = (arr(root("live")) ++ arr(root("hist")))
          .map(f =>
            arr(f).map(num) match
              case List(o, n) =>
                (o, n)
              case other =>
                fail(s"Expected [op, n]: ${other}")
          )
          .toSet
        num(root("bound")) shouldBe seq + 1
        val ids = rootIds(catalog, seq)
        if ids != want then
          fail(s"${label}: root ${seq} holds ${ids}, but the model gives ${want}")
        // A reader of this root sees every version, with statistics, as full replay
        val reader = LogCatalog.open(catalog.database, maxRootSeq = seq)
        reader.root.map(_.seq) shouldBe Some(seq)
        for s <- 0L to catalog.head do
          val tables = noRoots.at(s).tables.map(_._1).toSeq
          for t <- tables do
            reader.at(s).files(t) shouldBe noRoots.at(s).files(t)
          reader.at(s).partitions.toSeq shouldBe noRoots.at(s).partitions.toSeq
    end for
  }

  test("should keep the files a retained version reads as the expiry model does") {
    val sets = section("partitionSets")
    for (c, index) <- sets.zipWithIndex do
      val label = s"partition set case ${index} (${str(c("name"))})"
      runPartitionSets(arr(c("ops")).map(obj), pointers = true, dropSourceOnClone = true)
      val catalog = lastCatalog
      for e <- arr(c("expiry")).map(obj) do
        val floor = num(e("floor"))
        // The model's floor counts the operations applied; the table is created at version 1
        val kept      = CatalogExpiry.kept(catalog, BranchFloor(floor + 1), catalog.head)
        val wantFiles = fileIds(e("files"))
        val wantSets  = arr(e("sets")).map(num).toSet
        val files     = dataIds(kept)
        val gotSets   = kept
          .filter(_.startsWith("partition_sets/"))
          .map(p => p.split('/').last.stripSuffix(".parquet").toLong)
        if files != wantFiles || gotSets != wantSets then
          fail(
            s"${label}, floor ${floor}: keeps files ${files} and sets ${gotSets}, but the model " +
              s"gives ${wantFiles} and ${wantSets}"
          )
      end for
    end for
  }

  test("should keep the files changes from a subscription's cursor read as the model does") {
    val sets = section("partitionSets")
    for (c, index) <- sets.zipWithIndex do
      val label = s"partition set case ${index} (${str(c("name"))})"
      runPartitionSets(arr(c("ops")).map(obj), pointers = true, dropSourceOnClone = true)
      val catalog = lastCatalog
      for e <- arr(c("subscriptions")).map(obj) do
        // The model counts the operations applied at the cursor; the table is created at version 1
        val cursor = num(e("cursor")) + 1
        val pin    = SubscriptionRecord("s", LogBranches.Main, Nil, cursor, Long.MaxValue, 0L)
        val floor  = CatalogExpiry.floorOf(
          catalog,
          // No protection of the source a clone drops, which the model leaves out
          RetentionPolicy(days = 0, versions = 1, droppedDays = 0),
          BranchFloor(),
          // Past every commit, so days: 0 alone retains only the latest version
          System.currentTimeMillis() + 1000,
          catalog.head,
          Seq(pin)
        )
        floor.floor shouldBe num(e("floor")) + 1
        val kept = dataIds(CatalogExpiry.kept(catalog, floor, catalog.head))
        if kept != fileIds(e("files")) then
          fail(
            s"${label}, cursor ${cursor}: keeps ${kept}, but the model gives ${fileIds(e("files"))}"
          )
      end for
    end for
  }

  test("should pin a stale subscription for a grace period as the model does") {
    for e <- section("staleSubscriptions") do
      val mark =
        e("mark") match
          case JSONNull() =>
            None
          case v =>
            Some(num(v))
      val grace = num(e("grace"))
      val time  = num(e("time"))
      val s     = SubscriptionRecord(
        "s",
        LogBranches.Main,
        Nil,
        1L,
        1L,
        mark.getOrElse(0L),
        mark.fold(SubscriptionState.live)(_ => SubscriptionState.stale)
      )
      s.pinned(time, grace) shouldBe bool(e("pinned"))
      // A read finds the stale record once it is put
      val seen = mark.filter(_ <= time).fold(s.copy(state = SubscriptionState.live))(_ => s)
      seen.isLive shouldBe bool(e("readOk"))
  }

  test("should keep and restore a protected dropped table's files as the expiry model does") {
    val sets = section("partitionSets")
    for (c, index) <- sets.zipWithIndex do
      val label = s"partition set case ${index} (${str(c("name"))})"
      runPartitionSets(arr(c("ops")).map(obj), pointers = true, dropSourceOnClone = true)
      val catalog   = lastCatalog
      val (id, row) =
        catalog.latest.tables.toSeq match
          case Seq(t) =>
            t
          case other =>
            fail(s"${label}: expected one live table, got ${other}")
      // The model reads at d = the operations applied, version d + 1 here
      val before = catalog.head
      catalog.commit(Seq(CatalogOp.DropTable(id))) shouldBe CommitResult.Committed(before + 1)
      val floor = CatalogExpiry.floorOf(
        catalog,
        RetentionPolicy(days = 0, versions = 1),
        BranchFloor(),
        // Past every commit, so days: 0 retains only the latest version
        System.currentTimeMillis() + 1000,
        catalog.head
      )
      floor.floor shouldBe before + 1
      floor.of(id) shouldBe before
      val dropped = obj(c("dropped"))
      val kept    = dataIds(
        CatalogExpiry.kept(catalog, BranchFloor(before + 1, Map(id -> before)), catalog.head)
      )
      if kept != fileIds(dropped("files")) then
        fail(s"${label}: keeps ${kept}, but the model gives ${fileIds(dropped("files"))}")
      catalog.commit(Seq(CatalogOp.RestoreTable(id, row.name, before))) shouldBe
        CommitResult.Committed(before + 2)
      val restored = catalog.latest.files(id).map((f, _) => (f.seq, f.n.toLong)).toSet
      if restored != fileIds(dropped("restored")) then
        fail(s"${label}: restores ${restored}, but the model gives ${fileIds(dropped("restored"))}")
    end for
  }

  test("should keep a table restored after its floor as the expiry model does") {
    val sets = section("partitionSets")
    for (c, index) <- sets.zipWithIndex do
      val label = s"partition set case ${index} (${str(c("name"))})"
      runPartitionSets(arr(c("ops")).map(obj), pointers = true, dropSourceOnClone = true)
      val catalog   = lastCatalog
      val (id, row) =
        catalog.latest.tables.toSeq match
          case Seq(t) =>
            t
          case other =>
            fail(s"${label}: expected one live table, got ${other}")
      // Restored at the version before the drop, so the restore commits no file operation
      val before = catalog.head
      catalog.commit(Seq(CatalogOp.DropTable(id))) shouldBe CommitResult.Committed(before + 1)
      catalog.commit(Seq(CatalogOp.RestoreTable(id, row.name, before))) shouldBe
        CommitResult.Committed(before + 2)
      for e <- arr(c("restoredExpiry")).map(obj) do
        val floor = num(e("floor"))
        val want  = fileIds(e("files"))
        // The model's floor counts the steps applied; the table is created at version 1
        val kept = dataIds(CatalogExpiry.kept(catalog, BranchFloor(floor + 1), catalog.head))
        if kept != want then
          fail(s"${label}, floor ${floor}: keeps ${kept}, but the model gives ${want}")
      end for
    end for
  }

  test("should never remove a file a model run names as garbage") {
    val afterGrace = System.currentTimeMillis() + 4 * CatalogOrphans.DefaultGraceMillis
    val sets       = section("partitionSets")
    for (c, index) <- sets.zipWithIndex do
      val label   = s"partition set case ${index} (${str(c("name"))})"
      val ops     = arr(c("ops")).map(obj)
      val results = runPartitionSets(ops, pointers = true, compactEach = true)
      val catalog = lastCatalog
      val storage = catalog.database
      // The data files and partition sets of each operation the run accepted, as the run names them
      val named =
        ops
          .zip(rootRuns)
          .zip(results.map(_._1))
          .collect { case ((op, seq), true) =>
            val n    = op.get("files").map(num).getOrElse(0L)
            val sets = storage.list("partition_sets/").filter(_.endsWith(s"/${seq}.parquet"))
            (0L until n).map(i => s"data/${seq}-${i}.parquet") ++ sets
          }
          .flatten
      named.filter(_.startsWith("data/")).foreach(p => storage.put(p, Array(1.toByte)))
      storage.put("data/orphan.parquet", Array(1.toByte))
      val latest = catalog.latest
      // Every version below the latest expired, so only the latest root stays
      RetentionRecord.update(storage)(_ =>
        RetentionRecord(branches = Map(LogBranches.Main -> BranchFloor(catalog.head)))
      )
      catalog.removeOrphans(now = afterGrace)
      val missing = named.filter(storage.read(_).isEmpty)
      if missing.nonEmpty then
        fail(s"${label}: garbage collection removed ${missing}")
      storage.read("data/orphan.parquet") shouldBe None
      val reopened = LogCatalog.open(storage)
      storage.list("roots/").filter(LogStorage.rootSeqOf(_).isDefined).size shouldBe
        catalog.root.size
      reopened.root.map(_.seq) shouldBe catalog.root.map(_.seq)
      for (t, _) <- latest.tables do
        reopened.latest.files(t).toSeq shouldBe latest.files(t).toSeq
    end for
  }

  test("should keep the files of partition sets as the model does, with pointers or inline") {
    val sets = section("partitionSets")
    (sets.size > 500) shouldBe true
    for (c, index) <- sets.zipWithIndex do
      val label = s"partition set case ${index} (${str(c("name"))})"
      val ops   = arr(c("ops")).map(obj)
      val want  = arr(c("valid"))
        .map(bool)
        .zip(
          arr(c("reads")).map(r =>
            arr(r).map(f =>
              arr(f).map(num) match
                case List(o, n) =>
                  (o, n)
                case other =>
                  fail(s"Expected [op, n]: ${other}")
            )
          )
        )
      for pointers <- Seq(true, false) do
        val got = runPartitionSets(ops, pointers)
        if got != want then
          fail(s"${label} (pointers: ${pointers}): got ${got}, but the model gives ${want}")
  }

  test("should prune a partition set by merged statistics as the model does") {
    val cases = section("partitionSetPruning")
    (cases.size > 1000) shouldBe true
    for (c, index) <- cases.zipWithIndex do
      val files = arr(c("files")).map { f =>
        val m = obj(f)
        DataFile("data/f.parquet", num(m("rows")), 1, statsOf(m("stats")))
      }
      val predicate = arr(c("predicate")).map { r =>
        arr(r) match
          case List(col, lo, hi) =>
            ColumnRange(num(col).toInt, bound(lo), bound(hi))
          case other =>
            fail(s"Expected [col, lo, hi]: ${other}")
      }
      val pointer = PartitionSets.pointer(
        "partition_sets/t/1.parquet",
        Array.emptyByteArray,
        Seq(0),
        files
      )
      val got = CatalogSemantics.mayMatch(pointer.asDataFile, predicate)
      if got != bool(c("mayMatch")) then
        fail(
          s"partition set pruning case ${index}: mayMatch is ${got}, but the model gives ${!got}"
        )
  }

  // A model value of column type `t`: write k's column id i holds 100 * k + i
  test("should commit rewrites and deletes as the rewrite model does") {
    val runs = section("rewriteRuns")
    runs.size > 10 shouldBe true
    runs.foreach { run =>
      val name    = str(run("name"))
      val storage = MemoryLogStorage()
      val catalog = LogCatalog.create(storage)
      catalog.commit(Seq(CatalogOp.CreateTable("t", Seq(ColumnDef("id", "long"))))) shouldBe
        CommitResult.Committed(1)
      val table = LogId(1, 0, 0)
      // The model's file (seq, n) is file n of the seq's add operation
      val ids               = scala.collection.mutable.Map.empty[(Long, Long), FileId]
      def key(v: JSONValue) =
        arr(v).map(num) match
          case List(q, n) =>
            (q, n)
          case other =>
            fail(s"Not a file key: ${other}")
      def fileId(v: JSONValue): FileId =
        val (q, n) = key(v)
        ids.getOrElse((q, n), FileId(q, 0, 9, n.toInt))
      def files(seq: Long, v: JSONValue): Seq[DataFile] = arr(v)
        .zipWithIndex
        .map { (f, i) =>
          val vals = arr(f).map(num)
          DataFile(
            s"data/${seq}-${i}.parquet",
            vals.size,
            1,
            Seq(ColumnStats(0, LogValue.LongValue(vals.min), LogValue.LongValue(vals.max), 0))
          )
        }
      val steps = arr(run("ops"))
        .map(obj)
        .zip(arr(run("steps")).map(obj))
        .map { (op, step) =>
          val seq           = catalog.head + 1
          val tx            = catalog.begin()
          val added         = files(seq, op("files"))
          val (ord, staged) =
            try
              str(op("op")) match
                case "append" =>
                  tx.stage(Seq(CatalogOp.AddFiles(table, 1, added)))
                  (0, true)
                case "rewrite" =>
                  val srcs = arr(op("srcs")).map(fileId)
                  tx.stage(
                    Seq(CatalogOp.AddFiles(table, 1, added), CatalogOp.RewriteFiles(table, srcs, 0))
                  )
                  (0, true)
                case _ =>
                  val range = ColumnRange(
                    0,
                    LogValue.LongValue(num(op("lo"))),
                    LogValue.LongValue(num(op("hi")))
                  )
                  tx.stage(
                    Seq(CatalogOp.RetireFiles(table, arr(op("retire")).map(fileId))) ++
                      Option.when(added.nonEmpty)(CatalogOp.AddFiles(table, 1, added)),
                    Seq(
                      wvlet
                        .lang
                        .engine
                        .catalog
                        .lstore
                        .CatalogCondition
                        .NoMatchingFileSince(table, num(op("base")), Seq(range))
                    )
                  )
                  (1, true)
            catch
              case e: wvlet.lang.api.WvletLangException
                  if e.statusCode == wvlet.lang.api.StatusCode.INVALID_ARGUMENT =>
                (0, false)
          val accepted =
            staged && (
              tx.commit() match
                case CommitResult.Committed(s) =>
                  s shouldBe seq
                  true
                case _ =>
                  false
            )
          if !accepted then
            tx.discard()
            catalog.commit(Seq.empty) shouldBe CommitResult.Committed(seq)
          else
            added.indices.foreach(n => ids((seq, n.toLong)) = FileId(seq, 0, ord, n))
          val model = arr(step("files")).map(key).sorted
          (accepted, bool(step("accepted")), seq, model)
        }
      val keyOf    = ids.map(_.swap).toMap
      val follower = LogCatalog.open(storage)
      steps.foreach { (accepted, expected, seq, model) =>
        // The run's name and seq say where a difference is
        (name, seq, accepted) shouldBe (name, seq, expected)
        (name, seq, catalog.at(seq).files(table).map((f, _) => keyOf(f)).sorted) shouldBe
          (name, seq, model)
        (name, seq, follower.at(seq).files(table).map((f, _) => keyOf(f)).sorted) shouldBe
          (name, seq, model)
      }
    }
  }

  private def valueOf(t: PType, v: JSONValue): Any =
    v match
      case JSONNull() =>
        null
      case _ =>
        val n = num(v)
        t match
          case PType.Int32 =>
            n.toInt
          case PType.Int64 =>
            n
          case PType.Float64 =>
            n.toDouble
          case _ =>
            s"s${n}"

  private def ptypeOf(name: String): PType = LogWarehouse.ptypeOf(name)

  test("should read files of every schema version as the schema model does") {
    val runs = section("schemaRuns")
    (runs.size > 60) shouldBe true
    for
      c            <- runs;
      metadataOnly <- Seq(true, false)
    do
      val label  = s"${str(c("name"))} (metadata-only: ${metadataOnly})"
      val engine =
        if metadataOnly then
          WvletEngine()
        else
          WvletEngine().withOptimizer(
            OptimizerOptions().withDisabled(Optimization.LogMetadataSchemaChanges)
          )
      val root =
        s"target/engine-lstore-schema-runs/${System.nanoTime()}-${scala
            .util
            .Random
            .nextInt(1000000)}"
      val w      = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
      val writer = TableWriter(engine, Some(w))
      var schema = Schema(IndexedSeq(Field("a", PType.Int64), Field("b", PType.Int32)))
      w.replace("t", schema, Nil)
      w.refresh()
      var writes = 0
      for (st, after) <- arr(c("steps")).map(obj).zip(arr(c("after")).map(obj)) do
        def has(column: String)                      = schema.fields.exists(_.name == column)
        def alter(op: AlterOp, column: String): Unit =
          engine.catalog.register(w.table("t"))
          def run(): Unit = writer.alterTable("t", Seq(op))
          if bool(after("applied")) then
            run()
          else
            op match
              case AlterOp.SetType(c, _) if has(c) =>
              // The engine rewrites the rows for a type that the model can't widen to
              case _ =>
                val expected =
                  if has(column) then
                    StatusCode.INVALID_ARGUMENT
                  else
                    StatusCode.COLUMN_NOT_FOUND
                intercept[WvletLangException](run()).statusCode shouldBe expected
        str(st("step")) match
          case "write" =>
            // Column id i of write k holds 100 * k + i: ids from the catalog's current schema
            val ids  = w.catalog.latest.schema(w.catalog.latest.tableNamed("t").get._1).map(_._1)
            val cols = schema
              .fields
              .zip(ids)
              .map((f, i) =>
                Vec.fromValues(f.ptype, Seq(valueOf(f.ptype, JSONLong(100L * writes + i))))
              )
            w.append("t", schema, Seq(Batch(cols.toArray, 1)))
            writes += 1
          case "add" =>
            val name = str(st("name"))
            alter(AlterOp.AddColumn(ColumnSpec(name, ptypeOf(str(st("type"))))), name)
          case "drop" =>
            val name = str(st("name"))
            alter(AlterOp.DropColumn(name), name)
          case "rename" =>
            val from = str(st("from"))
            alter(AlterOp.RenameColumn(from, str(st("to"))), from)
          case "widen" =>
            val name = str(st("name"))
            alter(AlterOp.SetType(name, ptypeOf(str(st("type")))), name)
          case other =>
            fail(s"Unknown schema step: ${other}")
        w.refresh()
        val columns = arr(after("columns")).map(col =>
          arr(col) match
            case List(n, t) =>
              (str(n), ptypeOf(str(t)))
            case other =>
              fail(s"Expected [name, type]: ${other}")
        )
        val t = w.table("t")
        schema = Schema(columns.map((n, p) => Field(n, p)).toIndexedSeq)
        t.schema.fields.map(f => (f.name, f.ptype)) shouldBe columns
        val want = arr(after("rows")).map(r =>
          arr(r).zip(columns).map((v, col) => valueOf(col._2, v))
        )
        val got = t
          .scan(ScanSpec())
          .toSeq
          .flatMap(b => (0 until b.size).map(i => b.row(i).toList))
          .sortBy(_.head.asInstanceOf[Long])
        if got != want then
          fail(s"${label}: got ${got}, but the model gives ${want}")
      end for
    end for
  }

  test("should commit and read delete files as the delete-file model does") {
    import wvlet.lang.engine.catalog.lstore.CatalogCondition
    import wvlet.lang.engine.catalog.lstore.LogDeletes
    import wvlet.lang.engine.catalog.lstore.PartitionRow
    val runs = section("deleteRuns")
    runs.size > 50 shouldBe true
    runs.foreach { run =>
      val name    = str(run("name"))
      val storage = MemoryLogStorage()
      val catalog = LogCatalog.create(storage)
      catalog.commit(
        Seq(CatalogOp.CreateTable("t", Seq(ColumnDef("k", "long"), ColumnDef("v", "long"))))
      ) shouldBe CommitResult.Committed(1)
      val table = LogId(1, 0, 0)
      // The model names a data file and a delete file by the seq that added it
      val dataIds = scala.collection.mutable.Map.empty[Long, FileId]
      val delIds  = scala.collection.mutable.Map.empty[Long, FileId]
      val rowsOf  = scala.collection.mutable.Map.empty[String, Seq[(Long, Long)]]
      val keysOf  = scala.collection.mutable.Map.empty[String, Set[Long]]
      def pairs(v: JSONValue): Seq[(Long, Long)] = arr(v).map(r =>
        arr(r).map(num) match
          case List(k, x) =>
            (k, x)
          case other =>
            fail(s"Not a row: ${other}")
      )
      def stats(col: Int, vs: Seq[Long]): Seq[ColumnStats] =
        if vs.isEmpty then
          Nil
        else
          Seq(ColumnStats(col, LogValue.LongValue(vs.min), LogValue.LongValue(vs.max), 0))
      def dataFile(seq: Long, rows: Seq[(Long, Long)]): DataFile =
        val path = s"data/${seq}.parquet"
        rowsOf(path) = rows
        DataFile(path, rows.size, 1, stats(0, rows.map(_._1)) ++ stats(1, rows.map(_._2)))
      def deleteFile(seq: Long, keys: Seq[Long]): DataFile =
        val path = s"data/${seq}-deletes.parquet"
        keysOf(path) = keys.toSet
        DataFile(path, keys.size, 1, stats(0, keys))
      def ids(v: JSONValue): Seq[Long] = arr(v).map(num)
      // The visible rows, by the delete files that apply to each data file
      def visible(c: LogCatalog, seq: Long, pruning: Boolean): Seq[(Long, Long)] =
        val view    = c.at(seq)
        val deletes = view.deleteFiles(table)
        view
          .files(table)
          .flatMap { (f, p) =>
            val applied = LogDeletes
              .applying(f, p, deletes, pruning)
              .flatMap(d => keysOf(d._2.file.path))
            rowsOf(p.file.path).filterNot(r => applied.contains(r._1))
          }
          .sorted
      val steps = arr(run("ops"))
        .map(obj)
        .zip(arr(run("steps")).map(obj))
        .map { (op, step) =>
          val seq             = catalog.head + 1
          val tx              = catalog.begin()
          val (ops, conds, _) =
            str(op("op")) match
              case "append" =>
                (Seq(CatalogOp.AddFiles(table, 1, Seq(dataFile(seq, pairs(op("rows")))))), Nil, 0)
              case "cut" =>
                val keys = arr(op("keys")).map(num)
                val rows = pairs(op("rows"))
                val del  =
                  Option.when(keys.nonEmpty)(
                    CatalogOp.AddDeletes(table, 1, Seq(0), deleteFile(seq, keys))
                  )
                val add =
                  Option.when(rows.nonEmpty)(CatalogOp.AddFiles(table, 1, Seq(dataFile(seq, rows))))
                (del.toSeq ++ add, Nil, del.size)
              case "compact" =>
                val rm = ids(op("rm"))
                (
                  Seq(
                    CatalogOp.AddFiles(table, 1, Seq(dataFile(seq, pairs(op("rows"))))),
                    CatalogOp.RewriteFiles(
                      table,
                      ids(op("ids")).map(i => dataIds.getOrElse(i, FileId(i, 0, 9, 0))),
                      0,
                      Some(num(op("since")))
                    )
                  ) ++
                    Option.when(rm.nonEmpty)(
                      CatalogOp.RewriteFiles(
                        table,
                        rm.map(i => delIds.getOrElse(i, FileId(i, 0, 9, 0))),
                        -1
                      )
                    ),
                  Nil,
                  0
                )
              // A plain retire, which the committer checks as a compaction's (the compaction
              // case replays the RewriteFiles form)
              case "retire" =>
                (
                  Seq(
                    CatalogOp.RetireFiles(
                      table,
                      ids(op("rm")).map(i => delIds.getOrElse(i, FileId(i, 0, 9, 0)))
                    )
                  ),
                  Nil,
                  -1
                )
              case "delete" =>
                val rows  = pairs(op("rows"))
                val range = ColumnRange(
                  0,
                  LogValue.LongValue(num(op("lo"))),
                  LogValue.LongValue(num(op("hi")))
                )
                (
                  Seq(
                    CatalogOp.RetireFiles(
                      table,
                      ids(op("ids")).map(i => dataIds.getOrElse(i, FileId(i, 0, 9, 0)))
                    )
                  ) ++
                    Option.when(rows.nonEmpty)(
                      CatalogOp.AddFiles(table, 1, Seq(dataFile(seq, rows)))
                    ),
                  Seq(CatalogCondition.NoMatchingFileSince(table, num(op("base")), Seq(range))),
                  1
                )
              case _ =>
                (
                  Seq(CatalogOp.AddFiles(table, 1, Seq(dataFile(seq, pairs(op("rows")))))),
                  Seq(CatalogCondition.NoFileChangeSince(table, num(op("base")))),
                  0
                )
          val staged =
            try
              tx.stage(ops, conds)
              true
            catch
              case e: wvlet.lang.api.WvletLangException
                  if e.statusCode == wvlet.lang.api.StatusCode.INVALID_ARGUMENT =>
                false
          val accepted =
            staged && (
              tx.commit() match
                case CommitResult.Committed(s) =>
                  s shouldBe seq
                  true
                case _ =>
                  false
            )
          if !accepted then
            tx.discard()
            catalog.commit(Seq.empty) shouldBe CommitResult.Committed(seq)
          else
            ops
              .zipWithIndex
              .foreach {
                case (_: CatalogOp.AddDeletes, i) =>
                  delIds(seq) = FileId(seq, 0, i, 0)
                case (_: CatalogOp.AddFiles, i) =>
                  dataIds(seq) = FileId(seq, 0, i, 0)
                case _ =>
              }
          (accepted, step, seq)
        }
      val follower = LogCatalog.open(storage)
      steps.foreach { (accepted, step, seq) =>
        // The run's name and seq say where a difference is
        (name, seq, accepted) shouldBe (name, seq, bool(step("accepted")))
        for c <- Seq(catalog, follower) do
          val view = c.at(seq)
          (name, seq, view.files(table).map(_._1.seq).sorted) shouldBe
            (name, seq, ids(step("files")).sorted)
          (name, seq, view.deleteFiles(table).map(_._1.seq).sorted) shouldBe
            (name, seq, ids(step("dels")).sorted)
          for pruning <- Seq(true, false) do
            (name, seq, pruning, visible(c, seq, pruning)) shouldBe
              (name, seq, pruning, pairs(step("rows")))
      }
    }
  }

  test("should commit and read every traced workspace run as the model does") {
    val runs = section("workspaceRuns")
    (runs.size > 50) shouldBe true
    runs.foreach { run =>
      val name    = str(run("name"))
      val storage = MemoryLogStorage()
      val catalog = LogCatalog.create(storage)
      def commit(txId: String, ops: Seq[CatalogOp], conds: Seq[CatalogCondition]) =
        catalog.commitAll(Seq(catalog.transaction(ops, conds, txId = txId))).head
      commit("w0", Seq(CatalogOp.CreateWorkspace("w", Map.empty)), Nil)
      val w = catalog.latest.tableId("w").get
      // A trace entry's tag is its size, so a read tells which put it came from
      def puts(txId: String, v: JSONValue): CatalogOp = CatalogOp.PutFiles(
        w,
        arr(v)
          .zipWithIndex
          .map { (e, k) =>
            val Seq(p, tag) = arr(e)
            str(p) -> WorkspaceEntry(s"workspaces/w/${txId}-${k}", num(tag), 0L, "0" * 64)
          }
      )
      // Model version v is seq v + 1: the workspace is created at seq 1
      var seq   = 1L
      val steps = arr(run("steps"))
        .zipWithIndex
        .map { (s, i) =>
          val step   = obj(s)
          val op     = obj(step("step"))
          val txId   = s"t${i}"
          val paths  = op.get("paths").map(arr(_).map(str)).getOrElse(Nil)
          val result =
            str(op("kind")) match
              case "put" =>
                commit(txId, Seq(puts(txId, op("entries"))), Nil)
              case "delete" =>
                commit(txId, Seq(CatalogOp.DeleteFiles(w, paths)), Nil)
              case _ =>
                commit(
                  txId,
                  Seq(puts(txId, op("entries"))),
                  Seq(CatalogCondition.NoPathChangeSince(w, num(op("base")) + 1, paths))
                )
          val accepted = result.isInstanceOf[CommitResult.Committed]
          if accepted then
            seq += 1
          (accepted, step, seq)
        }
      catalog.compact()
      val follower = LogCatalog.open(storage)
      steps.foreach { (accepted, step, seq) =>
        (name, seq, accepted) shouldBe (name, seq, bool(step("ok")))
        val expected = arr(step("entries")).map { e =>
          val Seq(p, tag) = arr(e)
          (str(p), num(tag))
        }
        for c <- Seq(catalog, follower) do
          (name, seq, c.at(seq).entries(w).map((p, e) => (p, e.bytes)).toList) shouldBe
            (name, seq, expected)
      }
    }
  }

  test("should give every traced workspace run's path changes as the model does") {
    val runs = section("pathChangeRuns")
    (runs.size > 50) shouldBe true
    runs.foreach { run =>
      val name    = str(run("name"))
      val catalog = LogCatalog.create(MemoryLogStorage())
      def commit(txId: String, ops: Seq[CatalogOp], conds: Seq[CatalogCondition]) =
        catalog.commitAll(Seq(catalog.transaction(ops, conds, txId = txId))).head
      commit("w0", Seq(CatalogOp.CreateWorkspace("w", Map.empty)), Nil)
      val w = catalog.latest.tableId("w").get
      // A tag is the entry's size; its last digit is its content, so tags 3 and 13 are a repack
      def puts(txId: String, v: JSONValue): CatalogOp = CatalogOp.PutFiles(
        w,
        arr(v)
          .zipWithIndex
          .map { (e, k) =>
            val Seq(p, tag) = arr(e)
            str(p) ->
              WorkspaceEntry(s"workspaces/w/${txId}-${k}", num(tag), 0L, f"${num(tag) % 10}%064x")
          }
      )
      // The seq of each model version: the workspace is created at seq 1
      val seqs = Seq.newBuilder[Long]
      seqs += 1L
      arr(run("steps"))
        .zipWithIndex
        .foreach { (s, i) =>
          val op     = obj(s)
          val txId   = s"t${i}"
          val paths  = op.get("paths").map(arr(_).map(str)).getOrElse(Nil)
          val result =
            str(op("kind")) match
              case "put" =>
                commit(txId, Seq(puts(txId, op("entries"))), Nil)
              case "delete" =>
                commit(txId, Seq(CatalogOp.DeleteFiles(w, paths)), Nil)
              case _ =>
                commit(
                  txId,
                  Seq(puts(txId, op("entries"))),
                  Seq(CatalogCondition.NoPathChangeSince(w, num(op("base")) + 1, paths))
                )
          result match
            case CommitResult.Committed(seq) =>
              seqs += seq
            case _ =>
        }
      val versions = seqs.result()
      def rendered(cs: Seq[LogWorkspaces.PathChange]): List[(String, Option[Long], Option[Long])] =
        cs.map(c => (c.path, c.old.map(_.bytes), c.neu.map(_.bytes))).toList
      def expected(v: JSONValue): List[(String, Option[Long], Option[Long])] = arr(v).map { e =>
        val Seq(p, o, n)      = arr(e)
        def tag(t: JSONValue) = Option.when(!t.isInstanceOf[JSON.JSONNull])(num(t))
        (str(p), tag(o), tag(n))
      }
      val perTx = arr(run("changes")).map(expected)
      perTx.size shouldBe versions.size - 1
      versions
        .zip(versions.tail)
        .zip(perTx)
        .foreach { case ((a, b), want) =>
          val got = LogWorkspaces.txChanges(catalog.at(a), w, LogChangesets.read(catalog, a, b))
          (name, b, rendered(got)) shouldBe (name, b, want)
        }
      // Over the whole run at once, each transaction's changes are taken against the earlier ones'
      val whole = LogWorkspaces.txChanges(
        catalog.at(versions.head),
        w,
        LogChangesets.read(catalog, versions.head, versions.last)
      )
      (name, rendered(whole)) shouldBe (name, perTx.flatten)
      arr(run("net")).foreach { n =>
        val Seq(i, j, d) = arr(n)
        val (a, b)       = (versions(num(i).toInt), versions(num(j).toInt))
        val got          = LogWorkspaces.diff(catalog.at(a).entries(w), catalog.at(b).entries(w))
        (name, a, b, rendered(got)) shouldBe (name, a, b, expected(d))
      }
    }
  }

  test("should merge every traced path as the model does") {
    val cases = section("merge3").toSeq
    cases.size shouldBe 64
    def content(v: JSONValue): Option[String] =
      v match
        case _: JSONNull =>
          None
        case x =>
          Some(s"content ${num(x)}")
    // One path per case, with a type that never merges by line
    val paths = cases.zipWithIndex.map((c, i) => f"p${i}%02d.png" -> c)
    val main  = LogCatalog.create(MemoryLogStorage())
    val w     = new LogWarehouse("memory", main)
    w.createWorkspace("docs", Map.empty, ifNotExists = false)
    def set(branch: LogWarehouse, from: String, to: String): Unit =
      val (puts, deletes) = paths
        .filter((_, c) => content(c(from)) != content(c(to)))
        .partition((_, c) => content(c(to)).isDefined)
      branch.putFiles(
        "docs",
        puts.map((p, c) => LogWorkspaces.Upload(p, content(c(to)).get.getBytes("UTF-8")))
      )
      branch.removeFiles("docs", deletes.map(_._1))
    w.putFiles(
      "docs",
      paths.flatMap((p, c) =>
        content(c("base")).map(s => LogWorkspaces.Upload(p, s.getBytes("UTF-8")))
      )
    )
    main.createBranch("dev")
    val dev = new LogWarehouse("memory", LogCatalog.open(main.database))
    dev.useBranch("dev")
    set(dev, "base", "theirs")
    w.refresh()
    set(w, "base", "ours")
    val conflicts =
      w.mergeBranch("dev") match
        case StagedMerges.Outcome.Conflicts(_, cs, _) =>
          cs.map(_.path)
        case other =>
          fail(s"Expected conflicts: ${other}")
    conflicts shouldBe paths.filter((_, c) => bool(c("conflict"))).map(_._1)
    // The model's entry at a conflict is ours
    conflicts.foreach(p => w.resolveConflict("docs", p, LogWarehouse.ResolveUsing.Ours))
    val head = main.head
    val view = main.latest
    val id   = w.workspaceIdAt("docs", head).get
    main.latest.merges.size shouldBe 1
    paths.foreach { (p, c) =>
      (p, view.entry(id, p).map(e => String(w.readEntry(e), "UTF-8"))) shouldBe
        (p, content(c("entry")))
    }
  }

  test("should find every traced merge base, clock, and pin as the model does") {
    val runs = section("mergeBaseRuns")
    (runs.size > 100) shouldBe true
    var crissCross = 0
    runs.foreach { run =>
      val name                                 = str(run("name"))
      val storage                              = MemoryLogStorage()
      val main                                 = LogCatalog.create(storage)
      val opened                               = scala.collection.mutable.Map(0L -> main)
      def record(c: LogCatalog, op: CatalogOp) =
        c.commit(Seq(op)).isInstanceOf[CommitResult.Committed] shouldBe true
      arr(run("events")).foreach { e =>
        val ev = arr(e)
        (str(ev.head), ev.tail.map(num)) match
          case ("fork", Seq(b, from)) =>
            opened(from).createBranch(s"b${b}")
            opened(b) = main.onBranch(s"b${b}")
          case ("commit", Seq(b)) =>
            record(opened(b), CatalogOp.CommitMessage("a commit"))
          case (_, Seq(t, b)) =>
            val (target, source) = (opened(t), opened(b))
            val m = LogMerges.mergeFrom(source -> source.head, target -> target.head, None)
            // The model leaves out a merge of an ancestor
            if m.ancestors.nonEmpty then
              record(target, m)
          case other =>
            fail(s"Unknown event: ${other}")
      }
      val reopened = LogCatalog.open(storage)
      val branches = opened
        .toSeq
        .sortBy(_._1)
        .map { case (b, c) =>
          b -> reopened.onBranch(c.branch)
        }
      val idOf                               = branches.map((b, c) => b -> c.branchId).toMap
      def node(v: JSONValue): (String, Long) =
        val Seq(b, s) = arr(v).map(num)
        idOf(b) -> s
      val heads = branches.map((b, c) => b -> (c -> c.head)).toMap
      arr(run("heads"))
        .map(obj)
        .foreach { h =>
          val (c, seq) = heads(num(h("branch")))
          // A branch forked from an empty log has no version
          val (_, want) = node(h("head"))
          (name, seq) shouldBe (name, want)
          (name, LogMerges.clock(c, seq)) shouldBe (name, arr(h("clock")).map(node).toMap)
        }
      arr(run("bases"))
        .map(obj)
        .foreach { p =>
          val candidates = arr(p("candidates")).map(node).sortBy(_._1)
          val expected   =
            p("base") match
              case _: JSONNull if candidates.isEmpty =>
                MergeBase.Empty
              case _: JSONNull =>
                crissCross += 1
                MergeBase.CrissCross(candidates)
              case v =>
                val (b, s) = node(v)
                MergeBase.At(b, s)
          val (a, b) = (heads(num(p("a"))), heads(num(p("b"))))
          (name, LogMerges.baseOf(a, b, branches.map(_._2))) shouldBe (name, expected)
          (name, LogMerges.baseOf(b, a, branches.map(_._2))) shouldBe (name, expected)
        }
      (name, LogMerges.oldestNamed(heads.values.toSeq)) shouldBe
        (name, arr(run("pins")).map(node).toMap)
    }
    (crissCross > 0) shouldBe true
  }

end LogCatalogConformanceTest

/** [[LogCatalogConformanceTest]] with every root's workspace chunks read at open */
class LogCatalogEagerChunksConformanceTest extends LogCatalogConformanceTest:
  override protected def beforeAll: Unit =
    sys.props(wvlet.lang.engine.plan.OptimizerOptions.PropertyName) = "lstore_lazy_workspace_chunks"

  override protected def afterAll: Unit = sys
    .props
    .remove(wvlet.lang.engine.plan.OptimizerOptions.PropertyName)
