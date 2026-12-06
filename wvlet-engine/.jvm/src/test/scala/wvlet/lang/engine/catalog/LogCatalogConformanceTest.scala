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

import wvlet.lang.engine.catalog.lstore.BranchFloor
import wvlet.lang.engine.catalog.lstore.CatalogExpiry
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
import wvlet.lang.engine.catalog.lstore.FileId
import wvlet.lang.engine.catalog.lstore.LogCatalog
import wvlet.lang.engine.catalog.lstore.LogId
import wvlet.lang.engine.vector.PType
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogValue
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

import scala.io.Source
import scala.util.Using

/** A catalog operation of the Lean model */
enum LogOp:
  case Create(name: String)
  case Drop(table: LogId)
  case Rename(table: LogId, name: String)
  case Append(table: LogId)

/** The tables and files a read at one seq sees, as the model lists them */
case class CatalogRead(tables: Seq[(LogId, String)], files: Seq[(LogId, LogId)])

/**
  * Replays the traces of the Lean model of the L-Store catalog (formal/, exported by `lake exe
  * log-catalog-traces`). The model proves that a read at N of the versioned rows equals replaying
  * batches 1..N, and that the group committer's record, replayed without validation, equals
  * committing its transactions one by one. For each traced case this test commits the batches,
  * compares which transactions are accepted and what a read at every seq sees, and checks that a
  * follower replaying the records reads the same.
  *
  * The model's operations map to [[LogCatalog]]'s: an append adds one file, whose id `(seq, tx, op,
  * 0)` is the model's `(seq, tx, op)`. The model gives a batch whose transactions all fail a seq
  * with an empty record; the catalog writes no batch then, so each batch here ends with an empty
  * transaction, which is always accepted and comes after the others.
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
        LogOp.Create(str(m("name")))
      case "drop" =>
        LogOp.Drop(id(m("table")))
      case "rename" =>
        LogOp.Rename(id(m("table")), str(m("name")))
      case "append" =>
        LogOp.Append(id(m("table")))
      case other =>
        fail(s"Unknown operation: ${other}")

  private def expectedRead(v: JSONValue): (Long, CatalogRead) =
    val m      = obj(v)
    val tables = arr(m("tables")).map { t =>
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
    (num(m("seq")), CatalogRead(tables, files))

  // The model lists rows in the order they were added; a catalog may list them in any order
  private def sorted(r: CatalogRead): CatalogRead = CatalogRead(
    r.tables.sortBy(_._1),
    r.files.sortBy(_._1)
  )

  test("the fixture covers the scenarios") {
    (cases.size > 200) shouldBe true
    cases.map(c => str(c("name"))) shouldContain "recreate a dropped name"
  }

  private def toCatalogOp(op: LogOp): CatalogOp =
    op match
      case LogOp.Create(name) =>
        CatalogOp.CreateTable(name, Seq(ColumnDef("id", "long")))
      case LogOp.Drop(t) =>
        CatalogOp.DropTable(t)
      case LogOp.Rename(t, name) =>
        CatalogOp.RenameTable(t, name)
      case LogOp.Append(t) =>
        CatalogOp.AddFiles(t, 1, Seq(DataFile("data/f.parquet", 1, 1)))

  private def read(catalog: LogCatalog, seq: Long): CatalogRead =
    val view = catalog.at(seq)
    CatalogRead(
      view.tables.map((id, row) => id -> row.name).toSeq,
      view
        .partitions
        .map { case ((t, f), _) =>
          LogId(f.seq, f.tx, f.op) -> t
        }
        .toSeq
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

  // Every file id a root holds statistics of, over all tables
  private def rootIds(c: LogCatalog, seq: Long): Set[(Long, Long)] =
    val r = CatalogRoots.read(c.storage, c.database, seq).filter(_.seq == seq).get
    // A read before the root's seq sees its live and history sets
    r.tables
      .keys
      .flatMap(t => c.at(0).rootFiles(r, t, Nil).keys)
      .map(f => (f.seq, f.n.toLong))
      .toSet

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
        val wantFiles =
          arr(e("files"))
            .map(f =>
              arr(f).map(num) match
                case List(o, n) =>
                  (o, n)
                case other =>
                  fail(s"Expected [op, n]: ${other}")
            )
            .toSet
        val wantSets = arr(e("sets")).map(num).toSet
        val files    = kept
          .filter(_.startsWith("data/"))
          .map { p =>
            val List(o, n) =
              p.stripPrefix("data/").stripSuffix(".parquet").split('-').toList: @unchecked
            (o.toLong, n.toLong)
          }
        val gotSets = kept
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
      val dropped                                = obj(c("dropped"))
      def pairs(v: JSONValue): Set[(Long, Long)] =
        arr(v)
          .map(f =>
            arr(f).map(num) match
              case List(o, n) =>
                (o, n)
              case other =>
                fail(s"Expected [op, n]: ${other}")
          )
          .toSet
      val kept = CatalogExpiry
        .kept(catalog, BranchFloor(before + 1, Map(id -> before)), catalog.head)
        .filter(_.startsWith("data/"))
        .map { p =>
          val List(o, n) =
            p.stripPrefix("data/").stripSuffix(".parquet").split('-').toList: @unchecked
          (o.toLong, n.toLong)
        }
      if kept != pairs(dropped("files")) then
        fail(s"${label}: keeps ${kept}, but the model gives ${pairs(dropped("files"))}")
      catalog.commit(Seq(CatalogOp.RestoreTable(id, row.name, before))) shouldBe
        CommitResult.Committed(before + 2)
      val restored = catalog.latest.files(id).map((f, _) => (f.seq, f.n.toLong)).toSet
      if restored != pairs(dropped("restored")) then
        fail(s"${label}: restores ${restored}, but the model gives ${pairs(dropped("restored"))}")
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
      storage.list("root/").size shouldBe catalog.root.size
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

end LogCatalogConformanceTest
