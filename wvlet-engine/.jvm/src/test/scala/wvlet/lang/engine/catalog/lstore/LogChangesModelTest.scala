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
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import scala.collection.mutable
import scala.util.Random

/**
  * `changes(t, from: a)` of a table with delete files, against the rows readers see: random batches
  * of transactions (group commit) of appends, keyed upserts and deletes that add delete files,
  * copy-on-write deletes, compactions, retires of delete files, replaces, columns added and dropped
  * without rewriting files, and restores of earlier versions. Applying the changes from `a` to the
  * rows at `a` gives the rows at `b`, and the per-transaction changes sum to the net form, before
  * and after expiry
  */
class LogChangesModelTest extends UniTest:
  private val schema    = Schema(IndexedSeq(Field("k", PType.Int64), Field("v", PType.Int64)))
  private val keySchema = Schema(IndexedSeq(Field("k", PType.Int64)))

  private class Model(seed: Int):
    val rnd  = Random(seed)
    val root = s"target/engine-lstore-changes/${System.nanoTime()}-${seed}"
    val w    = LogWarehouse(root)
    w.catalog.commit(Seq(CreateTable("t", Seq(ColumnDef("k", "long"), ColumnDef("v", "long")))))
    w.refresh()
    val t: LogId = w.catalog.latest.tableId("t").get
    // The rows of each data file and the keys of each delete file, by path
    val rowsOf    = mutable.Map.empty[String, Seq[(Long, Long)]]
    val keysOf    = mutable.Map.empty[String, Set[Long]]
    private var n = 0

    private def write(s: Schema, cols: Seq[Seq[Long]], count: Int): DataFile =
      n += 1
      val rel   = s"data/model/${n}.parquet"
      val batch = Batch(cols.map(c => Vec.fromValues(PType.Int64, c)).toArray, count)
      val ids   = s.fields.indices.map(Some(_))
      var size  = 0L
      w.catalog
        .database
        .putStream(rel) { out =>
          val sum = LogFiles.ChecksumStream(out)
          DataFileWriter.writeParquet(
            sum,
            s,
            Iterator(batch),
            s.fields.indices.map(LogTable.fieldIdOf)
          )
          size = sum.size
        }
      DataFile(rel, count, size, ColumnStatistics.of(s, ids, Seq(batch)))

    def dataFile(rows: Seq[(Long, Long)]): DataFile =
      val f = write(schema, Seq(rows.map(_._1), rows.map(_._2)), rows.size)
      rowsOf(f.path) = rows
      f

    def deleteFile(keys: Seq[Long]): DataFile =
      val f = write(keySchema, Seq(keys), keys.size)
      keysOf(f.path) = keys.toSet
      f

    def view: CatalogView = w.catalog.latest

    def visible(f: FileId, p: PartitionRow): Seq[(Long, Long)] =
      val hidden =
        LogDeletes
          .applying(f, p, view.deleteFiles(t), pruning = false)
          .flatMap(d => keysOf(d._2.file.path))
          .toSet
      rowsOf(p.file.path).filterNot(r => hidden(r._1))

    private def someRows(): Seq[(Long, Long)] =
      Seq.fill(1 + rnd.nextInt(3))((rnd.nextInt(8).toLong, rnd.nextInt(100).toLong))

    // Whether a transaction of the current batch changed the schema, which a second one would
    // conflict with
    private var schemaChanged = false

    // One transaction against the latest version, or none when it has nothing to do
    def randomTx(): Option[Seq[CatalogOp]] =
      val files = view.files(t)
      val dels  = view.deleteFiles(t)
      rnd.nextInt(9) match
        case 0 =>
          Some(Seq(AddFiles(t, 1, Seq(dataFile(someRows())))))
        case 1 | 2 =>
          // A keyed upsert or delete: a delete file of its keys, then the new rows of some of them
          val keys = Seq.fill(1 + rnd.nextInt(2))(rnd.nextInt(8).toLong).distinct
          val rows = keys.filter(_ => rnd.nextBoolean()).map(k => (k, rnd.nextInt(100).toLong))
          Some(
            Seq(AddDeletes(t, 1, Seq(0), deleteFile(keys))) ++
              Option.when(rows.nonEmpty)(AddFiles(t, 1, Seq(dataFile(rows))))
          )
        case 3 if files.nonEmpty =>
          // A copy-on-write delete of one key from a file
          val (f, p) = files(rnd.nextInt(files.size))
          val key    = rnd.nextInt(8).toLong
          val kept   = visible(f, p).filterNot(_._1 == key)
          Some(
            Seq(RetireFiles(t, Seq(f))) ++
              Option.when(kept.nonEmpty)(AddFiles(t, 1, Seq(dataFile(kept))))
          )
        case 4 if files.size >= 2 =>
          // A compaction of two files, applying the delete files that hide their rows
          val srcs  = rnd.shuffle(files).take(2)
          val rows  = srcs.flatMap(visible)
          val since =
            srcs
              .flatMap((f, p) => LogDeletes.applying(f, p, dels, pruning = false).map(_._1.seq))
              .maxOption
          if rows.isEmpty then
            Some(Seq(RewriteFiles(t, srcs.map(_._1), -1)))
          else
            Some(
              Seq(AddFiles(t, 1, Seq(dataFile(rows))), RewriteFiles(t, srcs.map(_._1), 0, since))
            )
        case 5 if dels.nonEmpty =>
          // Retire a delete file; the committer rejects it while it still hides rows
          val d = dels(rnd.nextInt(dels.size))._1
          if rnd.nextBoolean() then
            Some(Seq(RetireFiles(t, Seq(d))))
          else
            Some(Seq(RewriteFiles(t, Seq(d), -1)))
        case 6 =>
          Some(Seq(RetireAll(t), AddFiles(t, 1, Seq(dataFile(someRows())))))
        case 7 if !schemaChanged =>
          // A metadata-only schema change: add a column, or drop the last added one; files keep
          // the columns of the version they were written at
          schemaChanged = true
          val row  = view.table(t).get
          val cols = view.schema(t).map((i, c) => SchemaColumn(Some(i), c.name, c.dataType))
          val next =
            if cols.size > 2 && rnd.nextBoolean() then
              cols.dropRight(1)
            else
              cols :+ SchemaColumn(None, s"x${row.nextColumnId}", "long")
          Some(Seq(SetSchema(t, row.schemaVersion, next)))
        case 8 if !schemaChanged && view.seq > 1 =>
          // A restore of an earlier version without delete files, as restore table commits it
          val at = 1 + rnd.nextInt((view.seq - 1).toInt).toLong
          val v  = w.catalog.at(at)
          Option.when(v.table(t).isDefined && v.deleteFiles(t).isEmpty) {
            schemaChanged = true
            Seq(RestoreTable(t, "t", at), RetireAll(t)) ++
              v.files(t)
                .groupBy(_._2.schemaVersion)
                .toSeq
                .sortBy(_._1)
                .map((sv, fs) => AddFiles(t, sv, fs.map(_._2.file)))
          }
        case _ =>
          None
      end match

    end randomTx

    def run(batches: Int): Unit =
      (1 to batches).foreach { _ =>
        schemaChanged = false
        val txs = Seq.fill(1 + rnd.nextInt(3))(randomTx()).flatten
        w.catalog.commitAll(txs.map(ops => w.catalog.transaction(ops)))
      }
      w.refresh()

    def rowsAt(v: Long): Seq[(Long, Long)] = pairs(
      w.tableAtVersion("t", v, "t_at").scan(ScanSpec())
    )

    /** The changes of `from` + 1 to `to` as (row, change, version) */
    def changes(from: Long, to: Long, net: Boolean): Seq[((Long, Long), String, Any)] =
      val c = w.changesTable("t", from, to, net, Nil, "c")
      c.scan(ScanSpec(columns = Some(Seq("k", "v", "_change", "_version"))))
        .flatMap(b =>
          (0 until b.size).map(i =>
            (
              (b.column(0).get(i).asInstanceOf[Long], b.column(1).get(i).asInstanceOf[Long]),
              b.column(2).get(i).asInstanceOf[String],
              b.column(3).get(i)
            )
          )
        )
        .toSeq

  end Model

  private def pairs(bs: Iterator[Batch]): Seq[(Long, Long)] =
    bs.flatMap(b =>
        (0 until b.size).map(i =>
          (b.column(0).get(i).asInstanceOf[Long], b.column(1).get(i).asInstanceOf[Long])
        )
      )
      .toSeq
      .sorted

  private def sign(change: String): Int =
    change match
      case "insert" | "update_after" =>
        1
      case "delete" | "update_before" =>
        -1

  // The rows of `rows` with each change applied, failing when a delete finds no row
  private def applied(rows: Seq[(Long, Long)], cs: Seq[((Long, Long), String, Any)]) =
    val counts = mutable.Map.empty[(Long, Long), Int].withDefaultValue(0)
    rows.foreach(r => counts(r) += 1)
    cs.foreach((r, c, _) => counts(r) += sign(c))
    counts.foreach((r, n) =>
      if n < 0 then
        fail(s"${r} deleted more times than it was there")
    )
    counts.toSeq.flatMap((r, n) => Seq.fill(n)(r)).sorted

  private def weights(cs: Seq[((Long, Long), String, Any)]): Map[(Long, Long), Int] = cs
    .groupMapReduce(_._1)(c => sign(c._2))(_ + _)
    .filter(_._2 != 0)

  private lazy val models: Seq[Model] = (1 to 12).map { seed =>
    val m = Model(seed)
    m.run(14)
    m
  }

  private def check(m: Model, from: Long, to: Long): Unit =
    val txs = m.changes(from, to, net = false)
    val net = m.changes(from, to, net = true)
    applied(m.rowsAt(from), txs) shouldBe m.rowsAt(to)
    weights(txs) shouldBe weights(net)
    net.map(_._3).distinct.filter(_ != null) shouldBe Nil

  test("should carry the rows at from to the rows at to, per transaction and net") {
    models.foreach { m =>
      val head = m.w.catalog.head
      (1L until head).foreach { from =>
        check(m, from, head)
        check(m, from, from + 1 + m.rnd.nextInt((head - from).toInt))
      }
    }
  }

  test("should read every kind of change at least once across the seeds") {
    val kinds = models.flatMap(m => m.changes(1, m.w.catalog.head, net = false).map(_._2))
    kinds.toSet shouldBe Set("insert", "delete", "update_before", "update_after")
  }

  test("should commit every kind of operation across the seeds") {
    val ops = models.flatMap(m =>
      LogChangesets.read(m.w.catalog, 0, m.w.catalog.head).flatMap(_.operations)
    )
    val counts = Seq(
      "schema changes" -> ops.count(_.isInstanceOf[SetSchema]),
      "restores"       -> ops.count(_.isInstanceOf[RestoreTable]),
      "deletes"        -> ops.count(_.isInstanceOf[AddDeletes]),
      "retires"        -> ops.count(_.isInstanceOf[RetireFiles]),
      "replaces"       -> ops.count(_.isInstanceOf[RetireAll]),
      "compactions"    ->
        ops.count {
          case r: RewriteFiles =>
            r.files.size == 2
          case _ =>
            false
        },
      "rewrites of a delete file" ->
        ops.count {
          case r: RewriteFiles =>
            r.files.size == 1
          case _ =>
            false
        }
    )
    debug(counts.mkString(", "))
    counts.filter(_._2 <= 2) shouldBe Nil
  }

  test("should read the retained versions after expiry and fail on expired ones") {
    val m = Model(42)
    m.run(10)
    val head = m.w.catalog.head
    m.w.setRetention(None, Some(0.0), Some(3))
    m.run(4)
    // Commits in the same millisecond get later times than the clock's
    val latest = m.w.catalog.latest.commits.map(_._2.timeMillis).max
    while System.currentTimeMillis() <= latest do
      Thread.sleep(1)
    m.w.expireNow()
    val last     = m.w.catalog.head
    val readable = (1L until last).filter { from =>
      try
        check(m, from, last)
        true
      catch
        case e: WvletLangException if e.statusCode == StatusCode.VERSION_EXPIRED =>
          false
    }
    // The policy keeps three versions
    readable shouldBe Seq(last - 2, last - 1)
    head < last shouldBe true
  }

end LogChangesModelTest
