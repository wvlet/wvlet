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
package wvlet.lang.oltp.mirror

import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.incremental.ZSet
import wvlet.lang.engine.vector.PType
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.table.ColumnType
import wvlet.lang.oltp.table.OltpColumn
import wvlet.lang.oltp.table.OltpTable
import wvlet.uni.test.UniTest

import scala.util.Random

/** Mirrors [[OltpTable]]s with primary keys of every column type and of several columns */
class MirrorTableKeysTest extends UniTest:
  import ColumnType.*

  // Few values per type, so that later transactions meet the keys of earlier ones
  private def values(t: ColumnType): IndexedSeq[Any] =
    t match
      case Int8 =>
        IndexedSeq(Long.MinValue, -1L, 0L, 1L, 1L << 40, Long.MaxValue)
      case Int4 =>
        IndexedSeq(Int.MinValue, -1, 0, 1, Int.MaxValue)
      case Float8 =>
        IndexedSeq(Double.NegativeInfinity, -1.5, -0.0, 0.0, 2.5, Double.NaN)
      case Bool =>
        IndexedSeq(true, false)
      case Text =>
        IndexedSeq("", "a", "a\u0000", "a\u0000b", "b", "日本")

  // The key columns, in key order, sit among other columns and in another order
  private def tableOf(name: String, keys: Seq[ColumnType]): OltpTable =
    val keyColumns = keys.zipWithIndex.map((t, i) => OltpColumn(s"K${i}", t))
    OltpTable(
      name,
      (OltpColumn("n", Int8) +: keyColumns.reverse) ++
        ColumnType.values.map(t => OltpColumn(s"v_${t}", t)),
      keyColumns.map(_.name.toLowerCase)
    )

  private val tables = Seq(
    tableOf("Stock", Seq(Int4, Int8)),
    tableOf("texts", Seq(Text, Text)),
    tableOf("ratios", Seq(Float8, Bool)),
    tableOf("flags", Seq(Bool, Text, Float8)),
    tableOf("one_long", Seq(Int8)),
    tableOf("one_int", Seq(Int4)),
    tableOf("one_double", Seq(Float8)),
    tableOf("one_text", Seq(Text)),
    tableOf("one_bool", Seq(Bool))
  )

  private def randomRow(t: OltpTable, r: Random): Array[Any] =
    val row =
      t.columns
        .map { c =>
          if r.nextInt(5) == 0 then
            null
          else
            val vs = values(c.tpe)
            vs(r.nextInt(vs.size))
        }
        .toArray
    t.keyIndexes
      .foreach { i =>
        val vs = values(t.columns(i).tpe)
        row(i) = vs(r.nextInt(vs.size))
      }
    row

  // Writes, deletes, and changes of a row's key, in one transaction
  private def commit(store: OltpStore, r: Random): Unit =
    val tx = store.begin()
    tables.foreach { t =>
      (0 until r.nextInt(5)).foreach { _ =>
        val row = randomRow(t, r)
        r.nextInt(4) match
          case 0 =>
            t.table.delete(tx, t.keyOfRow(row))
          case 1 =>
            t.table.delete(tx, t.keyOfRow(randomRow(t, r)))
            t.table.upsert(tx, t.keyOfRow(row), t.encodeRow(row))
          case _ =>
            t.table.upsert(tx, t.keyOfRow(row), t.encodeRow(row))
      }
    }
    tx.commit()

  // Text shows the type, NaN, and -0.0 of each value
  private def show(row: Seq[Any]): String = row
    .map {
      case null =>
        "null"
      case v =>
        s"${v.getClass.getSimpleName}:${v}"
    }
    .mkString("|")

  private def storeRows(store: OltpStore, t: OltpTable, version: Long): Seq[String] =
    val tx = store.beginAt(version)
    try
      tx.scanPrefix(t.table.prefix)
        .map((k, v) => show(t.decodeRow(k.slice(t.table.prefix.length, k.length), v).toSeq))
        .sorted
    finally tx.rollback()

  private def mirrorRows(w: LogWarehouse, t: OltpTable): Seq[String] =
    ZSet.rowsOf(w.table(t.name).scan(ScanSpec()).toSeq).map(show).toSeq.sorted

  private def deleteFiles(w: LogWarehouse): Int =
    val view = w.catalog.latest
    tables.map(t => view.deleteFiles(view.tableNamed(t.name).get._1).size).sum

  private val config = MirrorConfig("src", tables.map(MirrorTable.of)).withBackgroundCompaction(
    false
  )

  test("should derive a mirrored table from an OLTP table") {
    val m = MirrorTable.of(tables.head)
    m.name shouldBe "Stock"
    m.keyColumns shouldBe Seq("k0", "k1")
    m.keySchema.names shouldBe Seq("K0", "K1")
    m.keySchema.fields.map(_.ptype) shouldBe Seq(PType.Int32, PType.Int64)
    m.schema.fields.map(f => f.name -> f.ptype) shouldBe
      Seq(
        "n"        -> PType.Int64,
        "K1"       -> PType.Int64,
        "K0"       -> PType.Int32,
        "v_Int8"   -> PType.Int64,
        "v_Int4"   -> PType.Int32,
        "v_Float8" -> PType.Float64,
        "v_Bool"   -> PType.Bool,
        "v_Text"   -> PType.Str
      )
  }

  test("should refuse a mirrored table without a key, or with a key column it lacks") {
    val m = MirrorTable.of(tables.head)
    intercept[IllegalArgumentException](m.withKeyColumns(Nil))
    intercept[IllegalArgumentException](m.withKeyColumns(Seq("k0", "other")))
  }

  Seq(
    "merge-on-read cuts"           -> config.noCompactAt(),
    "copy-on-write cuts"           -> config.noCompactAt().withCopyOnWrite(),
    "cuts followed by compactions" -> config.withCompactAt(0.0)
  ).foreach { (kind, c) =>
    test(s"should equal the store after ${kind}, whatever the primary key") {
      (0 until 5).foreach { seed =>
        val r                     = Random(seed)
        val store                 = OltpStore.inMemory()
        val w                     = MirrorFixture.newWarehouse("table-keys")
        val sub                   = MirrorSubscriber(store, w, c)
        def check(cut: Int): Unit =
          w.refresh()
          val v = sub.version.get
          tables.foreach { t =>
            (seed, cut, t.name, mirrorRows(w, t)) shouldBe
              (seed, cut, t.name, storeRows(store, t, v))
          }
        try
          (0 until 12).foreach { i =>
            (0 to r.nextInt(3)).foreach(_ => commit(store, r))
            if i == 8 then
              sub.reseed(store.currentVersion) shouldBe true
            else
              sub.cut()
            sub.version shouldBe Some(store.currentVersion)
            check(i)
          }
          if c.copyOnWrite || c.compactAt.isDefined then
            deleteFiles(w) shouldBe 0
          else
            (deleteFiles(w) > 0) shouldBe true
        finally
          sub.close()
          store.close()
      }
    }
  }

end MirrorTableKeysTest
