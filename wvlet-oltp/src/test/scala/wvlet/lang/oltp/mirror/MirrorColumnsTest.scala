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

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.TextIndexes
import wvlet.lang.engine.incremental.ZSet
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.PType
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.table.ColumnType
import wvlet.lang.oltp.table.OltpColumn
import wvlet.lang.oltp.table.OltpTable
import wvlet.uni.test.UniTest

/** Mirrors whose tables get other columns */
class MirrorColumnsTest extends UniTest:
  import ColumnType.*

  private val items = OltpTable(
    "items",
    Seq(OltpColumn("id", Int8), OltpColumn("qty", Int4), OltpColumn("note", Text)),
    Seq("id")
  )

  private val kv = OltpTable("kv", Seq(OltpColumn("k", Int8), OltpColumn("v", Text)), Seq("k"))

  private def put(store: OltpStore, t: OltpTable, row: Any*): Unit =
    val tx = store.begin()
    t.table.upsert(tx, t.keyOfRow(row.toArray), t.encodeRow(row.toArray))
    tx.commit()

  private def mirror(store: OltpStore, w: LogWarehouse, copyOnWrite: Boolean, tables: OltpTable*) =
    val c = MirrorConfig("src", tables.map(MirrorTable.of)).withBackgroundCompaction(false)
    MirrorSubscriber(store, w, c.withCopyOnWrite(copyOnWrite))

  private def rows(w: LogWarehouse, t: OltpTable): Seq[String] =
    ZSet.rowsOf(w.table(t.name).scan(ScanSpec()).toSeq).map(_.mkString("|")).toSeq.sorted

  // Columns that a store can still read its rows with
  private val changes: Seq[(String, OltpTable, Seq[Any], Seq[String])] = Seq(
    (
      "renamed",
      items.withColumns(
        items
          .columns
          .map {
            case c if c.name == "qty" =>
              c.withName("amount")
            case c =>
              c
          }
      ),
      Seq[Any](2L, 7, "b"),
      Seq("1|5|a", "2|7|b")
    ),
    ("dropped", items.withColumns(items.columns.take(2)), Seq[Any](2L, 7: Any), Seq("1|5", "2|7")),
    (
      "widened",
      items.withColumns(
        items
          .columns
          .map {
            case c if c.name == "qty" =>
              c.withType(Int8)
            case c =>
              c
          }
      ),
      Seq(2L, 1L << 40, "b"),
      Seq("1|5|a", s"2|${1L << 40}|b")
    )
  )

  for
    (what, changed, row, expected) <- changes
    copyOnWrite                    <- Seq(false, true)
  do
    test(s"should copy a table again when a column is ${what}, copyOnWrite = ${copyOnWrite}") {
      val store = OltpStore.inMemory()
      val w     = MirrorFixture.newWarehouse("mirror-columns")
      put(store, items, 1L, 5, "a")
      put(store, kv, 1L, "x")
      mirror(store, w, copyOnWrite, items, kv).cut()
      val kvFiles = w.catalog.latest.files(w.catalog.latest.tableNamed("kv").get._1).map(_._1)

      val m = mirror(store, w, copyOnWrite, changed, kv)
      m.resume()
      put(store, changed, row*)
      m.cut() shouldBe Some(store.currentVersion)
      rows(w, changed) shouldBe expected
      w.table("items").schema.names shouldBe changed.columns.map(_.name)
      // Only the table that changed is copied again
      w.catalog.latest.files(w.catalog.latest.tableNamed("kv").get._1).map(_._1) shouldBe kvFiles
      // The log is free again
      store.pinned.get("mirror:src") shouldBe Some(store.currentVersion)

      put(store, changed, (3L +: row.tail)*)
      m.cut()
      rows(w, changed).size shouldBe 3
      m.close()
      store.close()
    }

  // The columns of the text index that table `items` declares
  private def indexedColumns(w: LogWarehouse): Seq[String] =
    w.refresh()
    val view      = w.catalog.latest
    val (id, row) = view.tableNamed("items").get
    val names     = view.schema(id).map((i, c) => i -> c.name).toMap
    TextIndexes.declared(row.properties).toSeq.flatMap(_.columnIds.flatMap(names.get))

  test("should index a column that the copied table gets by a change of columns") {
    val store = OltpStore.inMemory()
    val w     = MirrorFixture.newWarehouse("mirror-columns")
    put(store, items, 1L, 5, "a")
    val first = mirror(store, w, false, items)
    first.cut()
    first.close()

    val renamed = items.withColumns(
      items
        .columns
        .map(c =>
          if c.name == "note" then
            c.withName("body")
          else
            c
        )
    )
    val config = MirrorConfig(
      "src",
      Seq(MirrorTable.of(renamed).withTextIndex(MirrorTextIndex(Seq("body"))))
    ).withBackgroundCompaction(false)
    val second = MirrorSubscriber(store, w, config)
    put(store, renamed, 2L, 7, "b")
    second.cut()
    indexedColumns(w) shouldBe Seq("body")
    rows(w, renamed) shouldBe Seq("1|5|a", "2|7|b")
    second.close()
    store.close()
  }

  test("should keep an index that no setting declares when other columns change") {
    val store   = OltpStore.inMemory()
    val w       = MirrorFixture.newWarehouse("mirror-columns")
    val indexed = MirrorConfig(
      "src",
      Seq(MirrorTable.of(items).withTextIndex(MirrorTextIndex(Seq("note"))))
    ).withBackgroundCompaction(false)
    val first = MirrorSubscriber(store, w, indexed)
    put(store, items, 1L, 5, "a")
    first.cut()
    first.close()
    indexedColumns(w) shouldBe Seq("note")

    val renamed = changes.head._2
    val second  = mirror(store, w, false, renamed)
    put(store, renamed, 2L, 7, "b")
    second.cut()
    indexedColumns(w) shouldBe Seq("note")
    second.close()

    // The indexed column is gone, and so is its index
    val dropped = changes(1)._2
    val third   = mirror(store, w, false, dropped)
    put(store, dropped, 3L, 7)
    third.cut()
    indexedColumns(w) shouldBe Nil
    TextIndexes.declared(w.catalog.latest.tableNamed("items").get._2.properties).isEmpty shouldBe
      true
    third.close()
    store.close()
  }

  test("should refuse other columns of a mirrored table from anyone else, and go on") {
    val store = OltpStore.inMemory()
    val w     = MirrorFixture.newWarehouse("mirror-columns")
    val m     = mirror(store, w, false, items)
    put(store, items, 1L, 5, "a")
    m.cut()
    Seq(
      TableAlteration.AddColumn(Field("extra", PType.Int64)),
      TableAlteration.WidenColumn("qty", PType.Int64),
      TableAlteration.RenameColumn("qty", "amount"),
      TableAlteration.DropColumn("note")
    ).foreach { a =>
      intercept[WvletLangException](
        w.alter("items", Seq(a), () => Nil, rewriteFiles = false, reads = Nil)
      ).getMessage shouldContain "only its subscriber writes it"
    }
    w.refresh()
    put(store, items, 2L, 6, "b")
    m.cut()
    rows(w, items) shouldBe Seq("1|5|a", "2|6|b")
    m.close()
    store.close()
  }

end MirrorColumnsTest
