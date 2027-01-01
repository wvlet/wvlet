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
package wvlet.lang.oltp.table

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.OltpStore
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

class StoreSchemaTest extends UniTest:
  private def table(ddl: String): OltpTable = TableDdl.parse(s"create table ${ddl};").head

  private val items = table("items (id integer primary key, qty integer, note text, size bigint)")

  private def withFile[A](body: IOPath => A): A =
    val dir = FileSystem.createTempDirectory("store-schema")
    try body(dir / "schema")
    finally FileSystem.deleteRecursively(dir)

  private def put(store: OltpStore, t: OltpTable, rows: Array[Any]*): Unit =
    val tx = store.begin()
    rows.foreach(row => t.table.upsert(tx, t.keyOfRow(row), t.encodeRow(row)))
    tx.commit()

  private def rowsOf(store: OltpStore, t: OltpTable): Seq[Seq[Any]] =
    val tx = store.begin()
    try
      tx.scanPrefix(t.table.prefix, 100)
        .map((k, row) => t.decodeRow(k.slice(t.table.prefix.length, k.length), row).toSeq)
        .toSeq
    finally tx.rollback()

  private def withRow[A](body: (OltpStore, StoreSchema, IOPath) => A): A = withFile { file =>
    val store = OltpStore.inMemory()
    try
      StoreSchema.inFolder(file.parent.get).align(store, Seq(items))
      put(store, items, Array[Any](1, 5, "five", 50L))
      body(store, StoreSchema.inFolder(file.parent.get), file)
    finally
      store.close()
  }

  for (change, columns, expected) <- Seq(
      (
        "same",
        "id integer primary key, qty integer, note text, size bigint",
        Seq(1, 5, "five", 50L)
      ),
      ("renamed", "k integer primary key, n integer, note text, s bigint", Seq(1, 5, "five", 50L)),
      (
        "other case",
        "ID integer primary key, QTY integer, note text, size bigint",
        Seq(1, 5, "five", 50L)
      ),
      ("last dropped", "id integer primary key, qty integer, note text", Seq(1, 5, "five")),
      (
        "widened",
        "id bigint primary key, qty bigint, note text, size bigint",
        Seq(1L, 5L, "five", 50L)
      ),
      // Rows hold the key apart from the other values
      (
        "key moved",
        "qty integer, id integer primary key, note text, size bigint",
        Seq(5, 1, "five", 50L)
      )
    )
  do
    test(s"should read the rows with columns that they can be read with: ${change}") {
      withRow { (store, schema, _) =>
        val t = table(s"items (${columns})")
        schema.align(store, Seq(t))
        rowsOf(store, t) shouldBe Seq(expected)
        // The new columns are the recorded ones now
        schema.align(store, Seq(t))
      }
    }

  end for

  for (change, columns, named) <- Seq(
      ("middle dropped", "id integer primary key, note text, size bigint", "items.note"),
      ("swapped", "id integer primary key, size bigint, note text, qty integer", "items.size"),
      (
        "added last",
        "id integer primary key, qty integer, note text, size bigint, x text",
        "items.x"
      ),
      (
        "added first",
        "x text, id integer primary key, qty integer, note text, size bigint",
        "items.x"
      ),
      (
        "other type",
        "id integer primary key, qty integer, note text, size double precision",
        "items.size"
      ),
      // The one type makes x look like a renamed note
      (
        "added before one of its type",
        "id integer primary key, qty integer, x text, note text, size bigint",
        "items.note"
      ),
      ("narrowed", "id integer primary key, qty integer, note text, size integer", "items.size"),
      ("other key type", "id text primary key, qty integer, note text, size bigint", "items.id"),
      ("other key", "qty integer primary key, id integer, note text, size bigint", "items.qty"),
      (
        "longer key",
        "id integer, qty integer, note text, size bigint, primary key (id, qty)",
        "(id, qty)"
      )
    )
  do
    test(s"should refuse columns that the rows can't be read with, and name one: ${change}") {
      withRow { (store, schema, file) =>
        val before = FileSystem.readString(file)
        val e      = intercept[TableError](schema.align(store, Seq(table(s"items (${columns})"))))
        e.getMessage shouldContain named
        FileSystem.readString(file) shouldBe before
        // The old definition still opens
        schema.align(store, Seq(items))
        rowsOf(store, items) shouldBe Seq(Seq(1, 5, "five", 50L))
      }
    }

  end for

  test("should take any columns for a table without rows") {
    withFile { file =>
      val store = OltpStore.inMemory()
      try
        val schema = StoreSchema.inFolder(file.parent.get)
        schema.align(store, Seq(items))
        val other = table("items (note text primary key, id bigint)")
        schema.align(store, Seq(other))
        put(store, other, Array[Any]("a", 1L))
        intercept[TableError](schema.align(store, Seq(items)))
      finally
        store.close()
    }
  }

  test("should remember the columns of a table that is no longer declared") {
    withRow { (store, schema, _) =>
      schema.align(store, Seq(table("others (id integer primary key)")))
      intercept[TableError](
        schema.align(store, Seq(table("items (id integer primary key, note text)")))
      ).getMessage shouldContain "items.note"
      schema.align(store, Seq(items))
    }
  }

  test("should record the declared columns of a store from before it had the file") {
    withRow { (store, schema, file) =>
      FileSystem.delete(file)
      // Columns that no row has aren't recorded, so that the right ones can follow
      Seq(
        "items (id integer primary key, note text, x text, y text, z text)",
        "items (id integer primary key, qty integer, note text, size bigint, x text)",
        "items (id text primary key, qty integer, note text, size bigint)"
      ).foreach(ddl => schema.align(store, Seq(table(ddl))))
      schema.align(store, Seq(items))
      intercept[TableError](
        schema.align(store, Seq(table("items (id integer primary key, note text)")))
      )
    }
  }

  test("should record a table of an older store that had lost its last columns") {
    withFile { file =>
      val store = OltpStore.inMemory()
      try
        put(store, items, Array[Any](1, 5, "five", 50L), Array[Any](2, null, "a\u0001b", null))
        val now = table("items (id integer primary key, qty integer)")
        put(store, now, Array[Any](3, 7))
        StoreSchema.inFolder(file.parent.get).align(store, Seq(now))
        intercept[TableError](
          StoreSchema
            .inFolder(file.parent.get)
            .align(store, Seq(table("items (id integer primary key, qty text)")))
        ).getMessage shouldContain "items.qty"
      finally
        store.close()
    }
  }

  test("should keep the columns in the store itself, where no table reads them") {
    val store = OltpStore.inMemory()
    try
      StoreSchema.inStore(store).align(store, Seq(items))
      put(store, items, Array[Any](1, 5, "five", 50L))
      rowsOf(store, items) shouldBe Seq(Seq(1, 5, "five", 50L))
      val version = store.currentVersion
      StoreSchema.inStore(store).align(store, Seq(items))
      store.currentVersion shouldBe version
      intercept[TableError](
        StoreSchema
          .inStore(store)
          .align(store, Seq(table("items (id integer primary key, note text)")))
      ).getMessage shouldContain "items.note"

      // From a newer version
      val tx = store.begin()
      tx.put(StoreSchema.storeKey, Bytes("""{"format": 2}"""))
      tx.commit()
      intercept[WvletLangException](StoreSchema.inStore(store).align(store, Seq(items)))
        .getMessage shouldContain "upgrade Wvlet"
    finally
      store.close()
  }

  test("should not open a store whose schema file it can't read") {
    withRow { (store, schema, file) =>
      Seq("", "{", "[]", "{}", """{"format": 2}""", """{"format": 1}""").foreach { text =>
        FileSystem.writeString(file, text)
        intercept[WvletLangException](schema.align(store, Seq(items))).statusCode shouldBe
          StatusCode.UNSUPPORTED_LOG_FORMAT
      }
    }
  }

end StoreSchemaTest
