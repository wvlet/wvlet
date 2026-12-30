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

import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.nio.file.Paths

/**
  * What the folder of a table holds besides the table, which is why credentials for a client never
  * cover it, and what [[WritePrefixes]] names instead
  */
class WritePrefixesTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("a", PType.Int64)))

  private def row(value: Long): Seq[Batch] = Seq(
    Batch(Array(Vec.fromValues(PType.Int64, Seq(value))), 1)
  )

  // One file for each value, all of one write
  private def append(w: LogWarehouse, table: String, values: Long*): Unit =
    w.beginTransaction()
    values.foreach(v => w.append(table, schema, row(v)))
    w.endTransaction(publish = true)

  private def replace(w: LogWarehouse, table: String, values: Long*): Unit =
    w.beginTransaction()
    w.removeRows(table, schema)
    values.foreach(v => w.append(table, schema, row(v)))
    w.endTransaction(publish = true)

  private def newRoot(): String =
    Paths
      .get(
        s"target/engine-write-prefixes/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
      )
      .toAbsolutePath
      .toString

  private def open(root: String): LogWarehouse =
    new LogWarehouse(root, LogWarehouse.openOrCreate(root))

  private def liveFiles(w: LogWarehouse, table: String): Seq[String] =
    val view = w.catalog.latest
    view.files(view.tableId(table).get).map(_._2.file.path)

  private def urisOf(w: LogWarehouse, table: String): Seq[String] = liveFiles(w, table).map(p =>
    s"${w.root}/${p}"
  )

  private def folderOf(path: String): String = path.take(path.lastIndexOf('/') + 1)

  private def stored(w: LogWarehouse, folder: String): Set[String] =
    w.catalog.database.list(folder, limit = Int.MaxValue).toSet

  // A table whose later files are in the folder of its id
  private def withTable(w: LogWarehouse, table: String, values: Long*): String =
    w.replace(table, schema, Nil)
    append(w, table, values*)
    val folders = liveFiles(w, table).map(folderOf).distinct
    folders.size shouldBe 1
    liveFiles(w, table).size shouldBe values.size
    folders.head

  test("should find another table of a branch in the folder of a table") {
    val root = newRoot()
    val w    = open(root)
    w.replace("first", schema, row(0))
    val fork   = w.catalog.head
    val folder = withTable(w, "orders", 1, 2)
    // Created at the version that `orders` has on main
    w.catalog.createBranch("b", Some(fork))
    val b = open(root)
    b.useBranch("b")
    withTable(b, "salaries", 100, 200) shouldBe folder
    val secrets = liveFiles(b, "salaries").toSet
    secrets.subsetOf(stored(w, folder)) shouldBe true
    liveFiles(w, "orders").exists(secrets) shouldBe false

    // The prefixes of `orders` have none of them
    val Seq(p) = w.writePrefixes.of(urisOf(w, "orders")): @unchecked
    p.files.toSet shouldBe urisOf(w, "orders").toSet
    w.writePrefixes.holdsOnlyItsFiles(p) shouldBe true
    secrets.exists(s => s"${root}/${s}".startsWith(p.uri)) shouldBe false
  }

  test("should find rows of a branch and uncommitted ones in the folder of a table") {
    val root   = newRoot()
    val w      = open(root)
    val folder = withTable(w, "orders", 1, 2)
    w.catalog.createBranch("b")
    val b = open(root)
    b.useBranch("b")
    append(b, "orders", 100, 200)
    // Open, as is one of a process that has died
    val c = open(root)
    c.beginTransaction()
    c.append("orders", schema, row(300))
    c.append("orders", schema, row(400))
    val live = liveFiles(w, "orders").toSet
    live.size shouldBe 2
    (stored(w, folder) -- live).size shouldBe 4

    val Seq(p) = w.writePrefixes.of(urisOf(w, "orders")): @unchecked
    w.writePrefixes.holdsOnlyItsFiles(p) shouldBe true
    c.endTransaction(publish = false)
  }

  test("should refuse the prefix of a write that made files which aren't in the table") {
    // Never published: replaced before their transaction committed
    val w = open(newRoot())
    withTable(w, "orders", 1)
    w.beginTransaction()
    w.append("orders", schema, row(100))
    w.removeRows("orders", schema)
    w.append("orders", schema, row(1))
    w.append("orders", schema, row(2))
    w.endTransaction(publish = true)
    liveFiles(w, "orders").size shouldBe 2
    val Seq(p) = w.writePrefixes.of(urisOf(w, "orders")): @unchecked
    w.writePrefixes.holdsOnlyItsFiles(p) shouldBe false
    // The same rows from a write of their own
    replace(w, "orders", 1, 2)
    val Seq(q) = w.writePrefixes.of(urisOf(w, "orders")): @unchecked
    w.writePrefixes.holdsOnlyItsFiles(q) shouldBe true
  }

  test("should find older files, but none of clones, new tables of the name, or renamed ones") {
    val w      = open(newRoot())
    val folder = withTable(w, "orders", 1, 2)
    w.cloneTable("copy", "orders", Some(w.catalog.head))
    append(w, "copy", 100, 200)
    val ofClone = liveFiles(w, "copy").toSet -- liveFiles(w, "orders")
    ofClone.size shouldBe 2
    ofClone.exists(_.startsWith(folder)) shouldBe false
    // The files that a clone has from its source are in the source's folder, by the same write
    w.writePrefixes.of(urisOf(w, "copy")).size shouldBe 2
    w.writePrefixes.of(urisOf(w, "copy")).forall(w.writePrefixes.holdsOnlyItsFiles) shouldBe true

    // An old version stays, in the same folder
    replace(w, "orders", 3, 4)
    w.rename("orders", "sales")
    val renamed = liveFiles(w, "sales").toSet
    renamed.forall(_.startsWith(folder)) shouldBe true
    (stored(w, folder) -- renamed).size shouldBe 2

    w.drop("sales")
    withTable(w, "sales", 5, 6) == folder shouldBe false
    w.drop("sales")
    withTable(w, "orders", 7, 8) == folder shouldBe false
  }

  test("should name only the files that one write made in this database") {
    val id = "01kdq7r9t3v5w7x9y1z3a5b7c9"
    val w  = WritePrefixes("s3://lake/sales/", wvlet.lang.lstore.LocalLogStorage(newRoot()))
    def f(name: String): String = s"s3://lake/sales/data/1.0.0/${name}"
    w.of(Seq(f(s"${id}-0-0.parquet"), f(s"${id}-0-1.parquet"))).map(_.uri) shouldBe
      Seq(f(s"${id}-"))
    // Tasks of a cluster: another attempt may still put files after the commit
    val tasks = Seq("3-5-0", "3-5-1", "4-6-0", "4-6-1", "7-8-0").map(n => f(s"${id}-${n}.parquet"))
    w.of(tasks).map(_.uri) shouldBe Seq(f(s"${id}-3-5-"), f(s"${id}-4-6-"))
    for files <- Seq(
        Seq(f(s"${id}-0-0.parquet")),
        Seq(f(s"${id}-0.parquet"), f(s"${id}-1.parquet")),
        Seq(f(s"${id}-1-2-3-4.parquet"), f(s"${id}-1-2-3-5.parquet")),
        Seq(f("part-0.parquet"), f("part-1.parquet")),
        // Not the whole id, so other writes may share it
        Seq(f("01kdq7r9t3-0-0.parquet"), f("01kdq7r9t3-0-1.parquet")),
        Seq(f(s"${id}-0-0.parquet"), f(s"${id}-0-1.parquet")).map(_.replace("sales", "sales2")),
        Seq(f(s"${id}-0-0.parquet"), f(s"${id}-0-1.parquet")).map(_.replace("1.0.0/", "1/x/"))
      )
    do
      w.of(files) shouldBe Nil
  }

end WritePrefixesTest
