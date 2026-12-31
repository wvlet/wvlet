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
import wvlet.lang.engine.vector.*
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import scala.util.Random

/** A table or schema name of a warehouse is one folder, never a path */
class IcebergWarehouseNamesTest extends UniTest:
  private val root    = s"target/warehouse-names/${System.nanoTime()}-${Random.nextInt(1000000)}"
  private val w       = IcebergWarehouse(root)
  private val columns = Schema(IndexedSeq(Field("id", PType.Int64)))

  w.create("secret", columns, Map.empty, replace = false)
  w.create("mine", columns, Map.empty, replace = false)

  private val badTables = Seq(
    "secret/",
    "/secret",
    "x/../secret",
    "secret\\",
    "secret.",
    ".secret",
    "",
    "main.",
    "main/.secret",
    "secret\u0000",
    "sec\nret"
  )

  private def refused(body: => Any): Unit =
    intercept[WvletLangException](body).statusCode shouldBe StatusCode.INVALID_ARGUMENT

  test("refuse a table name that isn't one folder") {
    def refused(body: => Any): Unit = intercept[WvletLangException](body)
    badTables.foreach { name =>
      refused(w.pathOf(name))
      refused(w.create(name, columns, Map.empty, replace = true))
      refused(w.rename("mine", name))
      refused(w.rename(name, "other"))
      refused(w.drop(name))
      refused(w.append(name, columns, Nil))
    }
    w.tables.map(_.name).sorted shouldBe Seq("mine", "secret")
  }

  test("refuse a schema name that isn't one folder") {
    Seq("", "a/b", "../x", ".hidden", "main/secret", "main/", "a\\b", "a\u0000").foreach { name =>
      refused(w.createSchema(name))
      refused(w.dropSchema(name))
    }
    refused(w.createSchema("a.b"))
    w.exists("secret") shouldBe true
  }

  test("close the files of a scan that stops early") {
    val ids   = Batch(Array(LongVec(PType.Int64, Array(1L, 2L, 3L), null)), 3)
    val files = IcebergWarehouse(s"${root}-files")
    files.createWith("t", columns, Seq(ids), Map.empty)
    val (parts, close) = files.parts("t", columns, None, Nil)
    try
      val part = parts.head
      val scan = part.scan(ScanSpec())
      // Opens the file
      scan.hasNext shouldBe true
      part.close()
      scan.hasNext shouldBe false
      // The part can be read again
      part.scan(ScanSpec()).map(_.size).sum shouldBe 3
    finally
      close()
  }

  test("release what an iterator holds once, at its end, a failure, or an early stop") {
    var released                = 0
    def scan(it: Iterator[Int]) = ParquetSource.closing(it, () => released += 1)
    val whole                   = scan(Iterator(1, 2))
    whole.toList shouldBe List(1, 2)
    whole.close()
    released shouldBe 1
    val stopped = scan(Iterator(1, 2))
    stopped.next() shouldBe 1
    stopped.close()
    stopped.hasNext shouldBe false
    released shouldBe 2
    val failing = scan(Iterator(1, 2).map(i => sys.error(s"failed at ${i}")))
    intercept[RuntimeException](failing.next())
    released shouldBe 3
    val files = ParquetSource.concatenated(Iterator.continually(scan(Iterator(1, 2))))
    files.take(3).toList shouldBe List(1, 2, 1)
    released shouldBe 4
    files.close()
    released shouldBe 5
  }

  test("refuse a schema whose folder isn't listed, unless it is the default one") {
    refused(w.createSchema("_staging"))
    FileSystem.exists(IOPath.parse(s"${root}/_staging")) shouldBe false
    val other = IcebergWarehouse(s"${root}-default", defaultSchema = "_own")
    other.createSchema("_own")
    other.hasSchema("_own") shouldBe true
  }

  test("keep a schema that holds a table no name reaches") {
    val table = IOPath.parse(s"${root}/kept/orders.v1")
    FileSystem.createDirectory(table / "metadata")
    FileSystem.writeString(table / "metadata/v1.metadata.json", "{}")
    w.tables.map(_.name).sorted shouldBe Seq("mine", "secret")
    refused(w.dropSchema("kept"))
    FileSystem.exists(table) shouldBe true
    FileSystem.deleteRecursively(IOPath.parse(s"${root}/kept"))
  }

  test("take only names that access control takes for the same") {
    w.pathOf("SECRET") shouldBe w.pathOf("secret")
    // `ſ` is an `s` for equalsIgnoreCase, but not for a policy. A file system may agree with it
    val other =
      try
        w.pathOf("ſecret")
      catch
        case e: WvletLangException if e.statusCode == StatusCode.INVALID_ARGUMENT =>
          ""
    other shouldNotBe w.pathOf("secret")
  }

  test("skip a folder that no table key can name") {
    Seq("main/mine.secret", "a.b/t").foreach(f =>
      FileSystem.createDirectory(IOPath.parse(s"${root}/${f}"))
    )
    w.tables.map(_.name).sorted shouldBe Seq("mine", "secret")
    w.schemas shouldBe Seq("main")
  }

end IcebergWarehouseNamesTest
