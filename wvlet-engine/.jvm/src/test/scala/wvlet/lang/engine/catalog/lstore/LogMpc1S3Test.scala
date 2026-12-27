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
import wvlet.lang.engine.RangeServer
import wvlet.lang.engine.catalog.ObjectDatabases
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.StoreAccess
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.test.UniTest

/**
  * MPC1 files in S3 folders that belong to no database: listed and read by S3 requests, with the
  * settings of the table's database
  */
class LogMpc1S3Test extends UniTest:
  private val server = RangeServer()
  private val s3     = S3Settings
    .default
    .withEndpoint(server.url)
    .withRegion("us-east-1")
    .withPathStyle(true)
    .withAnonymous(true)

  private val schema = Schema(IndexedSeq(Field("id", PType.Int64), Field("name", PType.Str)))

  override def afterAll: Unit = server.close()

  // The database is in memory, and says it was opened with `s3`
  private def newWarehouse(): LogWarehouse =
    val store = MemoryObjectStore()
    LogDatabases.setStore("s3://mpc1-db", store)
    val root = s"s3://mpc1-db/${System.nanoTime()}"
    val w    = new LogWarehouse(root, LogWarehouse.create(root))
    ObjectDatabases.register(root, store, StoreAccess(s3))
    w.replace("t", schema, Nil)
    w.refresh()
    w

  private def file(id: Long): Array[Byte] = Mpc1TestFiles.bytes(schema.names, Seq(Seq(id, "x")))

  private def ids(w: LogWarehouse): Seq[Any] =
    w.refresh()
    w.table("t")
      .scan(ScanSpec(columns = Some(Seq("id"))))
      .flatMap(b => (0 until b.size).map(b.row(_)(0)))
      .toSeq

  test("list and read objects, and tell of a replaced one") {
    server.put("/files/in/a.mpc1", file(1), Some("\"a\""))
    server.put("/files/in/b.mpc1", file(2), Some("\"b\""))
    server.put("/files/in/c.txt", Array[Byte](1), Some("\"c\""))
    val w = newWarehouse()
    w.addFiles("t", "s3://files/in/*.mpc1").files shouldBe 2
    ids(w) shouldBe Seq(1L, 2L)
    w.checkNow().issues shouldBe Nil
    server.put(
      "/files/in/b.mpc1",
      Mpc1TestFiles.bytes(schema.names, Seq(Seq(3L, "a longer name"), Seq(4L, "y"))),
      Some("\"b2\"")
    )
    // The version seen last is kept for a moment, and fails as changed while reading
    intercept[WvletLangException](ids(w))
    intercept[WvletLangException](ids(w)).statusCode shouldBe StatusCode.CORRUPTED_DATA_FILE
    w.removeFiles("t", "s3://files/in/b.mpc1").files shouldBe 1
    ids(w) shouldBe Seq(1L)
    // A folder without its slash
    w.removeFiles("t", "s3://files/in").files shouldBe 1
    server.put("/files/more/d.mpc1", file(5), Some("\"d\""))
    w.addFiles("t", "s3://files/more").files shouldBe 1
    ids(w) shouldBe Seq(5L)
  }

  test("fail for an object that isn't there") {
    val w = newWarehouse()
    intercept[WvletLangException](w.addFiles("t", "s3://files/none/a.mpc1")).statusCode shouldBe
      StatusCode.FILE_NOT_FOUND
    intercept[WvletLangException](w.addFiles("t", "s3://files/none/")).statusCode shouldBe
      StatusCode.FILE_NOT_FOUND
  }

end LogMpc1S3Test
