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

import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.lstore.ObjectLogStorage

/** A database under a prefix of an in-memory object store, as on S3 */
private def objectStorage(): LogStorage = ObjectLogStorage(
  MemoryObjectStore(),
  "s3://bucket/dbs/db"
)

class ObjectStoreBranchUsageTest extends BranchUsageTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreCatalogFullRootsTest extends CatalogFullRootsTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreCatalogRootsTest extends CatalogRootsTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreCatalogTruncationTest extends CatalogTruncationTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreLogCatalogBranchTest extends LogCatalogBranchTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreLogCatalogCheckTest extends LogCatalogCheckTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreLogCatalogExpiryTest extends LogCatalogExpiryTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreLogCatalogModelTest extends LogCatalogModelTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreLogCatalogOrphansTest extends LogCatalogOrphansTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreLogCatalogTest extends LogCatalogTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreLogProtocolTest extends LogProtocolTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreStagedChangesTest extends StagedChangesTest:
  override protected def newStorage(): LogStorage = objectStorage()

/** The listings of maintenance passes on an object store, where each one is a slow request */
class ObjectStoreMaintenanceListingTest extends wvlet.uni.test.UniTest:
  import CatalogOp.*
  import wvlet.lang.lstore.LogValue.LongValue

  test("should list each folder once per expiry phase and once in garbage collection") {
    val listings = collection.mutable.ArrayBuffer.empty[String]
    val store    = MemoryObjectStore(beforeRequest =
      (call, uri) =>
        if call == "list" then
          listings.synchronized(listings += uri.key.stripPrefix("dbs/db/"))
    )
    val storage = ObjectLogStorage(store, "s3://bucket/dbs/db")
    val c       = LogCatalog.create(storage)
    c.commit(Seq(CreateTable("t", Seq(ColumnDef("c0", "long")))))
    val t = c.latest.tableId("t").get
    for i <- 1 to 5 do
      val p = s"data/t/f${i}.parquet"
      storage.put(p, Array[Byte](1))
      val f = DataFile(p, 1, 1, Seq(ColumnStats(0, LongValue(i), LongValue(i), 0)))
      c.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(f))))
    val later = System.currentTimeMillis() + 4L * 24 * 3600 * 1000

    listings.clear()
    c.removeOrphans(later)
    listings.groupBy(identity).filter(_._2.size > 1).keys.toList shouldBe Nil

    listings.clear()
    c.expire(Some(RetentionPolicy(0, 1)), later).files shouldBe 4
    // Expiry, truncation, and garbage collection each list the branches once
    listings.count(_ == "branches/") shouldBe 3
    // Expiry reads the latest record once and writes the next; garbage collection lists them once
    listings.count(_ == "retention/") shouldBe 2
  }

end ObjectStoreMaintenanceListingTest
