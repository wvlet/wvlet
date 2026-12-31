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

class ObjectStoreCatalogRootStateTest extends CatalogRootStateTest:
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

class ObjectStoreLogRequestsTest extends LogRequestsTest:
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
    // Garbage collection lists the branches once. Expiry lists them twice, before it records the
    // floors and after, for the branches created since, and truncation does so around its horizons
    listings.count(_ == "branches/") shouldBe 5
    // Expiry finds the latest record by `retention/latest`; garbage collection lists them once
    listings.count(_ == "retention/") shouldBe 1
  }

  test("should read each branch's metadata and roots from one listing per phase") {
    val requests = collection.mutable.ArrayBuffer.empty[(String, String)]
    val store    = MemoryObjectStore(beforeRequest =
      (call, uri) => requests.synchronized(requests += call -> uri.key.stripPrefix("dbs/db/"))
    )
    val storage = ObjectLogStorage(store, "s3://bucket/dbs/db", LogCatalog.parallelCalls)
    val c       = LogCatalog.create(storage)
    c.commit(Seq(CreateTable("t", Seq(ColumnDef("c0", "long")))))
    val t                                        = c.latest.tableId("t").get
    def append(b: LogCatalog, tag: String): Unit =
      for i <- 1 to 3 do
        val f = DataFile(
          s"data/t/${tag}${i}.parquet",
          1,
          1,
          Seq(ColumnStats(0, LongValue(i), LongValue(i), 0))
        )
        b.commit(Seq(AddFiles(t, 1, Seq(f))))
      b.compact()
    append(c, "m")
    c.createBranch("b1")
    val b1 = c.onBranch("b1")
    append(b1, "a")
    b1.createBranch("b2")
    append(c.onBranch("b2"), "b")
    append(c, "n")
    val later = System.currentTimeMillis() + 4L * 24 * 3600 * 1000
    def count(call: String, p: String => Boolean) = requests.count((c, k) => c == call && p(k))
    def isRootListing(k: String)                  = k == "roots/" || k.endsWith("/roots/")

    requests.clear()
    c.removeOrphans(later)
    // `roots/` and `branches/` are listed once; each branch's roots and metadata come from those
    count("list", isRootListing) shouldBe 1
    count("list", _ == "branches/") shouldBe 1
    count("get", _.endsWith("/branch.json")) shouldBe 2
    count("head", _ => true) shouldBe 0

    requests.clear()
    c.expire(Some(RetentionPolicy(0, 1)), later)
    // Once per listing: a branch may be dropped and created again under its name between two
    count("get", _.endsWith("/branch.json")) shouldBe 10
    count("list", isRootListing) shouldBe 1
  }

  test("should find the latest retention record without listing, from a new process") {
    val listings = collection.mutable.ArrayBuffer.empty[String]
    val store    = MemoryObjectStore(beforeRequest =
      (call, uri) =>
        if call == "list" && uri.key.endsWith("/retention/") then
          listings.synchronized(listings += uri.key.stripPrefix("dbs/db/"))
    )
    val storage = ObjectLogStorage(store, "s3://bucket/dbs/db")
    LogCatalog.create(storage)
    // A new database's readers start at record 1, put at its creation
    LogCatalog.open(storage).retention shouldBe RetentionRecord()
    for d <- 1 to 3 do
      RetentionRecord.update(storage)(_.copy(policy = RetentionPolicy(d, 1)))
    RetentionRecord.hint(storage) shouldBe Some(4L)
    LogCatalog.open(storage).retention.policy shouldBe RetentionPolicy(3, 1)
    listings.toList shouldBe Nil

    // A stale hint is read past by name
    storage.put(RetentionRecord.hintPath, "2".getBytes("US-ASCII"))
    RetentionRecord.latest(storage)._1 shouldBe 4L
    listings.toList shouldBe Nil

    // A hint naming a record garbage collection removed, or no hint, lists
    storage.deleteAll(Seq(RetentionRecord.path(1), RetentionRecord.path(2)))
    RetentionRecord.latest(storage)._1 shouldBe 4L
    storage.deleteAll(Seq(RetentionRecord.hintPath))
    RetentionRecord.latest(storage) shouldBe (4L, RetentionRecord(RetentionPolicy(3, 1)))
    listings.toList shouldBe List("retention/", "retention/")
  }

end ObjectStoreMaintenanceListingTest

/** A store that refuses one request, such as while credentials are replaced */
class ObjectStoreRefusedCommitTest extends wvlet.uni.test.UniTest:
  import CatalogOp.*
  import wvlet.lang.lstore.CommitResult
  import wvlet.uni.cloud.storage.StorageException

  private def table(name: String) = Seq(CreateTable(name, Seq(ColumnDef("c0", "long"))))

  private def refusedOnce(): (String, Any) => Unit =
    var isFirst = true
    (call, _) =>
      if call == "putIfAbsent" && isFirst then
        isFirst = false
        throw StorageException("AccessDenied", "403 Access Denied", Some(403))

  test("should commit again after the store refused a commit") {
    val store   = MemoryObjectStore()
    val c       = LogCatalog.create(ObjectLogStorage(store, "s3://bucket/dbs/db"))
    val refused = refusedOnce()
    store.beforeRequest = (call, uri) => refused(call, uri)
    c.commit(table("a")) shouldMatch { case CommitResult.Unknown(_, Some(e)) =>
      e.getMessage shouldContain "403"
    }
    c.commit(table("b")) shouldMatch { case CommitResult.Committed(_) =>
    }
    c.latest.tableId("a") shouldBe None
    c.latest.tableId("b").isDefined shouldBe true
  }

  test("should commit once what landed although its answer was a refusal") {
    val store   = MemoryObjectStore()
    val storage = ObjectLogStorage(store, "s3://bucket/dbs/db")
    val c       = LogCatalog.create(storage)
    val head    = c.head
    val refused = refusedOnce()
    store.afterWrite = (call, uri) => refused(call, uri)
    c.commit(table("a")) shouldMatch { case CommitResult.Unknown(_, Some(_)) =>
    }
    c.commit(table("b")) shouldBe CommitResult.Committed(head + 2)
    for catalog <- Seq(c, LogCatalog.open(storage)) do
      catalog.head shouldBe head + 2
      catalog.latest.tableId("a").isDefined shouldBe true
      catalog.latest.tableId("b").isDefined shouldBe true
  }

end ObjectStoreRefusedCommitTest
