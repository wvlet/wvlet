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
package wvlet.lang.engine.distributed

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.CloudErrorCode
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.StorageException
import wvlet.uni.test.UniTest

import scala.jdk.CollectionConverters.*

/** What deletes the exchange objects of durable queries, and the check of their location */
class ExchangeCleanerTest extends UniTest:
  private val root = ObjectUri("bucket", "exchange")
  private val hour = 60L * 60 * 1000
  private val day  = 24 * hour

  private def put(store: MemoryObjectStore, key: String, millis: Long): Unit =
    val uri = ObjectUri("bucket", key)
    store.put(uri, Array[Byte](1))
    store.setModified(uri, millis)

  private def eventually(what: String)(cond: => Boolean): Unit =
    val deadline = System.currentTimeMillis() + 10_000
    while !cond && System.currentTimeMillis() < deadline do
      Thread.sleep(5)
    if !cond then
      fail(s"Timed out waiting for ${what}")

  test("should delete only the folders of queries that nothing wrote to for an hour") {
    val store = MemoryObjectStore()
    val now   = System.currentTimeMillis()
    val old   = now - hour - 1
    val kept  = Seq(
      // Another program's, or a user's
      "exchange/notes/a.txt",
      "exchange/q1",
      "exchange/queries/0/0/1/seg-0",
      "exchange-2/qab-1/0/0/1/seg-0",
      "qab-1/0/0/1/seg-0",
      // Runs in this process
      "exchange/qab-7/0/0/1/seg-0"
    )
    kept.foreach(put(store, _, old))
    put(store, "exchange/qab-1/0/0/1/seg-0", old)
    put(store, "exchange/qab-1/_journal/plan", old)
    // Another server says that it runs this one
    put(store, "exchange/qab-2/0/0/1/seg-0", old)
    put(store, "exchange/qab-2/_alive", now - 50L * 60 * 1000)
    val cleaner = ExchangeCleaner(ExchangeStore(store, root), () => Set("qab-7"))
    cleaner.sweep(now) shouldBe Seq("qab-1")
    store.keys.toSet shouldBe
      (kept ++ Seq("exchange/qab-2/0/0/1/seg-0", "exchange/qab-2/_alive"))
        .map(k => s"s3://bucket/${k}")
        .toSet
  }

  test("should delete what a server that stopped had no time to delete") {
    val store                                   = MemoryObjectStore()
    val exchange                                = ExchangeStore(store, root)
    val now                                     = System.currentTimeMillis()
    def modified(q: String, millis: Long): Unit = store
      .keys
      .filter(_.contains(s"/${q}/"))
      .foreach(k => store.setModified(ObjectUri("bucket", k.stripPrefix("s3://bucket/")), millis))
    // Two ended queries, one of them just now, and one that a server may go on with
    Seq("qab-1", "qab-2", "qab-3").foreach { q =>
      put(store, s"exchange/${q}/0/0/1/seg-0", now)
      val j = exchange.journal(q)
      j.claimEpoch() shouldBe Some(0)
      if q != "qab-3" then
        j.claimEnd(0) shouldBe true
    }
    Seq("qab-1", "qab-3").foreach(modified(_, now - 30L * 60 * 1000))
    modified("qab-2", now)
    ExchangeCleaner(exchange, () => Set.empty).sweep(now) shouldBe Seq("qab-1")
    exchange.journal("qab-1").objects() shouldBe Nil
    exchange.journal("qab-2").objects().size shouldBe 3
    exchange.journal("qab-3").objects().size shouldBe 2
  }

  test("should keep a query that its server can go on with for days") {
    val store    = MemoryObjectStore()
    val exchange = ExchangeStore(store, root)
    val now      = System.currentTimeMillis()
    val records  = (1 to 3).map(i => ServerRecord(s"job-${i}", s"qab-${i}"))
    val ages     = Seq(2 * day, 4 * day, 2 * hour)
    records
      .zip(ages)
      .foreach { (r, age) =>
        put(store, s"exchange/${r.query}/0/0/1/seg-0", now - age)
        // The last one's record couldn't be written
        if r.query != "qab-3" then
          exchange.serverRecords.put(r, Array[Byte](1))
          store.setModified(
            ObjectUri("bucket", s"exchange/_server/${r.serverQuery}/${r.query}"),
            now - age
          )
      }
    // The sweep of another server at the same location
    ExchangeCleaner(exchange, () => Set.empty).sweep(now).toSet shouldBe Set("qab-2", "qab-3")
    exchange.journal("qab-1").objects().size shouldBe 1
    exchange.serverRecords.all().map(_._1) shouldBe Seq(records.head)
  }

  test("should say that a query is alive while the objects of others are deleted") {
    val deleting = java.util.concurrent.CountDownLatch(1)
    val done     = java.util.concurrent.CountDownLatch(1)
    val store    = MemoryObjectStore(beforeRequest =
      (r, _) =>
        if r == "delete" then
          deleting.countDown()
          done.await()
    )
    val alive = ObjectUri("bucket", "exchange/qab-2/_alive")
    put(store, "exchange/qab-1/0/0/1/seg-0", 0)
    val cleaner = ExchangeCleaner(
      ExchangeStore(store, root),
      () => Set("qab-2"),
      CleanerOptions().withAliveMillis(20)
    )
    cleaner.start()
    try
      cleaner.queryEnded("qab-1")
      deleting.await(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
      put(store, alive.key, 0)
      eventually("a sign of life")(
        store.list(alive, recursive = true).flatMap(_.lastModified).exists(!_.startsWith("1970"))
      )
    finally
      done.countDown()
      cleaner.close()
  }

  test("should soon try a failed sign of life again") {
    val failed = java.util.concurrent.atomic.AtomicBoolean()
    val store  = MemoryObjectStore(beforeRequest =
      (r, _) =>
        if r == "put" && failed.compareAndSet(false, true) then
          throw StorageException(CloudErrorCode.AccessDenied, "expired", Some(403))
    )
    val cleaner = ExchangeCleaner(
      ExchangeStore(store, root),
      () => Set("qab-1"),
      CleanerOptions().withCheckMillis(20)
    )
    cleaner.start()
    try
      eventually("a sign of life")(store.keys.contains("s3://bucket/exchange/qab-1/_alive"))
      failed.get() shouldBe true
    finally
      cleaner.close()
  }

  test("should delete an ended query's objects, and later what its workers wrote late") {
    val store    = MemoryObjectStore()
    val exchange = ExchangeStore(store, root)
    val now      = System.currentTimeMillis()
    (1 to 50).foreach(i => put(store, s"exchange/qab-1/0/0/1/seg-${i}", now))
    val journal = exchange.journal("qab-1")
    journal.claimEpoch() shouldBe Some(0)
    journal.claimEnd(0) shouldBe true
    // No sweep takes the query
    journal
      .objects()
      .filter(_.uri.key.contains("/_epochs/"))
      .foreach(o => store.setModified(o.uri, now + hour))
    def left      = store.keys.filter(_.contains("qab-1"))
    val late      = "exchange/qab-1/0/0/1/seg-99"
    val wrote     = java.util.concurrent.atomic.AtomicBoolean()
    val lateFirst = java.util.concurrent.ConcurrentLinkedQueue[Boolean]()
    store.beforeRequest =
      (r, uri) =>
        if r == "delete" then
          // The first pass has listed what it deletes
          if wrote.compareAndSet(false, true) then
            put(store, late, now)
          if uri.key.contains("qab-1/_epochs/") then
            lateFirst.add(!left.exists(_.endsWith(late)))
    put(store, "exchange/qab-2/0/0/1/seg-0", now)
    val running = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
    running.add("qab-2")
    val cleaner = ExchangeCleaner(
      exchange,
      () => running.asScala.toSet,
      CleanerOptions().withLateMillis(2_000).withAliveMillis(20)
    )
    cleaner.start()
    try
      cleaner.queryEnded("qab-1")
      eventually("the objects to go")(left.isEmpty)
      wrote.get() shouldBe true
      // The epochs go last, with the second pass
      lateFirst.asScala.toSeq shouldBe Seq(true, true)
      eventually("a sign of life")(store.keys.contains("s3://bucket/exchange/qab-2/_alive"))
      store.keys.contains("s3://bucket/exchange/qab-2/0/0/1/seg-0") shouldBe true
    finally
      cleaner.close()
  }

  test("should say what a process can't do at the exchange location") {
    val store = MemoryObjectStore()
    ExchangeStore(store, root).check("This server")
    store.keys shouldBe Nil
    Seq(
      "put"         -> "create objects",
      "get"         -> "read objects",
      "putIfAbsent" -> "create objects conditionally",
      "list"        -> "list objects",
      "delete"      -> "delete objects"
    ).foreach { (request, what) =>
      val denied = MemoryObjectStore(beforeRequest =
        (r, _) =>
          if r == request then
            throw StorageException(CloudErrorCode.AccessDenied, "denied", Some(403))
      )
      val e = intercept[WvletLangException](ExchangeStore(denied, root).check("Worker w1"))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain s"Worker w1 can't ${what} under the cluster's exchange location"
      e.getMessage shouldContain "AccessDenied"
      if request != "delete" then
        denied.keys shouldBe Nil
    }
  }

end ExchangeCleanerTest
